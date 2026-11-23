"""A daemon restart must preserve work that has not reached the remote."""

import os
import time
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from test_sentinel import sentinel_env as _sentinel_env
from wp2_support import git

from fleet.harness.dsh import newest_session_log
from fleet.model import EventKind, State
from fleet.sentinel import SentinelError

env = _sentinel_env


@pytest.mark.parametrize("state", [State.PUSHED, State.CI_WAIT, State.REVIEW, State.MERGED])
async def test_pushed_author_checkout_goes_at_push_for_held_states(env, state):
    """From the push on, the branch on the forge is the source of truth (#419).

    #349 kept every non-terminal attempt's clone for the merge checklist and
    387 held attempts pinned the node over the disk gate. The checklist now
    reads a frozen checkout on demand, so a pushed tree has no owner left.
    """
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    s._workspace = ws
    await env["store"].update_attempt_state(attempt.id, state)
    await env["lease"].release(attempt.id, reason="attempt ended")  # `_release` does this before cleanup
    await s.cleanup(pushed=True)
    assert not ws.path.exists()
    assert not ws.dsh_home.exists()


async def test_unpushed_queued_checkout_survives_cleanup(env):
    """A same-id retry after a failed push resumes the tree it left: its commits never reached the forge."""
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    s._workspace = ws
    checkpoint = ws.path / "completed-response.json"
    checkpoint.write_text('{"answer": "completed work"}')
    await env["store"].update_attempt_state(attempt.id, State.QUEUED)
    await s.cleanup(pushed=False)
    assert (ws.path / "src/thing.py").read_text() == "VALUE = 1\n"
    assert checkpoint.read_text() == '{"answer": "completed work"}'
    assert ws.dsh_home.is_dir()


async def test_shelved_extract_rebuild_resets_profile_and_preserves_sessions(env):
    """#425 live recovery: a retained .dsh profile collided on the first rebuild."""
    from fleet.extract_storage import shelve

    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    profile = ws.dsh_home / "profiles/headless"
    profile.mkdir(parents=True)
    (profile / "node_modules").symlink_to(env["cfg"].node.workdir, target_is_directory=True)
    session = ws.dsh_home / "sessions/old.jsonl"
    session.parent.mkdir()
    session.write_text("old session evidence\n")
    await env["store"].record_session_log(attempt.id, str(session))
    (ws.path / ".fleet-artifacts").mkdir()
    (ws.path / ".fleet-artifacts/facts.json").write_text("retained result")
    assert await shelve(ws.path)

    rebuilt = await s.provision_extract(run, attempt, branch=attempt.branch)
    assert not (rebuilt.dsh_home / "profiles").exists()
    saved = await env["store"].get_attempt(attempt.id)
    assert saved.session_log != str(session)
    assert Path(saved.session_log).read_text() == "old session evidence\n"
    assert (rebuilt.path / ".fleet-artifacts/facts.json").read_text() == "retained result"
    assert rebuilt.start_sha == ws.start_sha


async def test_reviewer_cleanup_drops_its_own_frozen_checkout(env):
    """The critic's `.review` tree is an input, not a workspace: it goes with the verdict (#419)."""
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    review = await s.provision(run, attempt, branch=attempt.branch, suffix=".review")
    s._workspace = review
    await env["store"].update_attempt_state(attempt.id, State.REVIEW)
    await env["lease"].release(attempt.id, reason="review done")
    await s.cleanup(pushed=True)
    assert not review.path.exists() and not review.dsh_home.exists()


async def test_leased_reviewer_checkout_is_protected_from_another_cleanup(env):
    """A running critic holds a lease; another sentinel's cleanup must leave its `.review` tree alone."""
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    review = await s.provision(run, attempt, branch=attempt.branch, suffix=".review")
    env["cfg"].node.keep_workspaces = 0
    for path in (review.path, review.dsh_home):
        stamp = time.time() - 7200
        os.utime(path, (stamp, stamp))
    await env["store"].update_attempt_state(attempt.id, State.REVIEW)  # leased by the fixture
    s._workspace = None
    await s.cleanup(pushed=True)
    assert (review.path / "src/thing.py").read_text() == "VALUE = 1\n"
    assert review.dsh_home.is_dir()


async def test_cleanup_skips_deletion_when_lifecycle_ledger_cannot_be_read(env, monkeypatch):
    s = env["sentinel"]
    attempt = env["attempt"]
    ws = await s.provision(env["run"], attempt, branch=attempt.branch)
    s._workspace = ws
    monkeypatch.setattr(s.store, "list_attempts", AsyncMock(side_effect=RuntimeError("ledger unavailable")))
    await s.cleanup(pushed=True)
    assert (ws.path / "src/thing.py").read_text() == "VALUE = 1\n"
    assert ws.dsh_home.is_dir()


async def test_restart_keeps_local_commit_index_worktree_and_session(env):
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    original = ws.start_sha
    (ws.path / "src/thing.py").write_text("VALUE = 2\n")
    git("add", "src/thing.py", cwd=ws.path)
    git("commit", "-m", "unfinished fix", cwd=ws.path)
    commit = git("rev-parse", "HEAD", cwd=ws.path)
    (ws.path / "src/thing.py").write_text("VALUE = 3\n")
    git("add", "src/thing.py", cwd=ws.path)
    (ws.path / "src/thing.py").write_text("VALUE = 4\n")
    (ws.path / "regression.py").write_text("assert False\n")
    artifact = ws.path / ".fleet/artifacts/regression.log"
    artifact.parent.mkdir(parents=True)
    artifact.write_text("real test output\n")
    (ws.dsh_home / "sessions").mkdir()
    session = ws.dsh_home / "sessions/previous.jsonl"
    session.write_text("history\n")
    await env["store"].record_session_log(attempt.id, str(session))
    before = git("status", "--porcelain", cwd=ws.path)
    resumed = await s.provision(run, attempt, branch=attempt.branch)
    assert resumed.start_sha == original
    assert resumed.continued
    assert git("rev-parse", "HEAD", cwd=ws.path) == commit
    assert git("status", "--porcelain", cwd=ws.path) == before
    assert git("show", ":src/thing.py", cwd=ws.path) == "VALUE = 3\n"
    assert (ws.path / "src/thing.py").read_text() == "VALUE = 4\n"
    assert (ws.path / "regression.py").read_text() == "assert False\n"
    assert artifact.read_text() == "real test output\n"
    assert newest_session_log(resumed.dsh_home) is None
    history = ws.path.parent / "logs" / f"{attempt.id}-history"
    assert [p.read_text() for p in history.rglob("previous.jsonl")] == ["history\n"]
    stored = await env["store"].get_attempt(attempt.id)
    assert Path(stored.session_log).read_text() == "history\n"


@pytest.mark.parametrize("mismatch", ["branch", "origin", "marker"])
async def test_unverified_checkout_is_preserved_for_inspection(env, mismatch):
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    (ws.path / "valuable.txt").write_text("keep me")
    if mismatch == "branch":
        git("checkout", "-b", "different", cwd=ws.path)
    elif mismatch == "origin":
        git("remote", "set-url", "origin", "/different/repository", cwd=ws.path)
    else:
        git("config", "fleet.start-sha", ws.start_sha, cwd=ws.path)
        git("config", "--unset", "fleet.start-sha", cwd=ws.path)
    with pytest.raises(SentinelError):
        await s.provision(run, attempt, branch=attempt.branch)
    assert (ws.path / "valuable.txt").read_text() == "keep me"


async def test_upgrade_recovers_start_head_from_attempt_event(env):
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    git("config", "fleet.start-sha", ws.start_sha, cwd=ws.path)
    git("config", "--unset", "fleet.start-sha", cwd=ws.path)
    await env["store"].add_event(
        attempt.id,
        EventKind.ATTEMPT_START,
        {
            "stage": "workspace",
            "path": str(ws.path),
            "branch": ws.branch,
            "start_sha": ws.start_sha,
        },
    )
    (ws.path / "src/thing.py").write_text("VALUE = 2\n")
    git("add", "src/thing.py", cwd=ws.path)
    git("commit", "-m", "unpublished fix", cwd=ws.path)
    resumed = await s.provision(run, attempt, branch=attempt.branch)
    assert resumed.start_sha == ws.start_sha
    assert git("rev-list", "--count", f"{resumed.start_sha}..HEAD", cwd=ws.path).strip() == "1"


async def test_critic_checkout_still_refreshes_from_remote(env):
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch, suffix="-critic")
    (ws.path / "src/thing.py").write_text("stale review copy")
    fresh = await s.provision(run, attempt, branch=attempt.branch, suffix="-critic")
    assert (fresh.path / "src/thing.py").read_text() == "VALUE = 1\n"


@pytest.mark.parametrize("with_session", [False, True])
async def test_resume_rebuilds_profiles_with_package_symlinks(env, tmp_path, with_session):
    s = env["sentinel"]
    run, attempt = env["run"], env["attempt"]
    s._reset(attempt)
    template = tmp_path / "dsh-template"
    module = template / "profiles/headless/node_modules"
    executable = module / "which/bin/node-which"
    executable.parent.mkdir(parents=True)
    executable.write_text("original package executable\n")
    link = module / ".bin/node-which"
    link.parent.mkdir()
    link.symlink_to("../which/bin/node-which")
    env["cfg"].harness.dsh.template_home = str(template)
    ws = await s.provision(run, attempt, branch=attempt.branch)
    await s.write_dsh_home(ws, attempt, env["model"])
    if with_session:
        session = ws.dsh_home / "sessions/old.jsonl"
        session.parent.mkdir()
        session.write_text("previous session\n")
        await env["store"].record_session_log(attempt.id, str(session))
    for _ in range(2):
        resumed = await s.provision(run, attempt, branch=attempt.branch)
        # This real template-copy path raised FileExistsError for symlinks on
        # the first live restart, before the harness ever reached a model.
        await s.write_dsh_home(resumed, attempt, env["model"])
        copied = resumed.dsh_home / link.relative_to(template)
        assert copied.is_symlink()
        assert copied.readlink() == link.readlink()
        assert copied.read_text() == executable.read_text()
        assert newest_session_log(resumed.dsh_home) is None
    # Only the sessions are archived: `profiles/` is a copy of the template
    # (a node_modules tree per resume), and 443 whole-home archives were 13 GB
    # of the `logs` store on 100 (#419).
    history = ws.path.parent / "logs" / f"{attempt.id}-history"
    assert list(history.glob("*/profiles")) == []
    events = await env["store"].list_events(attempt_id=attempt.id, kind=EventKind.ATTEMPT_START)
    homes = [Path(e.payload["archived_dsh_home"]) for e in events if e.payload.get("archived_dsh_home")]
    assert len(homes) == 2 and all(p.is_dir() for p in homes)
    if with_session:
        saved = await env["store"].get_attempt(attempt.id)
        assert Path(saved.session_log).read_text() == "previous session\n"
        kept = Path(saved.session_log).parent.parent
        assert kept in homes
        assert sorted(p.name for p in kept.iterdir()) == ["sessions"]
        assert all(sorted(p.name for p in home.iterdir()) == [] for home in homes if home != kept)
    else:
        assert all(sorted(p.name for p in home.iterdir()) == [] for home in homes)
