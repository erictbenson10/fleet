"""Provisioning is not allowed to race itself (cornerstone/fleet: 57 clone failures / 20 min).

On the shadow node, resuming the fleet produced 57 workspace-stage failures in
twenty minutes — the same attempt id nine times over, every one of them
`Unable to create '<workspace>/.git/shallow.lock': No such file or directory`.
That is a clone whose directory was deleted underneath it, and there are two
deleters: a re-leased attempt provisioning again into the same path (normal
after a fleetd restart), and another sentinel's pruner. Nothing reached the
model, so the queue drained into parks without a single pod running.

These tests are about the directory, not about git.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from wp2_support import make_attempt, make_config, make_origin, origin_for, seed_model

from fleet import sentinel as sentinel_mod
from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.lease import Lease
from fleet.model import FailureClass, State
from fleet.sentinel import SESSION_LOG_DIRNAME, STAGING_PREFIX, Sentinel, SentinelError, WorkspaceInterrupted


@pytest.fixture
async def env(store, tmp_path):
    """A sentinel wired to a local bare origin, with one leased attempt."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    model = await seed_model(store)
    lease = Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s)
    sentinel = Sentinel(store, cfg, lease=lease, gitea=FakeGitea(), node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)
    leased = await lease.acquire(attempt, model=model, ctx_reserve=2000, state=State.RUNNING)
    return {
        "cfg": cfg,
        "store": store,
        "sentinel": sentinel,
        "run": run,
        "attempt": leased,
        "model": model,
        "root": Path(cfg.node.workdir),
    }


def slow_clone(monkeypatch, seconds: float = 0.2):
    """Make `git clone` take long enough for something else to interfere."""
    real = sentinel_mod.git

    async def patched(*args, **kwargs):
        if args and args[0] == "clone":
            await asyncio.sleep(seconds)
        return await real(*args, **kwargs)

    monkeypatch.setattr(sentinel_mod, "git", patched)


async def test_the_clone_never_targets_the_workspace_path(env, monkeypatch) -> None:
    """The bug in one assertion: git writes into a private directory, not into the live one."""
    targets: list[str] = []
    real = sentinel_mod.git

    async def patched(*args, **kwargs):
        if args and args[0] == "clone":
            targets.append(args[-1])
        return await real(*args, **kwargs)

    monkeypatch.setattr(sentinel_mod, "git", patched)
    s: Sentinel = env["sentinel"]
    ws = await s.provision(env["run"], env["attempt"], branch="fix/issue-1")
    assert len(targets) == 1
    assert Path(targets[0]).name.startswith(STAGING_PREFIX)
    assert Path(targets[0]) != ws.path
    assert (ws.path / ".git").is_dir()


async def test_a_pruner_deleting_the_workspace_mid_clone_no_longer_kills_it(env, monkeypatch) -> None:
    """What actually happened on the node: the tree went away while git was writing."""
    slow_clone(monkeypatch, 0.3)
    s: Sentinel = env["sentinel"]
    attempt = env["attempt"]
    path = env["root"] / attempt.id
    path.mkdir(parents=True, exist_ok=True)
    (path / "stale").write_text("a previous attempt's tree")

    async def prune_underneath() -> None:
        await asyncio.sleep(0.1)  # while the clone is running
        for entry in env["root"].iterdir():
            if not entry.name.startswith(STAGING_PREFIX):
                await asyncio.to_thread(lambda p=entry: __import__("shutil").rmtree(p, ignore_errors=True))

    ws, _ = await asyncio.gather(s.provision(env["run"], attempt, branch="fix/issue-1"), prune_underneath())
    assert (ws.path / ".git").is_dir()
    assert not (ws.path / "stale").exists()


async def test_two_provisions_of_one_attempt_do_not_share_a_directory(env, monkeypatch) -> None:
    slow_clone(monkeypatch, 0.2)
    s: Sentinel = env["sentinel"]
    first, second = await asyncio.gather(
        s.provision(env["run"], env["attempt"], branch="fix/issue-1"),
        s.provision(env["run"], env["attempt"], branch="fix/issue-1"),
    )
    assert first.path == second.path
    assert (first.path / ".git").is_dir()
    assert first.dsh_home.is_dir()
    leftovers = [p.name for p in env["root"].iterdir() if p.name.startswith(STAGING_PREFIX)]
    assert leftovers == []


async def test_a_clone_killed_by_a_restart_reads_as_interrupted(env, monkeypatch) -> None:
    async def dying_git(*args, **kwargs):
        if args and args[0] == "clone":
            raise SentinelError("git clone failed (-15): fetch-pack: unexpected disconnect while reading sideband")
        raise AssertionError("nothing else should run")

    monkeypatch.setattr(sentinel_mod, "git", dying_git)
    s: Sentinel = env["sentinel"]
    with pytest.raises(WorkspaceInterrupted) as caught:
        await s.provision(env["run"], env["attempt"], branch="fix/issue-1")
    assert "clone interrupted" in str(caught.value)


async def test_a_workspace_failure_is_infra_and_not_the_attempts_fault(env, monkeypatch) -> None:
    """`infra` is what keeps a directory race off the same-n cap and out of the park list."""

    async def failing_git(*args, **kwargs):
        raise SentinelError(
            "git clone failed (128): fatal: Unable to create '/work/x/.git/shallow.lock': No such file or directory"
        )

    monkeypatch.setattr(sentinel_mod, "git", failing_git)
    s: Sentinel = env["sentinel"]
    result = await s.run_attempt(env["run"], env["attempt"], model=env["model"], harness=FakeHarness([]))
    assert result.failure_class is FailureClass.INFRA
    assert "clone interrupted" in result.reason
    events = await env["store"].list_events(attempt_id=env["attempt"].id, kind="failure")
    assert [e.payload.get("failure_class") for e in events] == ["infra"]


async def test_cleanup_keeps_the_session_log(env) -> None:
    """The only record of what a pod spent must outlive the home that holds it."""
    s: Sentinel = env["sentinel"]
    ws = await s.provision(env["run"], env["attempt"], branch="fix/issue-1")
    session = ws.dsh_home / "sessions" / "--work--" / "session-abc" / "session.jsonl.zstd"
    session.parent.mkdir(parents=True)
    session.write_bytes(b"\x28\xb5\x2f\xfdnot really zstd, but a file")
    s._workspace = ws  # noqa: SLF001 - cleanup reads the workspace it provisioned

    # A push alone still needs its workspace for CI and merge checklist reads.
    # Exercise destructive cleanup only once the attempt has actually finished.
    await env["store"].update_attempt_state(env["attempt"].id, State.DONE)
    await s.cleanup(pushed=True)

    kept = env["root"] / SESSION_LOG_DIRNAME / f"{env['attempt'].id}.jsonl.zstd"
    assert kept.exists() and kept.read_bytes().endswith(b"a file")
    assert not ws.dsh_home.exists()


async def test_the_log_store_is_not_pruned_as_a_workspace(env) -> None:
    s: Sentinel = env["sentinel"]
    root = env["root"]
    logs = root / SESSION_LOG_DIRNAME
    logs.mkdir(parents=True, exist_ok=True)
    (logs / "old.jsonl.zstd").write_bytes(b"kept")
    for name in ("a.1", "b.1", "c.1", "d.1", "e.1"):  # more than keep_workspaces
        (root / name).mkdir(parents=True, exist_ok=True)

    await s.cleanup(pushed=False)

    assert (logs / "old.jsonl.zstd").exists()
