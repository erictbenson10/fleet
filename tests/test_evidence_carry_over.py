"""Evidence survives the fleet's own base merges; environmental failures are not results.

The loop this closes (measured 2026-09-23, corner#1150 PR #2796 and ~18 other
held runs): evidence is recorded at head A, the fleet merges master into the
PR branch (head B), the tree changes, the binding no longer matches, the
critic holds "not bound to the final commit", and the next retry merges master
again. Carry-over is decided by `base_only_carry`, conservatively.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from wp2_support import REPO, make_attempt, make_config, make_reconcile

from fleet.evidence import (
    base_only_carry,
    environmental_failure,
    is_infra_record,
    latest_prior,
    localize_command,
    provenance,
)
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State
from fleet.workflow import Stage


def _git(cwd: Path, *args: str) -> str:
    proc = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True)
    assert proc.returncode == 0, f"git {' '.join(args)} failed: {proc.stderr}"
    return proc.stdout.strip()


def _write(repo: Path, rel: str, text: str) -> None:
    path = repo / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _commit(repo: Path, message: str, **files: str) -> str:
    for key, text in files.items():
        stem, ext = key.replace("__", "/").rsplit("_", 1)  # src__feat_py -> src/feat.py
        _write(repo, f"{stem}.{ext}", text)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path) -> SimpleNamespace:
    """master with app code and a PR branch whose head A carries the evidence."""
    path = tmp_path / "ws"
    path.mkdir()
    _git(path, "init", "-q", "-b", "master")
    _git(path, "config", "user.email", "t@fleet.test")
    _git(path, "config", "user.name", "t")
    _commit(
        path,
        "seed",
        src__feat_py="VALUE = 1\n",
        src__other_py="OTHER = 1\n",
        lib__helper_py="HELP = 1\n",
        tests__test_other_py="def test_other():\n    assert True\n",
        docs__guide_md="# guide\n",
        pyproject_toml="[project]\nname = 'x'\n",
    )
    _git(path, "checkout", "-q", "-b", "fix/issue-1")
    head_a = _commit(
        path,
        "fix",
        src__feat_py="VALUE = 2\n",
        tests__test_feat_py="from src.feat import VALUE\n\ndef test_value():\n    assert VALUE == 2\n",
    )
    return SimpleNamespace(path=path, a=head_a)


def _base_change(repo: SimpleNamespace, message: str, **files: str) -> None:
    _git(repo.path, "checkout", "-q", "master")
    _commit(repo.path, message, **files)
    _git(repo.path, "checkout", "-q", "fix/issue-1")


def _merge_master(repo: SimpleNamespace) -> str:
    _git(repo.path, "merge", "-q", "--no-edit", "master")
    return _git(repo.path, "rev-parse", "HEAD")


CMD = "pytest tests/test_feat.py -q"


# ------------------------------------------------------------ base_only_carry


def test_carries_over_a_pure_base_merge(repo):
    _base_change(repo, "docs", docs__guide_md="# guide v2\n")
    head_b = _merge_master(repo)
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd=CMD)
    assert ok, why
    assert "base-only merge" in why


def test_no_carry_when_a_pr_commit_follows_the_evidence(repo):
    _base_change(repo, "docs", docs__guide_md="# guide v2\n")
    _merge_master(repo)
    head_c = _commit(repo.path, "more work", src__feat_py="VALUE = 3\n")
    ok, why = base_only_carry(repo.path, repo.a, head_c, "master", cmd=CMD)
    assert not ok
    assert "non-base commit" in why


def test_no_carry_when_the_pr_commit_is_itself_a_merge_resolution_change(repo):
    """A PR edit hidden inside the merge commit changes the PR's own patch."""
    _base_change(repo, "docs", docs__guide_md="# guide v2\n")
    _git(repo.path, "merge", "-q", "--no-commit", "master")
    _write(repo.path, "src/feat.py", "VALUE = 99\n")
    _git(repo.path, "add", "-A")
    _git(repo.path, "commit", "-q", "--no-edit")
    head_b = _git(repo.path, "rev-parse", "HEAD")
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd=CMD)
    assert not ok
    assert "patch differs" in why


def test_no_carry_when_the_base_touched_the_test_commands_paths(repo):
    _base_change(repo, "tests", tests__test_other_py="def test_other():\n    assert 1\n")
    head_b = _merge_master(repo)
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd="pytest tests -q")
    assert not ok
    assert "tests/test_other.py" in why


def test_no_carry_when_the_base_touched_the_declared_scope(repo):
    _base_change(repo, "helper", lib__helper_py="HELP = 2\n")
    head_b = _merge_master(repo)
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd=CMD, scope=["`lib/helper.py` — shared math"])
    assert not ok
    assert "lib/helper.py" in why
    # Without it in scope the same merge carries.
    assert base_only_carry(repo.path, repo.a, head_b, "master", cmd=CMD)[0]


def test_no_carry_when_the_base_changed_a_build_input(repo):
    _base_change(repo, "deps", pyproject_toml="[project]\nname = 'x'\nversion = '2'\n")
    head_b = _merge_master(repo)
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd=CMD)
    assert not ok
    assert "build input pyproject.toml" in why


def test_no_carry_when_the_base_merge_conflicted(repo):
    _base_change(repo, "same line", src__feat_py="VALUE = 5\n")
    subprocess.run(["git", "merge", "--no-edit", "master"], cwd=repo.path, capture_output=True)
    _write(repo.path, "src/feat.py", "VALUE = 2\n")  # resolve to the PR side
    _git(repo.path, "add", "-A")
    _git(repo.path, "commit", "-q", "--no-edit")
    head_b = _git(repo.path, "rev-parse", "HEAD")
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd=CMD)
    assert not ok


def test_no_carry_when_the_command_names_no_path(repo):
    _base_change(repo, "docs", docs__guide_md="# guide v2\n")
    head_b = _merge_master(repo)
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd="pytest -q")
    assert not ok
    assert "names no path" in why


def test_worktree_absolute_paths_in_the_command_are_read_as_repo_paths(repo, tmp_path):
    _base_change(repo, "tests", tests__test_other_py="def test_other():\n    assert 1\n")
    head_b = _merge_master(repo)
    cmd = f"cd {tmp_path}/work/3c32.1/tests && pytest -q"
    ok, why = base_only_carry(repo.path, repo.a, head_b, "master", cmd=cmd, workdir=tmp_path / "work")
    assert not ok and "tests/test_other.py" in why


def test_unknown_heads_fail_closed(repo):
    assert not base_only_carry(repo.path, "0" * 40, repo.a, "master", cmd=CMD)[0]
    assert not base_only_carry(repo.path, repo.a, repo.a, "master", cmd=CMD)[0]
    assert not base_only_carry(repo.path, repo.a, repo.a + "x", "nope", cmd=CMD)[0]


# --------------------------------------------------- environmental failures


def test_environmental_failures_are_classified_narrowly():
    gone = "bash: line 1: cd: /var/lib/fleet/work/cb8a.1: No such file or directory\n"
    assert "working directory missing" in environmental_failure("cd /var/lib/fleet/work/cb8a.1 && x", 1, gone)
    assert environmental_failure("npm run build", 127, "sh: 1: next: not found")
    assert environmental_failure("npm run build", 1, "sh: 1: next: not found\n")
    assert environmental_failure("pytest", 1, "FAILED tests/test_x.py::test_y - user: not found") is None
    assert environmental_failure("pytest", 1, "E   assert 1 == 2") is None
    assert environmental_failure("pytest", 0, "cd: /x: No such file or directory") is None


def test_legacy_failed_build_log_with_a_swept_worktree_is_infra(tmp_path):
    log = tmp_path / "build.log"
    log.write_text("$ cd /var/lib/fleet/work/3c32.1/client && npm run build\n\n"
                   "bash: line 1: cd: /var/lib/fleet/work/3c32.1/client: No such file or directory\n")
    payload = {"type": "build-log", "ok": False, "artifact_path": str(log), "cmd": "cd x && npm run build"}
    assert is_infra_record(payload)
    red = tmp_path / "red.log"
    red.write_text("error TS2322: Type 'string' is not assignable\n")
    assert not is_infra_record({**payload, "artifact_path": str(red)})
    assert not is_infra_record({**payload, "ok": True})
    assert is_infra_record({"type": "build-log", "ok": False, "infra_error": "working directory missing"})


def test_localize_command_rewrites_only_the_attempts_own_worktree():
    cmd = "cd /var/lib/fleet/work/3c32.1/client && CIRCLE_NODE_TOTAL=4 npm run build"
    assert localize_command(cmd, "/var/lib/fleet/work", "3c32.1") == "cd ./client && CIRCLE_NODE_TOTAL=4 npm run build"
    assert localize_command("cd /var/lib/fleet/work/3c32.1.review && make", "/var/lib/fleet/work", "3c32.1") == (
        "cd . && make"
    )
    other = "cd /var/lib/fleet/work/9999.1/client && make"
    assert localize_command(other, "/var/lib/fleet/work", "3c32.1") == other


async def test_build_run_records_a_swept_worktree_as_infra_not_a_red_build(store, tmp_path):
    from fleet.mcp_tools import exec_ops
    from fleet.mcp_tools.context import CmdResult

    run, attempt = await make_attempt(store)
    ws = tmp_path / "w"
    ws.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "master"], cwd=ws, check=True)

    class Ctx:
        readonly_workspace = False
        cmd_timeout_s = 60
        attempt_id = attempt.id

        def __init__(self):
            self.recorded: list[tuple] = []
            self.notes: dict = {}

        async def run_cmd(self, cmd, timeout_s=None):
            return CmdResult(code=1, out="", err="bash: line 1: cd: /var/lib/fleet/work/x.1: No such file or directory")

        def artifact_path(self, name):
            return tmp_path / name

        async def record_evidence(self, kind, ok, path=None, **rest):
            self.recorded.append((kind, ok, rest))

        def note(self, **kw):
            self.notes.update(kw)

    ctx = Ctx()
    result = await exec_ops.build_run(ctx, {"cmd": "cd /var/lib/fleet/work/x.1 && npm run build"})
    assert result["failure_class"] == "infra"
    assert ctx.recorded == [("build-log", False, {"cmd": "cd /var/lib/fleet/work/x.1 && npm run build",
                                                  "infra_error": ctx.recorded[0][2]["infra_error"]})]


# ------------------------------------------------------- verify_gates wiring


@pytest.fixture
async def world(store, tmp_path, repo):
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Regression", labels=["bug"])
    run, attempt = await make_attempt(store, state=State.REVIEW, branch="fix/issue-1")
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    await store.add_event(attempt.id, EventKind.PUSH, {"pr": pr.number})
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    return SimpleNamespace(cfg=cfg, store=store, gitea=gitea, run=run, attempt=attempt, pr=pr, loop=loop, repo=repo)


async def _record_at_a(w, kind: str, *, ok: bool = True, **extra) -> None:
    log = w.repo.path.parent / f"{kind}.log"
    log.write_text("ok\n")
    await w.store.add_event(
        w.attempt.id,
        EventKind.EVIDENCE,
        {"type": kind, "ok": ok, "cmd": CMD, "artifact_path": str(log),
         "provenance": provenance(w.repo.path, "master"), **extra},
    )


def _set_pr_head(w, sha: str) -> None:
    for pr in w.gitea._prs[REPO]:
        if pr.number == w.pr.number:
            pr.head_sha = sha


async def test_verify_gates_carries_evidence_across_the_fleets_base_merge(world):
    w = world
    await _record_at_a(w, "tests-red-green")
    _base_change(w.repo, "docs", docs__guide_md="# guide v2\n")
    head_b = _merge_master(w.repo)
    _set_pr_head(w, head_b)
    stage = Stage(id="verify", gates=["tests-red-green"])
    ok, why = await w.loop.verify_gates(w.attempt, None, None, stage, workspace=w.repo.path, workspace_base="master")
    assert (ok, why) == (True, "")
    newest = (await w.store.list_events(attempt_id=w.attempt.id, kind=EventKind.EVIDENCE, limit=1))[0]
    assert newest.payload["provenance"]["head_sha"] == head_b
    assert newest.payload["carried_from"] and "base-only merge" in newest.payload["carry"]
    # The merge stage re-check has no workspace: the rebound record answers it.
    assert await w.loop.verify_gates(w.attempt, None, None, stage) == (True, "")


async def test_verify_gates_does_not_carry_when_the_base_touched_the_tests(world):
    w = world
    await _record_at_a(w, "tests-red-green")
    _base_change(w.repo, "tests", tests__test_feat_py="def test_value():\n    assert True\n")
    subprocess.run(["git", "merge", "--no-edit", "master"], cwd=w.repo.path, capture_output=True)
    _git(w.repo.path, "checkout", "--theirs", "--", ".")
    _git(w.repo.path, "add", "-A")
    subprocess.run(["git", "commit", "-q", "--no-edit"], cwd=w.repo.path, capture_output=True)
    head_b = _git(w.repo.path, "rev-parse", "HEAD")
    _set_pr_head(w, head_b)
    stage = Stage(id="verify", gates=["tests-red-green"])
    ok, why = await w.loop.verify_gates(w.attempt, None, None, stage, workspace=w.repo.path, workspace_base="master")
    assert not ok
    assert "tests-red-green" in why


async def test_an_infra_failure_after_success_does_not_revoke_it(world, tmp_path):
    """A replayed build that died on a swept worktree must not shadow a real pass."""
    w = world
    await _record_at_a(w, "build-log")
    gone = tmp_path / "gone.log"
    gone.write_text("bash: line 1: cd: /var/lib/fleet/work/3c32.1/client: No such file or directory\n")
    await w.store.add_event(
        w.attempt.id,
        EventKind.EVIDENCE,
        {"type": "build-log", "ok": False, "cmd": CMD, "artifact_path": str(gone),
         "provenance": provenance(w.repo.path, "master")},
    )
    _set_pr_head(w, w.repo.a)
    stage = Stage(id="verify", gates=["build-log"])
    assert await w.loop.verify_gates(w.attempt, None, None, stage) == (True, "")
    # ...while a genuine newer failure still revokes it.
    red = tmp_path / "red.log"
    red.write_text("Type error: x is not assignable\n")
    await w.store.add_event(
        w.attempt.id,
        EventKind.EVIDENCE,
        {"type": "build-log", "ok": False, "cmd": CMD, "artifact_path": str(red),
         "provenance": provenance(w.repo.path, "master")},
    )
    assert (await w.loop.verify_gates(w.attempt, None, None, stage))[0] is False


async def test_latest_prior_skips_infra_records(world):
    w = world
    await _record_at_a(w, "build-log")
    await w.store.add_event(w.attempt.id, EventKind.EVIDENCE,
                            {"type": "build-log", "ok": False, "infra_error": "working directory missing"})
    second = await w.store.create_attempt(w.run.id, 2, branch=w.attempt.branch)
    prior = await latest_prior(w.store, second)
    assert prior["build-log"].payload["ok"] is True


# --------------------------------------------- infra replay re-runs, not parks


async def test_evidence_hold_with_only_infra_gaps_is_rerun_by_the_fleet(world):
    w = world
    loop, store = w.loop, w.store
    head = w.repo.a
    _set_pr_head(w, head)
    await store.add_event(w.attempt.id, EventKind.VERDICT,
                          {"verdict": "held", "head_sha": head,
                           "reason": "HOLD — build-log is not bound to the final commit"})
    await store.add_event(w.attempt.id, EventKind.VERIFY,
                          {"outcome": "repair-ran", "gaps": ["build-log"], "wrote": [], "head_sha": head,
                           "infra": {"build-log": "working directory missing: /var/lib/fleet/work/3c32.1/client"}})

    async def not_ready(run, attempt, h):
        return False

    loop._evidence_hold_ready = not_ready
    await loop._hold(w.run, w.attempt, "HOLD — build-log is not bound to the final commit", None)
    attempts = await store.list_attempts(run_id=w.run.id)
    assert [a.n for a in attempts] == [1, 2]
    first = await store.get_attempt(w.attempt.id)
    assert first.state is State.PARKED and str(first.failure_class) == "infra"
    assert "infrastructure error" in (first.reason or "")


async def test_evidence_hold_with_a_real_gap_still_parks(world):
    w = world
    loop, store = w.loop, w.store
    head = w.repo.a
    _set_pr_head(w, head)
    await store.add_event(w.attempt.id, EventKind.VERDICT,
                          {"verdict": "held", "head_sha": head, "reason": "missing evidence: tests-red-green"})
    await store.add_event(w.attempt.id, EventKind.VERIFY,
                          {"outcome": "repair-ran", "gaps": ["tests-red-green"], "wrote": [], "head_sha": head,
                           "infra": {}})

    async def not_ready(run, attempt, h):
        return False

    loop._evidence_hold_ready = not_ready
    await loop._hold(w.run, w.attempt, "missing evidence: tests-red-green", None)
    assert len(await store.list_attempts(run_id=w.run.id)) == 1
    first = await store.get_attempt(w.attempt.id)
    assert first.state is State.PARKED and "evidence repair required" in (first.reason or "")


async def test_an_unchanged_replay_is_not_repeated_every_tick(world):
    w = world
    head = w.repo.a
    await w.store.add_event(w.attempt.id, EventKind.VERIFY,
                            {"outcome": "repair-ran", "gaps": ["build-log"], "wrote": [], "head_sha": head})
    assert await w.loop._replayed_recently(w.attempt, head, ["build-log"])
    assert not await w.loop._replayed_recently(w.attempt, "other", ["build-log"])
    assert not await w.loop._replayed_recently(w.attempt, head, ["build-log", "tests-red-green"])


# ------------------------------------------- already-merged / closed close out


async def _park(w, reason: str = "evidence repair required: HOLD") -> None:
    await w.loop._park(w.run, w.attempt, reason, None)


async def test_blocked_run_whose_pr_merged_closes_out(world):
    w = world
    await _park(w)
    for pr in w.gitea._prs[REPO]:
        pr.state, pr.merged = "closed", True
    assert await w.loop.sweep_resolved_blocked() == 1
    run = await w.store.get_run(w.run.id)
    assert run.state is State.DONE
    merges = await w.store.list_events(attempt_id=w.attempt.id, kind=EventKind.MERGE, limit=5)
    assert merges and merges[0].payload["external"] is True
    # Read at most once an hour: a second tick does nothing.
    assert await w.loop.sweep_resolved_blocked() == 0


async def test_blocked_run_whose_issue_closed_closes_out(world):
    w = world
    await _park(w)
    await w.gitea.close_issue(REPO, 1)
    assert await w.loop.sweep_resolved_blocked() == 1
    run = await w.store.get_run(w.run.id)
    assert run.state is State.DONE
    assert await w.store.list_run_events(w.run.id, kind="issue.resolved", limit=1)


async def test_blocked_run_with_open_issue_and_open_pr_stays_blocked(world):
    w = world
    await _park(w)
    assert await w.loop.sweep_resolved_blocked() == 0
    assert (await w.store.get_run(w.run.id)).state is State.PARKED


async def test_pr_closed_without_merge_on_an_open_issue_stays_for_a_human(world):
    w = world
    await _park(w)
    for pr in w.gitea._prs[REPO]:
        pr.state = "closed"
    assert await w.loop.sweep_resolved_blocked() == 0
    assert (await w.store.get_run(w.run.id)).state is State.PARKED
