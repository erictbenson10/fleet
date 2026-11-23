"""A pod that finds the work already done has not failed.

6de5.3 on bugfix-testbed#30 ran seven tool calls cleanly, found the branch
already carried the fix (from a retired agent, PR open), ran the suite, saw it
green and stopped. fleetd scored that `task: no changes produced`,
fingerprinted it and parked the run — burning an attempt on a run with nothing
wrong with it, which every stale issue would repeat (cornerstone/fleet#93).
"""

from __future__ import annotations

from pathlib import Path

import pytest
from wp2_support import REPO, git, make_attempt, make_config, make_origin, origin_for, seed_model

from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.lease import Lease
from fleet.model import EventKind, FailureClass, Outcome, State
from fleet.reconcile import Reconcile
from fleet.sentinel import ALREADY_FIXED_REASON, Sentinel, branch_name
from fleet.workflow import Stage


@pytest.fixture
async def env(store, tmp_path):
    """`sentinel_env`, plus the handles a test needs to write to the origin."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    model = await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    lease = Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s)
    sentinel = Sentinel(store, cfg, lease=lease, gitea=gitea, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)
    leased = await lease.acquire(attempt, model=model, ctx_reserve=2000, state=State.RUNNING)
    return {
        "store": store,
        "gitea": gitea,
        "sentinel": sentinel,
        "run": run,
        "attempt": leased,
        "model": model,
        "origin": tmp_path / "origins" / f"{REPO}.git",
        "tmp_path": tmp_path,
    }


def seed_branch(env: dict, message: str = "the earlier agent's fix") -> str:
    """Put a commit on the run's branch in the origin, as an earlier agent would."""
    branch = branch_name(env["run"])
    work: Path = env["tmp_path"] / "earlier"
    git("clone", str(env["origin"]), str(work), cwd=env["tmp_path"])
    git("config", "user.email", "earlier@fleet.test", cwd=work)
    git("config", "user.name", "earlier", cwd=work)
    git("checkout", "-b", branch, cwd=work)
    (work / "src" / "thing.py").write_text("VALUE = 2\n", encoding="utf-8")
    git("add", "-A", cwd=work)
    git("commit", "-m", message, cwd=work)
    git("push", "-u", "origin", branch, cwd=work)
    return branch


async def record_tests_run(store, attempt_id: str, passed: bool = True, against: str = "branch") -> None:
    """The event `fleet-mcp` writes for `tests.run` — from another process, in production."""
    await store.add_event(
        attempt_id,
        EventKind.TOOL_CALL,
        {"tool": "tests.run", "ok": True, "against": against, "passed": passed, "exit_code": 0 if passed else 1},
    )


async def _run(env: dict, summary: str = "the branch already has the fix; tests pass"):
    harness = FakeHarness([("exit", "done", summary)])
    return await env["sentinel"].run_attempt(env["run"], env["attempt"], model=env["model"], harness=harness)


# ------------------------------------------------------------------ (a) declined


async def test_a_green_branch_ahead_of_base_is_declined_not_failed(env) -> None:
    branch = seed_branch(env)
    await record_tests_run(env["store"], env["attempt"].id)

    result = await _run(env)

    assert result.outcome is Outcome.DECLINED
    assert result.failure_class is None
    assert ALREADY_FIXED_REASON in result.reason and branch in result.reason
    failures = await env["store"].list_events(attempt_id=env["attempt"].id, kind=EventKind.FAILURE, limit=5)
    assert failures == [], "an attempt that found the work done has not failed"


async def test_the_issue_is_told_where_the_fix_is(env) -> None:
    branch = seed_branch(env)
    await record_tests_run(env["store"], env["attempt"].id)
    await _run(env)

    bodies = [c.body for c in env["gitea"].comments_for(REPO, 1)]
    assert any(branch in b and "already fixed" in b.lower() for b in bodies), bodies


# ---------------------------------------------------------------- (b) to review


async def test_an_open_pr_sends_the_attempt_on_to_review(env) -> None:
    branch = seed_branch(env)
    pr = await env["gitea"].open_or_update_pr(
        REPO, head=branch, base="master", title="the earlier agent's fix", body="from before this run"
    )
    # The fake provider must name the actual remote head to prove no push is needed.
    env["gitea"].prs[REPO][0].head_sha = git("rev-parse", branch, cwd=env["origin"]).strip()
    await record_tests_run(env["store"], env["attempt"].id)

    result = await _run(env)

    # `done` with no failure class is what reconcile walks through
    # verify → push → ci → review; declining here would skip the critic.
    assert result.outcome is Outcome.DONE
    assert result.failure_class is None
    assert result.pushed is True, "the remote is already at this head; push must not run again"
    assert pr.html_url in result.reason


async def test_existing_fix_passes_verification_without_new_commits_but_still_needs_evidence(env) -> None:
    """A retry adding missing evidence must reach CI/review, not burn another attempt."""
    branch = seed_branch(env)
    await env["gitea"].open_or_update_pr(
        REPO, head=branch, base="master", title="the earlier agent's fix", body="from before this run"
    )
    await record_tests_run(env["store"], env["attempt"].id)
    result = await _run(env)
    loop = Reconcile(env["store"], env["sentinel"].cfg, gitea=env["gitea"], node="test-node")
    stage = Stage(id="verify", gates=["tests-red-green"])

    assert result.commits == 0, "do not attribute the earlier agent's commits to this attempt"
    assert await loop.verify_gates(env["attempt"], result, None, stage) == (False, "missing evidence: tests-red-green")
    await env["store"].add_event(env["attempt"].id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": True})
    assert await loop.verify_gates(env["attempt"], result, None, stage) == (True, "")


# ------------------------------------------------------- (c) unchanged verdicts


async def test_a_branch_level_with_base_is_still_no_changes_produced(env) -> None:
    """Nothing was fixed anywhere: the original verdict is the right one."""
    await record_tests_run(env["store"], env["attempt"].id)

    result = await _run(env, summary="I could not reproduce it")

    assert result.outcome is Outcome.ERROR
    assert result.failure_class is FailureClass.TASK


async def test_a_red_branch_is_still_a_failure(env) -> None:
    seed_branch(env)
    await record_tests_run(env["store"], env["attempt"].id, passed=False)

    result = await _run(env, summary="the suite is red and I could not fix it")

    assert result.outcome is Outcome.ERROR
    assert result.failure_class is FailureClass.TASK


async def test_tests_run_against_base_does_not_count_as_the_branch_being_green(env) -> None:
    seed_branch(env)
    await record_tests_run(env["store"], env["attempt"].id, against="base")

    result = await _run(env)

    assert result.outcome is Outcome.ERROR
    assert result.failure_class is FailureClass.TASK


async def test_the_last_run_wins_when_the_suite_was_broken_after_being_green(env) -> None:
    seed_branch(env)
    await record_tests_run(env["store"], env["attempt"].id, passed=True)
    await record_tests_run(env["store"], env["attempt"].id, passed=False)

    result = await _run(env)

    assert result.outcome is Outcome.ERROR
    assert result.failure_class is FailureClass.TASK
