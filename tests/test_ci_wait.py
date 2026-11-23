"""`ci_wait` must advance past a skipped PR job, and must not wait forever.

cornerstone/fleet#111: the first fleet-authored PR (PR #108) went green on
`fleet-ci`, but the `deploy` job is `if:`-skipped on `pull_request` and Gitea
leaves its commit status at `pending` forever — so `combined_status` never
left `pending` and no fleet-authored PR ever reached the critic. The ledger
showed `{"fleet CI / fleet-ci": "success", "fleet CI / deploy": "pending"}`
every 10 seconds, forever. Two halves:

1. **A skipped job is not a pending job.** Gates act on the contexts the repo
   actually owes: per-repo `ci.required_contexts` when the operator named the
   set, otherwise every context whose job the Actions run did not mark
   `skipped`.
2. **`ci_wait` has a deadline.** A runner that never reports — offline, a
   workflow that never starts, a repo with no CI at all — parks the attempt
   with "CI never reported" instead of waiting on forever.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from wp2_support import (
    REPO,
    critic_harness,
    fixing_harness,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
)

from fleet.config import Config
from fleet.gitea import FakeGitea, reduce_for_gating
from fleet.model import EventKind, FailureClass, Outcome, State
from fleet.reconcile import HELD_LABEL

# ------------------------------------------------------- the gating reducer


@pytest.mark.parametrize(
    ("contexts", "required", "skipped", "expected"),
    [
        # The incident: one green, one pending-but-skipped.
        ({"fleet-ci": "success", "deploy": "pending"}, None, {"deploy"}, "success"),
        # The runner's `<workflow> / <job>` context spelling matches too.
        ({"fleet CI / fleet-ci": "success", "fleet CI / deploy": "pending"}, None, {"fleet CI / deploy"}, "success"),
        # Nothing skipped: a pending context is still a pending context.
        ({"fleet-ci": "success", "deploy": "pending"}, None, set(), "pending"),
        # Narrowing can never hide a real failure.
        ({"fleet-ci": "failure", "deploy": "pending"}, None, {"deploy"}, "failure"),
        # Explicit list: a failing context outside it does not hold the gate.
        ({"fleet-ci": "success", "deploy": "failure"}, ["fleet-ci"], None, "success"),
        # Explicit list: a required context that has not reported yet is unknown,
        # not success.
        ({"deploy": "pending"}, ["fleet-ci"], None, "unknown"),
        # Every context skipped is nothing reported, and nothing is not green.
        ({"deploy": "pending"}, None, {"deploy"}, "unknown"),
        # A context whose *state* is `skipped` keeps folding into success as
        # before; that is a different thing from a skipped Actions job.
        ({"lint": "skipped", "build": "success"}, None, set(), "success"),
    ],
)
def test_reduce_for_gating(contexts, required, skipped, expected) -> None:
    assert reduce_for_gating(contexts, required, skipped).state == expected


def test_ci_config_defaults_and_per_repo() -> None:
    cfg = Config()
    assert cfg.ci.required_for(REPO) is None  # unset repo: derive from the Actions run
    assert cfg.ci.wait_deadline_s == 3600

    cfg = Config(ci={"required_contexts": {REPO: ["fleet-ci"]}, "wait_deadline_s": 60})
    assert cfg.ci.required_for(REPO) == ["fleet-ci"]
    assert cfg.ci.required_for("other/repo") is None


# --------------------------------------------------------- loop behaviour


@pytest.fixture
async def world(store, tmp_path):
    """A reconcile loop over one repo with one `bug` issue (as in test_reconcile)."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop, "tmp_path": tmp_path}


async def _drive_to_ci_wait(store, gitea, loop) -> tuple[Any, Any]:
    """One tick: the issue is picked up, fixed, pushed, and waiting on CI."""
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    assert pr is not None
    return attempt, pr


def _seed_incident(gitea: FakeGitea, sha: str) -> None:
    """The exact shape of PR #108's ledger: fleet-ci green, deploy pending-forever."""
    gitea.set_ci(REPO, sha, "pending", {"fleet-ci": "success", "deploy": "pending"})
    gitea.seed_actions(REPO, sha, "fleet CI", {"fleet-ci": "success", "deploy": "skipped"})


async def test_a_skipped_pr_job_does_not_hold_ci_wait(world) -> None:
    """The incident: green CI plus an `if:`-skipped job must advance, not stall."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, pr = await _drive_to_ci_wait(store, gitea, loop)
    _seed_incident(gitea, pr.head_sha)

    await loop.poll_ci()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.REVIEW, "a skipped job is not a CI result the attempt owes"

    # The ledger reads the gated state, so the panel stops showing the lie.
    ci_events = await store.list_events(attempt_id=attempt.id, kind=EventKind.CI, limit=10)
    polls = [e for e in ci_events if "status" in e.payload]
    assert polls and polls[0].payload["status"] == "success"
    assert "deploy" not in polls[0].payload["contexts"]


async def test_a_pr_with_a_skipped_deploy_job_reaches_the_critic_and_merges(world) -> None:
    """End to end: the failure was that no fleet-authored PR ever reached the critic."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, pr = await _drive_to_ci_wait(store, gitea, loop)
    _seed_incident(gitea, pr.head_sha)

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.DONE
    assert after.outcome is Outcome.DONE
    assert any(p.merged for p in gitea.prs.get(REPO, []))
    verdicts = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=5)
    assert verdicts and verdicts[0].payload["verdict"] == "approved", "the critic ran"


async def test_explicit_required_contexts_gate_without_an_actions_run(store, tmp_path) -> None:
    """`ci.required_contexts` is the authority on its own; no Actions query is needed."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, ci={"required_contexts": {REPO: ["fleet-ci"]}})
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", labels=["bug"])
    loop = make_reconcile(
        store, cfg, gitea, tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    attempt, pr = await _drive_to_ci_wait(store, gitea, loop)
    gitea.set_ci(REPO, pr.head_sha, "pending", {"fleet-ci": "success", "deploy": "pending"})
    # No Actions run is seeded at all: only the explicit list decides.

    await loop.poll_ci()

    assert (await store.get_attempt(attempt.id)).state is State.REVIEW
    assert gitea.calls.get("skipped_status_contexts", 0) == 0, "the list is closed; the run is not consulted"


async def test_a_truly_pending_context_still_waits(world) -> None:
    """The fix narrows what is waited on; it does not skip what is owed."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, pr = await _drive_to_ci_wait(store, gitea, loop)
    gitea.set_ci(REPO, pr.head_sha, "pending", {"fleet-ci": "pending", "deploy": "pending"})
    gitea.seed_actions(REPO, pr.head_sha, "fleet CI", {"fleet-ci": "", "deploy": "skipped"})

    await loop.poll_ci()

    assert (await store.get_attempt(attempt.id)).state is State.CI_WAIT


async def test_merge_gate_treats_the_skipped_context_as_gone(world) -> None:
    """The same narrowing feeds the `ci_green` merge requirement, or a green
    attempt would park at merge with "CI is pending"."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, pr = await _drive_to_ci_wait(store, gitea, loop)
    run = await store.get_run(attempt.run_id)
    _seed_incident(gitea, pr.head_sha)

    ok, why = await loop._require_ci_green(run, attempt)  # noqa: SLF001 - the gate is the unit

    assert ok is True, why


async def test_ci_wait_deadline_parks_with_ci_never_reported(store, tmp_path) -> None:
    """No runner, no workflow, no CI at all: `pending`/`unknown` is not a verdict,
    and nothing else looks at `ci_wait`, so the deadline parks it audibly."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, ci={"wait_deadline_s": 1})
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", labels=["bug"])
    loop = make_reconcile(
        store, cfg, gitea, tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    attempt, _ = await _drive_to_ci_wait(store, gitea, loop)
    # CI never reports.
    await asyncio.sleep(1.1)

    await loop.poll_ci()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED
    assert "CI timeout" in (after.reason or "")
    assert after.failure_class is FailureClass.INFRA
    assert HELD_LABEL in gitea.labels_for(REPO, 1), "a park is labelled like every other park"


async def test_a_fresh_ci_wait_is_not_overdue(world) -> None:
    """The deadline is a floor under a broken runner, not a timer on a healthy one."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await _drive_to_ci_wait(store, gitea, loop)
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "pending", {"fleet-ci": "pending"})

    await loop.poll_ci()

    assert (await store.get_attempt(attempt.id)).state is State.CI_WAIT


def test_missing_one_of_multiple_required_contexts_is_not_green():
    assert reduce_for_gating({"tests": "success"}, ["tests", "security"]).state == "unknown"


async def test_skipped_jobs_are_bound_to_latest_workflow_and_commit():
    import httpx

    from fleet.gitea import GiteaClient

    def handler(request):
        if request.url.path.endswith("/actions/runs"):
            return httpx.Response(200, json={"workflow_runs": [
                {"id": 4, "head_sha": "other", "path": "ci.yml"},
                {"id": 3, "head_sha": "current", "path": "ci.yml", "name": "CI"},
                {"id": 2, "head_sha": "current", "path": "ci.yml", "name": "CI"},
            ]})
        assert request.url.path.endswith("/runs/3/jobs")
        return httpx.Response(200, json={"jobs": [
            {"name": "deploy", "status": "skipped", "head_sha": "current"},
            {"name": "tests", "status": "running", "head_sha": "current"},
        ]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = GiteaClient("https://gitea.test", "fake", client=http)
        assert await client.skipped_status_contexts(REPO, "current") == {"deploy", "CI / deploy"}
