"""A pushed, CI-green attempt reaches the critic even with an evidence gap (#241).

Measured on CT 100 on 2026-09-10: of 31 runs that pushed a branch, exactly one
reached the critic. The other 30 parked at `verify failed: missing evidence:
tests-red-green, build-log (attempt 3 of 3)` — the pod ran the tests and the
build and *then* committed again, so the evidence no longer bound to the final
tree, and the review stage never ran. The PRs piled up on Gitea unreviewed.

The rule under test: an attempt whose branch already carries an open PR is not
parked by the verify gate. It walks on to CI and the critic carrying its gap
list. The merge gate is untouched — an approved-but-unproven PR still stays
open (`test_the_merge_gate_still_refuses_an_unproven_pr`).
"""

from __future__ import annotations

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

from fleet.evidence import evidence_gaps
from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.model import EventKind, State, Verdict


class Recording:
    """A scripted pod that keeps every context pack it was handed."""

    name = "recording"

    def __init__(self, seen: list[str], inner) -> None:
        self.seen = seen
        self.inner = inner

    def attach(self, hooks) -> None:
        self.inner.attach(hooks)

    async def run(self, **kw):
        self.seen.append(kw["task_path"].read_text())
        return await self.inner.run(**kw)


def no_evidence_harness(value: str) -> FakeHarness:
    """Commits a real change and records nothing — the shape #241 measured."""
    return FakeHarness(
        [
            ("touch", "src/thing.py", value),
            ("commit", "another go at it"),
            ("tokens", 1000, 250),
            ("exit", "done", "changed the constant again"),
        ]
    )


@pytest.fixture
async def world(store, tmp_path):
    """One `bug` issue. Attempt 1 is evidenced; every later attempt is not."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    contexts: list[str] = []

    def harness_for(attempt):
        if attempt.n == 1:
            return Recording(contexts, fixing_harness())
        return Recording(contexts, no_evidence_harness(f"VALUE = {attempt.n + 1}\n"))

    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=harness_for,
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop, "tmp_path": tmp_path, "contexts": contexts}


async def ci(world, attempt, state: str) -> None:
    gitea = world["gitea"]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, state, {"fleet-ci": state})
    if state == "failure":
        gitea.diagnostics = {
            (REPO, pr.head_sha): {
                "jobs": [{"id": 1, "run_id": 2, "status": "failure", "log_excerpt": "FAILED tests/test_x.py::test_y"}],
                "errors": [],
            }
        }


async def to_second_attempt(world):
    """Attempt 1 pushes an evidenced fix and opens the PR; CI reds it.

    That leaves attempt 2 queued on a branch that already has an open PR —
    exactly the state run `0459` was in when its evidence retry parked.
    """
    store, loop = world["store"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    first = (await store.list_attempts())[0]
    assert first.state is State.CI_WAIT
    await ci(world, first, "failure")
    await loop.poll_ci()
    attempts = await store.list_attempts(run_id=first.run_id)
    assert [a.n for a in attempts] == [1, 2]
    return attempts[1]


# ------------------------------------------------------------------ (a) to review


async def test_a_pushed_pr_with_an_evidence_gap_reaches_review_instead_of_parking(world) -> None:
    store, loop = world["store"], world["loop"]
    second = await to_second_attempt(world)

    await loop.tick()
    await loop.wait_idle()

    second = await store.get_attempt(second.id)
    assert second.state is State.CI_WAIT, "the gap did not park the attempt"
    assert len(await store.list_attempts(run_id=second.run_id)) == 2, "no attempt was consumed"

    events = await store.list_events(attempt_id=second.id, kind=EventKind.VERIFY, limit=5)
    assert events and events[0].payload["gaps"] == ["tests-red-green"]
    assert "missing evidence" in events[0].payload["reason"]

    await ci(world, second, "success")
    await loop.tick()
    await loop.wait_idle()

    verdicts = await store.list_events(attempt_id=second.id, kind=EventKind.VERDICT, limit=5)
    assert verdicts, "the critic ran on an attempt that would have parked"


# --------------------------------------------------------------------- (b) parks


async def test_an_evidence_gap_with_no_pr_still_parks(store, tmp_path) -> None:
    """Nothing was pushed, so there is nothing for a reviewer to look at."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Needs evidence", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: fixing_harness(evidence=()))

    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2]
    assert attempts[0].state is State.PARKED
    assert "missing evidence: tests-red-green" in attempts[0].reason
    assert gitea.prs.get(REPO) in (None, [])
    assert await store.list_events(attempt_id=attempts[0].id, kind=EventKind.VERIFY, limit=5) == []


# ------------------------------------------------------------ (c) the critic sees


async def test_the_critics_context_names_the_gaps(world) -> None:
    loop = world["loop"]
    seen: list[str] = []
    loop.critic_factory = lambda a, pod: Recording(seen, critic_harness("held", "1. Not bound to the final commit."))
    second = await to_second_attempt(world)

    await loop.tick()
    await loop.wait_idle()
    await ci(world, second, "success")
    await loop.tick()
    await loop.wait_idle()

    assert seen, "the critic pod ran"
    assert "Evidence gaps recorded by the verifier" in seen[0]
    assert "tests-red-green" in seen[0]


async def test_critic_refreshes_resolved_gaps_before_building_context(world) -> None:
    store, loop = world["store"], world["loop"]
    seen: list[str] = []
    loop.critic_factory = lambda a, pod: Recording(seen, critic_harness("approved"))
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    # The old verify snapshot preceded the final evidence binding at push.
    await store.add_event(attempt.id, EventKind.VERIFY, {"gaps": ["tests-red-green"], "outcome": "to-review"})
    await ci(world, attempt, "success")
    await loop.tick()
    await loop.wait_idle()
    assert seen
    assert "Evidence gaps recorded by the verifier" not in seen[0]
    assert "The latest verifier check passed" in seen[0]
    assert (await store.get_attempt(attempt.id)).state is State.DONE


async def test_successful_reverification_supersedes_old_gaps(world) -> None:
    store, loop = world["store"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    run = await store.get_run(attempt.run_id)
    await store.add_event(attempt.id, EventKind.VERIFY, {"gaps": ["tests-red-green"], "outcome": "to-review"})
    assert await loop._stage_verify(run, attempt, loop.workflow_for(run).stage("verify"), None, None)
    events = await store.list_events(attempt.id, kind=EventKind.VERIFY, limit=1)
    assert events[0].payload["gaps"] == []


async def test_empty_gap_snapshot_clears_older_gap_context(world) -> None:
    store, loop = world["store"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    run = await store.get_run(attempt.run_id)
    await store.add_event(attempt.id, EventKind.VERIFY, {"gaps": ["tests-red-green"]})
    await store.add_event(attempt.id, EventKind.VERIFY, {"gaps": []})
    assert await loop.sentinel_factory()._evidence_gaps(run) == []


# ------------------------------------------------------------- (d) held → fix


async def test_a_held_gap_reaches_the_next_fix_attempts_context(world) -> None:
    store, loop = world["store"], world["loop"]
    loop.critic_factory = lambda a, pod: critic_harness(
        "held", "1. Run tests.run against base and branch after the final commit."
    )
    second = await to_second_attempt(world)

    await loop.tick()
    await loop.wait_idle()
    await ci(world, second, "success")
    await loop.tick()
    await loop.wait_idle()

    verdicts = await store.list_events(attempt_id=second.id, kind=EventKind.VERDICT, limit=5)
    assert verdicts and verdicts[0].payload["verdict"] == str(Verdict.HELD)
    attempts = await store.list_attempts(run_id=second.run_id)
    assert [a.n for a in attempts] == [1, 2, 3], "a held verdict sends the author back in"

    await loop.tick()
    await loop.wait_idle()
    third = world["contexts"][-1]
    assert "Evidence gaps recorded by the verifier" in third
    assert "tests-red-green" in third
    assert "Reviewer hold" in third


# ------------------------------------------------------------- the merge gate


async def test_the_merge_gate_still_refuses_an_unproven_pr(world) -> None:
    """Approved with the gap still open: nothing merges, and the ledger says why."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    second = await to_second_attempt(world)

    await loop.tick()
    await loop.wait_idle()
    await ci(world, second, "success")
    await loop.tick()
    await loop.wait_idle()

    run = await store.get_run(second.run_id)
    ok, why = await loop._require_evidence_complete(run, await store.get_attempt(second.id))
    assert ok is False and "missing evidence" in why
    assert not any(p.merged for p in gitea.prs.get(REPO, []))
    merges = await store.list_events(attempt_id=second.id, kind=EventKind.MERGE, limit=5)
    assert (await store.get_attempt(second.id)).state is State.PARKED
    assert "missing evidence" in ((await store.get_attempt(second.id)).reason or "") or merges


# ------------------------------------------------------------------ the parser


def test_evidence_gaps_only_reads_the_missing_evidence_failure() -> None:
    assert evidence_gaps("missing evidence: tests-red-green, build-log") == ["tests-red-green", "build-log"]
    assert evidence_gaps("no commits on the branch") == []
    assert evidence_gaps("missing acceptance plan: call task.plan") == []
    assert evidence_gaps("") == []


def test_unbound_evidence_is_repairable_too() -> None:
    assert evidence_gaps("evidence unbound: tests-red-green") == ["tests-red-green"]
    assert evidence_gaps("evidence unbound: tests-red-green; missing evidence: build-log") == [
        "tests-red-green", "build-log",
    ]
    assert evidence_gaps("sourced-data: no current workspace provenance") == []
