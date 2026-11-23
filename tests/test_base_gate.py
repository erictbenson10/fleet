"""The merge stage's base-branch gate (cornerstone/fleet#200).

Three rules, one story. Twenty individually green PRs merged in an hour left
corner's master red three times on 2026-09-06, and the fleet merged straight
through it: nothing checked that a PR's head contained the base head, nothing
watched the push run a merge produced, and nothing stopped the next merge from
landing on a red master. So:

- a stale head is merged up and re-enters CI before it may land,
- every merge's base push run is watched and recorded as `master_run` evidence,
- a red base withholds every merge into it, visibly, until a base run is green.

Everything here runs against a real Postgres, the local bare-repo origin and
`FakeGitea`, which now models a base branch's tip moving under an open PR.
"""

from __future__ import annotations

from pathlib import Path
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
    seed_route,
)

from fleet.ci_runs import failing_jobs, is_base_verdict_run, is_push_run, log_excerpt, run_state
from fleet.cli.tui import base_red_lines, header_line
from fleet.gitea import ActionJob, FakeGitea
from fleet.model import EventKind, State, Verdict
from fleet.reconcile import priority_rank
from fleet.store import base_red_key

FIXTURE_LOG = Path(__file__).parent / "fixtures" / "ci_job_failure.log"


@pytest.fixture
async def world(store, tmp_path):
    """A reconcile loop over one repo with one `bug` issue, as in `test_reconcile`."""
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
    # Model the server update in the bare origin as well as the API response,
    # so the reviewer really clones the new head rather than an invented SHA.
    from wp2_support import git
    def update_branch(repo, branch):
        origin = tmp_path / "origins" / f"{repo}.git"
        old = git("rev-parse", branch, cwd=origin).strip()
        tree = git("rev-parse", f"{old}^{{tree}}", cwd=origin).strip()
        new = git("-c", "user.name=test", "-c", "user.email=test@fleet.test",
                  "commit-tree", tree, "-p", old, "-m", "server branch update", cwd=origin).strip()
        git("update-ref", f"refs/heads/{branch}", new, cwd=origin)
        return new
    gitea.rebase_branch = update_branch
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop, "tmp_path": tmp_path}


async def drive_to_review(world: dict[str, Any]):
    """Tick until the attempt is approved and sitting at the merge stage."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    return attempt, pr


def job(name: str, conclusion: str, run_id: int = 1, job_id: int = 1, status: str = "completed") -> ActionJob:
    return ActionJob(
        id=job_id,
        run_id=run_id,
        name=name,
        status=status,
        conclusion=conclusion,
        started_at=None,
        completed_at=None,
        html_url="",
    )


# ------------------------------------------------------- reading a run's jobs


def test_a_cancelled_deploy_job_does_not_red_a_run() -> None:
    """The Gitea quirk that made green PRs read red (corner#1574).

    `deploy-staging` / `deploy-prod` are cancelled by design on a run that is
    not going to deploy, and the *combined commit status* inherits the
    cancellation as `failure`. Job conclusions are the truth.
    """
    jobs = [
        job("ingest-ci", "success", job_id=1),
        job("client-ci", "success", job_id=2),
        job("deploy-staging", "cancelled", job_id=3),
        job("deploy-prod", "cancelled", job_id=4),
    ]
    assert run_state(jobs) == "success"
    assert failing_jobs(jobs) == []


def test_a_cancelled_test_job_and_a_failed_deploy_still_red_the_run() -> None:
    """Only `deploy-*`/`rollback-*` *cancellations* are forgiven, nothing else."""
    assert run_state([job("client-ci", "cancelled")]) == "failure"
    assert run_state([job("deploy-prod", "failure")]) == "failure"
    running = job("client-ci", "", status="in_progress")
    assert run_state([job("ingest-ci", "success"), running]) == "pending", "a job still running is not a verdict"
    assert run_state([]) == "unknown", "no jobs is not a pass"


def _deferred_release_run(**overrides: str) -> list[ActionJob]:
    """corner run 6739 (2026-09-23): everything green but `release-complete`, which exited 3 on a deferred reload."""
    conclusions = {
        "ingest-ci": "success",
        "client-ci": "success",
        "migration-check": "skipped",
        "deploy-staging": "success",
        "staging-browser-smoke": "success",
        "deploy-prod": "success",
        "release-complete": "failure",
        "deploy-failure-page": "skipped",
        "production-rollback": "skipped",
        "rollback-and-notify": "skipped",
    }
    conclusions.update(overrides)
    return [job(name, c, job_id=i) for i, (name, c) in enumerate(conclusions.items(), start=1)]


def test_a_release_gate_only_failure_after_successful_deploys_is_green() -> None:
    """2026-09-23: a deferred Dagster reload is an incomplete release, not a red master."""
    jobs = _deferred_release_run()
    assert run_state(jobs) == "success"
    assert failing_jobs(jobs) == []


def test_a_release_gate_failure_with_a_failed_deploy_stays_red() -> None:
    jobs = _deferred_release_run(**{"deploy-prod": "failure"})
    assert run_state(jobs) == "failure"
    assert {j.name for j in failing_jobs(jobs)} == {"deploy-prod", "release-complete"}
    cancelled = _deferred_release_run(**{"deploy-prod": "cancelled"})
    assert run_state(cancelled) == "failure", "a cancelled deploy did not release anything"


def test_a_release_gate_failure_with_a_failed_test_job_stays_red() -> None:
    jobs = _deferred_release_run(**{"client-ci": "failure"})
    assert run_state(jobs) == "failure"
    assert {j.name for j in failing_jobs(jobs)} == {"client-ci", "release-complete"}


def test_a_release_gate_failure_without_any_deploy_stays_red() -> None:
    """A run that deployed nothing (a PR run: deploys skipped) proves no release, so the rule never applies."""
    jobs = [job("client-ci", "success", job_id=1), job("deploy-prod", "skipped", job_id=2),
            job("release-complete", "failure", job_id=3)]
    assert run_state(jobs) == "failure"
    assert run_state([job("client-ci", "success"), job("release-complete", "failure", job_id=2)]) == "failure"


def test_a_dispatch_of_the_base_workflow_is_a_base_verdict_but_a_schedule_is_not() -> None:
    """A `workflow_dispatch` on master is corner's recovery lever; a `schedule` probe never gates (2026-09-17)."""
    gitea = FakeGitea()
    push = gitea.seed_action_run(REPO, 1, event="push")
    dispatch = gitea.seed_action_run(REPO, 2, event="workflow_dispatch")
    other_dispatch = gitea.seed_action_run(REPO, 3, workflow="rollback", event="workflow_dispatch")
    schedule = gitea.seed_action_run(REPO, 4, workflow="ci", event="schedule")
    assert is_base_verdict_run(push, {"ci"}) and is_base_verdict_run(dispatch, {"ci"})
    assert not is_base_verdict_run(other_dispatch, {"ci"}), "a dispatch of another workflow says nothing"
    assert not is_base_verdict_run(schedule, {"ci"}) and not is_base_verdict_run(schedule)
    assert not is_push_run(dispatch), "the merge watch still reads only the push run"


def test_log_excerpt_is_the_window_around_the_last_failure() -> None:
    """The excerpt a human would paste: the tail around the last `FAIL|Error|exitcode`."""
    lines = FIXTURE_LOG.read_text(encoding="utf-8").splitlines()
    excerpt = log_excerpt(lines, limit=60)

    assert "FAIL client/__tests__/features/campaigns/CriteriaWizard.test.tsx" in excerpt
    assert "Tests:       1 failed, 412 passed, 413 total" in excerpt
    assert len(excerpt.splitlines()) <= 60
    # The runner's timestamps and ANSI are gone, and so is the token the log echoed.
    assert "2026-09-06T21:" not in excerpt
    assert "\x1b[" not in excerpt
    assert "abc123def456" not in excerpt
    # The group header early in the log mentions "error" and is not the failure.
    assert "##[group]" not in excerpt


def test_log_excerpt_falls_back_to_the_tail_when_nothing_matches() -> None:
    excerpt = log_excerpt([f"line {i}" for i in range(200)], limit=5)
    assert excerpt.splitlines() == [f"line {i}" for i in range(195, 200)]


# --------------------------------------------------------------- up_to_date


async def test_a_stale_head_is_merged_up_and_re_enters_ci_instead_of_merging(world) -> None:
    """The head must contain the base head, or CI went green on something else."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, pr = await drive_to_review(world)
    # Someone else merged: master moved on under this PR.
    gitea.advance_branch(REPO, "master", "someone-elses-merge")

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert not [p for p in gitea.prs.get(REPO, []) if p.merged], "a stale head must not merge"
    assert after.state is State.CI_WAIT, "the updated branch goes back through CI"
    rebases = await store.list_events(attempt_id=attempt.id, kind=EventKind.REBASE, limit=5)
    assert rebases and rebases[0].payload["reason"] == "stale-base"
    updated = await gitea.get_pr(REPO, pr.number)
    assert updated.merge_base == "someone-elses-merge"
    assert updated.head_sha != pr.head_sha, "the branch really was updated"


async def test_the_updated_head_requires_new_ci_and_a_fresh_critic(world) -> None:
    """Approval of the old head cannot authorize the updated commit."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await drive_to_review(world)
    gitea.advance_branch(REPO, "master", "someone-elses-merge")
    await loop.tick()
    await loop.wait_idle()

    updated = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, updated.head_sha, "success", {"fleet-ci": "success"})
    await loop.tick()  # ci goes green -> review -> already approved -> merge
    await loop.wait_idle()
    await loop.tick()
    await loop.wait_idle()

    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "the updated head merged"
    verdicts = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=10)
    assert len(verdicts) == 2, "the updated head requires an independent review"
    assert verdicts[0].payload["head_sha"] == updated.head_sha


async def test_an_unreadable_base_withholds_the_merge(world) -> None:
    """"Cannot tell" is not "stale": Gitea's own mergeable check still applies."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await drive_to_review(world)
    run = await store.get_run(attempt.run_id)
    gitea.fail("branch_sha")

    ok, why = await loop._require_up_to_date(run, attempt)  # noqa: SLF001 - the invariant is the unit
    assert ok is False and "cannot verify" in why


# -------------------------------------------------- the master push run watch


async def merge_and_watch(world) -> tuple[Any, str]:
    """Drive the happy path through the merge and return `(attempt, merge sha)`."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await drive_to_review(world)
    await loop.tick()
    await loop.wait_idle()
    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "the happy path still merges"
    sha = await gitea.branch_sha(REPO, "master")
    watches = await store.kv_prefix("base_watch:")
    assert watches, "every merge leaves a watch on the base push run"
    assert next(iter(watches.values()))["sha"] == sha
    return attempt, sha


async def test_a_green_master_run_is_recorded_as_evidence_and_clears_the_watch(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, sha = await merge_and_watch(world)
    gitea.seed_action_run(REPO, 11, branch="master", conclusion="success", head_sha=sha)
    gitea.seed_action_job(REPO, 11, 111, "ingest-ci", conclusion="success")
    gitea.seed_action_job(REPO, 11, 112, "deploy-staging", conclusion="success")
    gitea.seed_action_job(REPO, 11, 113, "deploy-prod", conclusion="success")

    report = await loop.tick()
    await loop.wait_idle()

    assert report.base_runs == 1
    evidence = [
        e.payload
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=20)
        if e.payload.get("type") == "master_run"
    ]
    assert evidence and evidence[0]["ok"] is True
    assert evidence[0]["deploy-staging"] == "success" and evidence[0]["deploy-prod"] == "success"
    assert not await store.kv_prefix("base_red:")
    assert not await store.kv_prefix("base_watch:"), "a resolved watch is dropped"


async def test_a_red_master_run_marks_the_base_red_and_keeps_the_excerpt(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, sha = await merge_and_watch(world)
    gitea.seed_action_run(REPO, 12, branch="master", conclusion="failure", head_sha=sha)
    gitea.seed_action_job(REPO, 12, 121, "ingest-ci", conclusion="success")
    gitea.seed_action_job(
        REPO, 12, 122, "client-ci", conclusion="failure", log=FIXTURE_LOG.read_text(encoding="utf-8").splitlines()
    )
    gitea.seed_action_job(REPO, 12, 123, "deploy-prod", conclusion="cancelled")

    await loop.tick()
    await loop.wait_idle()

    record = await store.kv_get(base_red_key(REPO, "master"))
    assert record, "the base is red"
    assert record["jobs"] == ["client-ci"], "a cancelled deploy job is not a failure"
    assert "CriteriaWizard" in record["excerpt"], "the failing job's log excerpt is kept for the fixer"
    evidence = [
        e.payload
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=20)
        if e.payload.get("type") == "master_run"
    ]
    assert evidence and evidence[0]["ok"] is False and evidence[0]["state"] == "failure"


async def test_a_run_whose_only_failure_is_a_cancelled_deploy_is_green(world) -> None:
    """The 2026-09-06 quirk, end to end: it must not red the base."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    _attempt, sha = await merge_and_watch(world)
    gitea.seed_action_run(REPO, 13, branch="master", conclusion="failure", head_sha=sha)
    gitea.seed_action_job(REPO, 13, 131, "client-ci", conclusion="success")
    gitea.seed_action_job(REPO, 13, 132, "deploy-staging", conclusion="cancelled")

    await loop.tick()
    await loop.wait_idle()

    assert not await store.kv_prefix("base_red:"), "a cancelled deploy job is not a red master"


async def test_a_failed_schedule_run_on_the_merged_sha_is_not_the_merge_verdict(world) -> None:
    """corner 2026-09-17: run 4538 (`push`, success) and 4539 (`schedule`, failure) both sat on `0dbb0d7b`.

    The watch must read the push run. Reading whichever run matched the sha
    first recorded a failing probe as the merge's own result and reddened master.
    """
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, sha = await merge_and_watch(world)
    gitea.seed_action_run(REPO, 4538, branch="master", conclusion="success", head_sha=sha, event="push")
    gitea.seed_action_job(REPO, 4538, 45381, "ingest-ci", conclusion="success")
    gitea.seed_action_run(
        REPO, 4539, branch="master", workflow="llm-path-probe", conclusion="failure", head_sha=sha, event="schedule"
    )
    gitea.seed_action_job(REPO, 4539, 45391, "probe", conclusion="failure")

    report = await loop.tick()
    await loop.wait_idle()

    assert report.base_runs == 1
    evidence = [
        e.payload
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=20)
        if e.payload.get("type") == "master_run"
    ]
    assert evidence and evidence[0]["ok"] is True and evidence[0]["run"] == 4538
    assert not await store.kv_prefix("base_red:"), "a failed schedule run is not a red master"
    assert not await store.kv_prefix("base_watch:")


async def test_a_schedule_run_alone_is_not_yet_the_push_run(world) -> None:
    """Only a `schedule` run exists on the merged sha so far: that is "no push run yet", and the watch waits."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, sha = await merge_and_watch(world)
    gitea.seed_action_run(
        REPO, 4539, branch="master", workflow="llm-path-probe", conclusion="failure", head_sha=sha, event="schedule"
    )
    gitea.seed_action_job(REPO, 4539, 45391, "probe", conclusion="failure")

    report = await loop.tick()
    await loop.wait_idle()

    assert report.base_runs == 0, "the watch is not resolved by a run that is not the push run"
    assert await store.kv_prefix("base_watch:"), "the watch stays open for the push run"
    assert not await store.kv_prefix("base_red:")
    evidence = [
        e.payload
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=20)
        if e.payload.get("type") == "master_run"
    ]
    assert not evidence, "nothing is recorded against the merge until its push run exists"


# ------------------------------------------------------------- the red gate


async def test_a_red_base_withholds_the_merge_with_a_visible_reason(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await drive_to_review(world)
    await store.kv_set(
        base_red_key(REPO, "master"),
        {
            "repo": REPO,
            "branch": "master",
            "since": "2026-09-06T21:00:00+00:00",
            "run": 4211,
            "url": "https://gitea.test/run/4211",
            "jobs": ["client-ci"],
        },
    )

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert not [p for p in gitea.prs.get(REPO, []) if p.merged], "nothing merges onto a red master"
    assert after.state is State.REVIEW, "a red base is not this attempt's fault: it waits, it is not parked"
    assert "merges withheld" in (after.reason or "") and "4211" in (after.reason or "")
    assert any("Not merging yet" in c.body for c in gitea.comments_for(REPO, 1))

    # And it is visible, which is the whole point (fleet#176).
    stats = await store.stats_for_watch()
    assert [r["branch"] for r in stats["base_red"]] == ["master"]
    assert "merges withheld" in " ".join(base_red_lines(stats))
    assert "MERGES WITHHELD" in header_line(stats, {"daemon": "up"}, 200)


async def test_the_designated_red_base_issue_may_merge(world) -> None:
    """The escalated ci-failure issue is the one PR allowed to land on a red base."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await drive_to_review(world)
    await store.kv_set(
        base_red_key(REPO, "master"),
        {
            "repo": REPO,
            "branch": "master",
            "since": "2026-09-20T17:14:00+00:00",
            "run": 6159,
            "url": "https://gitea.test/run/6159",
            "jobs": ["staging-browser-smoke"],
            "issue": 1,
        },
    )

    await loop.tick()
    await loop.wait_idle()

    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "the designated red-base issue must be able to land"
    after = await store.get_attempt(attempt.id)
    assert "merges withheld" not in (after.reason or "")


async def test_a_green_base_run_clears_the_gate_and_the_merge_lands(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await drive_to_review(world)
    await store.kv_set(
        base_red_key(REPO, "master"),
        {"repo": REPO, "branch": "master", "since": "2026-09-06T21:00:00+00:00", "run": 20, "jobs": ["client-ci"]},
    )
    await loop.tick()
    await loop.wait_idle()
    assert not [p for p in gitea.prs.get(REPO, []) if p.merged]

    # A human fixed master: a newer push run on the base is green.
    gitea.seed_action_run(REPO, 21, branch="master", conclusion="success", head_sha="human-fix")
    gitea.seed_action_job(REPO, 21, 211, "client-ci", conclusion="success")

    await loop.tick()  # poll_base_runs clears the gate; review() re-drives the merge
    await loop.wait_idle()
    await loop.tick()
    await loop.wait_idle()

    assert not await store.kv_prefix("base_red:"), "a green base run clears the gate"
    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "the withheld merge lands once master is green"
    verdicts = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=10)
    assert len(verdicts) == 1 and verdicts[0].payload["verdict"] == str(Verdict.APPROVED)


async def test_a_newer_failed_schedule_run_does_not_hide_the_green_push_run(world) -> None:
    """corner 2026-09-17: `base_red` pinned to run 5402 for hours while push CI on master was green.

    The newest completed run on master was a failed `schedule` probe, so "the
    newest completed run" never read green and nine approved attempts waited in
    `review`. The refresh must look at the newest completed *push* run.
    """
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    _attempt, _ = await drive_to_review(world)
    await store.kv_set(
        base_red_key(REPO, "master"),
        {"repo": REPO, "branch": "master", "since": "2026-09-17T07:01:42+00:00", "run": 5402, "jobs": ["smoke"]},
    )
    # A human pushed a fix: its push run is green ...
    gitea.seed_action_run(REPO, 4538, branch="master", conclusion="success", head_sha="0dbb0d7b", event="push")
    gitea.seed_action_job(REPO, 4538, 45381, "client-ci", conclusion="success")
    # ... and a scheduled probe that ran later on the same sha failed.
    gitea.seed_action_run(
        REPO, 4539, branch="master", workflow="llm-path-probe", conclusion="failure", head_sha="0dbb0d7b",
        event="schedule",
    )
    gitea.seed_action_job(REPO, 4539, 45391, "probe", conclusion="failure")

    await loop.tick()
    await loop.wait_idle()

    assert not await store.kv_prefix("base_red:"), "the newest green push run clears the gate"


async def test_a_release_gate_only_master_run_does_not_red_the_base(world) -> None:
    """corner run 6739 end to end: the merge watch must not withhold merges over a deferred release."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, sha = await merge_and_watch(world)
    gitea.seed_action_run(REPO, 6739, branch="master", conclusion="failure", head_sha=sha)
    for i, j in enumerate(_deferred_release_run(), start=1):
        gitea.seed_action_job(REPO, 6739, 67390 + i, j.name, conclusion=j.conclusion)

    await loop.tick()
    await loop.wait_idle()

    assert not await store.kv_prefix("base_red:"), "a deferred release is not a red master"
    evidence = [
        e.payload
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=20)
        if e.payload.get("type") == "master_run"
    ]
    assert evidence and evidence[0]["ok"] is True


async def test_a_gate_set_on_a_release_gate_only_run_is_released_on_re_read(world) -> None:
    """The gate an older rule set on run 6739 clears once the recorded run itself reads green."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await store.kv_set(
        base_red_key(REPO, "master"),
        {"repo": REPO, "branch": "master", "since": "2026-09-23T06:40:00+00:00", "run": 6739, "workflow": "ci",
         "jobs": ["release-complete"]},
    )
    gitea.seed_action_run(REPO, 6739, branch="master", conclusion="failure", head_sha="deferred")
    for i, j in enumerate(_deferred_release_run(), start=1):
        gitea.seed_action_job(REPO, 6739, 67390 + i, j.name, conclusion=j.conclusion)

    await loop.poll_base_runs()

    assert not await store.kv_prefix("base_red:")


async def test_a_green_dispatch_run_on_the_base_clears_the_gate(world) -> None:
    """The documented recovery lever — dispatch CI on master — must be able to release the gate."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await store.kv_set(
        base_red_key(REPO, "master"),
        {"repo": REPO, "branch": "master", "since": "2026-09-23T06:40:00+00:00", "run": 6739, "workflow": "ci",
         "jobs": ["client-ci"]},
    )
    gitea.seed_action_run(REPO, 6739, branch="master", conclusion="failure", head_sha="tip")
    gitea.seed_action_job(REPO, 6739, 67391, "client-ci", conclusion="failure")
    gitea.seed_action_run(REPO, 6750, branch="master", conclusion="success", head_sha="tip", event="workflow_dispatch")
    gitea.seed_action_job(REPO, 6750, 67501, "client-ci", conclusion="success")

    await loop.poll_base_runs()

    assert not await store.kv_prefix("base_red:"), "a green dispatch of the base workflow clears the gate"


async def test_a_green_schedule_or_foreign_dispatch_does_not_clear_the_gate(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await store.kv_set(
        base_red_key(REPO, "master"),
        {"repo": REPO, "branch": "master", "since": "2026-09-23T06:40:00+00:00", "run": 6739, "workflow": "ci",
         "jobs": ["client-ci"]},
    )
    gitea.seed_action_run(REPO, 6739, branch="master", conclusion="failure", head_sha="tip")
    gitea.seed_action_job(REPO, 6739, 67391, "client-ci", conclusion="failure")
    gitea.seed_action_run(REPO, 6751, branch="master", workflow="rollback", conclusion="success", head_sha="tip",
                          event="workflow_dispatch")
    gitea.seed_action_job(REPO, 6751, 67511, "rollback", conclusion="success")
    gitea.seed_action_run(REPO, 6752, branch="master", conclusion="success", head_sha="tip", event="schedule")
    gitea.seed_action_job(REPO, 6752, 67521, "client-ci", conclusion="success")

    await loop.poll_base_runs()

    assert await store.kv_get(base_red_key(REPO, "master")), "neither a schedule nor a foreign dispatch clears it"


async def test_a_red_newest_push_run_keeps_the_gate(world) -> None:
    """The filter must not release the gate on a red push run just because a schedule run happens to be green."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    _attempt, _ = await drive_to_review(world)
    await store.kv_set(
        base_red_key(REPO, "master"),
        {"repo": REPO, "branch": "master", "since": "2026-09-17T07:01:42+00:00", "run": 5402, "jobs": ["smoke"]},
    )
    gitea.seed_action_run(REPO, 5403, branch="master", conclusion="failure", head_sha="still-broken", event="push")
    gitea.seed_action_job(REPO, 5403, 54031, "client-ci", conclusion="failure")
    gitea.seed_action_run(
        REPO, 5404, branch="master", workflow="deploy-test", conclusion="success", head_sha="still-broken",
        event="schedule",
    )
    gitea.seed_action_job(REPO, 5404, 54041, "deploy-test", conclusion="success")

    await loop.tick()
    await loop.wait_idle()

    assert await store.kv_get(base_red_key(REPO, "master")), "a red push run keeps the gate"
    assert not [p for p in gitea.prs.get(REPO, []) if p.merged], "nothing merges onto a red master"


async def test_the_red_master_issue_is_escalated_with_the_log_excerpt(world) -> None:
    """The ci-failure issue for the run that reddened the base becomes critical."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    _attempt, sha = await merge_and_watch(world)
    gitea.seed_issue(
        REPO,
        90,
        "CI: ci/client-ci failed on master",
        body=f"CI failed on `master`.\n\n- **Commit**: `{sha}`\n",
        labels=["bug", "ci-failure", "priority:high"],
    )
    gitea.seed_action_run(REPO, 14, branch="master", conclusion="failure", head_sha=sha)
    gitea.seed_action_job(
        REPO, 14, 141, "client-ci", conclusion="failure", log=FIXTURE_LOG.read_text(encoding="utf-8").splitlines()
    )

    await loop.tick()
    await loop.wait_idle()

    assert "priority:critical" in gitea.labels_for(REPO, 90)
    bodies = [c.body for c in gitea.comments_for(REPO, 90)]
    assert any("CriteriaWizard" in b for b in bodies), "the failing job's log reaches the issue the fixer reads"
    record = await store.kv_get(base_red_key(REPO, "master"))
    assert record["issue"] == 90

    # Ticking again must not post the same excerpt twice.
    await loop.tick()
    await loop.wait_idle()
    # A fixer may also comment while the second tick runs. Only the keyed
    # base-failure excerpt must be idempotent.
    marker = "fleet:base-red:14"
    assert sum(marker in body for body in bodies) == 1
    assert sum(marker in comment.body for comment in gitea.comments_for(REPO, 90)) == 1


# --------------------------------------------------------- priority admission


def test_priority_rank_puts_critical_first() -> None:
    assert priority_rank(["bug", "priority:critical"]) < priority_rank(["bug", "priority:high"])
    assert priority_rank(["bug"]) < priority_rank(["bug", "priority:low"])


async def test_a_critical_issue_is_admitted_ahead_of_the_queue(store, tmp_path) -> None:
    """A red-master fix outranks everything queued: nothing else can merge until it lands."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    ordinary_run = await store.create_run(REPO, 1, "bugfix", run_id="0001")
    ordinary = await store.create_attempt(ordinary_run.id, 1)
    await seed_route(store, issue=1, labels_seen=["bug", "priority:medium"])
    critical_run = await store.create_run(REPO, 2, "bugfix", run_id="ffff")
    critical = await store.create_attempt(critical_run.id, 1)
    await seed_route(store, issue=2, labels_seen=["bug", "ci-failure", "priority:critical"])

    order = [a.id for a, _ in await loop._prioritized_attempts(State.QUEUED)]
    assert order.index(critical.id) < order.index(ordinary.id)
    assert {critical_run.id, ordinary_run.id} == {critical.run_id, ordinary.run_id}
