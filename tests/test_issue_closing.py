"""The fleet closes what it landed and retires what it declined.

Spec §4.6 strips closing keywords from agent text so Gitea never closes an
issue on its own; the fleet is meant to close it once the fix really landed.
Two endings used to leave the issue open and trigger-labelled forever:

* the run's own PR merged outside the fleet (a human merge, a bundle) — the
  run went `done` and nothing closed the issue;
* the run was declined — terminal by design, but still counted as unworked.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from wp2_support import REPO, make_attempt, make_config, make_origin, make_reconcile, seed_model

from fleet.gitea import FakeGitea
from fleet.model import EventKind, Outcome, State
from fleet.reconcile import DECLINED_LABEL, ISSUE_CLOSED_EVENT, TickReport
from fleet.resolution import referenced_issues, verb_prefixed_issue_ref

MERGE_SHA = "a" * 40
BASE_SHA = "b" * 40


# ----------------------------------------------------------- reference parsing


@pytest.mark.parametrize(
    "text,issue,expected",
    [
        ("refs #12", 12, True),
        ("refs: cornerstone/testbed#12", 12, True),
        ("refs #842, #2461 and #12", 12, True),
        ("refs #842 (already closed; #2509 only fixes a mock), #2461 (#2465), #12 (#2509), #2347", 12, True),
        ("closes #2612 #2474 #12", 12, True),
        ("refs #120", 12, False),
        ("refs other/repo#12", 12, False),
        ("see #12 for context", 12, False),
        ("refs #3. Unrelated: #12 is another bug", 12, False),
    ],
)
def test_verb_reference_lists(text, issue, expected):
    assert verb_prefixed_issue_ref(text, issue, repo="cornerstone/testbed") is expected


def test_referenced_issues_reads_every_list_on_the_page():
    body = "closes #1 #2\nrefs #3 (#4), #5, other/repo#6\nfixes cornerstone/testbed#7"
    # `(#4)` is an aside (a PR number in a bundle), not a list member.
    assert referenced_issues(body, repo="cornerstone/testbed") == {1, 2, 3, 5, 7}


# --------------------------------------------------------------------- world


@pytest.fixture
async def world(store, tmp_path):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    return loop, store, gitea


def _verdict(fixes: str = "yes") -> dict:
    return {
        "verdict": "approved",
        "head_sha": "c" * 40,
        "reason": f"Verdict: MERGE\nFixes the issue: {fixes} — the button reports again.\nTests: real",
    }


async def _landed_run(world, *, merged=True, fixes="yes"):
    """A run whose PR (#N) carries `refs #1`, parked, with the PR merged by a human."""
    loop, store, gitea = world
    run, attempt = await make_attempt(store, state=State.REVIEW, branch="fix/issue-1")
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    await store.add_event(attempt.id, EventKind.PUSH, {"pr": pr.number})
    if fixes:
        await store.add_event(attempt.id, EventKind.VERDICT, _verdict(fixes))
    await loop._park(run, attempt, "review advisory: the critic kept failing", None)
    gitea.seed_branch(REPO, "master", BASE_SHA)
    for seeded in gitea._prs[REPO]:
        if merged:
            seeded.state, seeded.merged, seeded.merge_commit_sha = "closed", True, MERGE_SHA
    return run, attempt, pr


def _comments(gitea, marker):
    return [c.body for c in gitea.comments_for(REPO, 1) if marker in c.body]


# ------------------------------------------------------------ close on landing


async def test_an_externally_merged_fleet_pr_closes_its_issue_with_evidence(world):
    loop, store, gitea = world
    run, attempt, pr = await _landed_run(world)

    assert await loop.sweep_resolved_blocked() == 1

    assert (await gitea.get_issue(REPO, 1)).state == "closed"
    assert (await store.get_run(run.id)).state is State.DONE
    [body] = _comments(gitea, f"fleet:landed={run.id}")
    assert f"PR #{pr.number}" in body and MERGE_SHA in body and BASE_SHA in body
    assert "Fixes the issue: yes" in body
    events = await store.list_run_events(run.id, kind=ISSUE_CLOSED_EVENT, limit=5)
    assert len(events) == 1 and events[0].payload["merge_commit"] == MERGE_SHA


async def test_closing_on_landing_is_idempotent_and_respects_a_reopen(world):
    loop, store, gitea = world
    run, attempt, pr = await _landed_run(world)
    await loop.sweep_resolved_blocked()
    # A human reopens: the fleet closed it once and must not close it again.
    gitea._issue(REPO, 1).state = "open"
    fresh = await gitea.get_pr(REPO, pr.number)
    assert await loop._close_landed_issue(run, attempt, fresh, landed_by="outside the fleet") is False
    assert (await gitea.get_issue(REPO, 1)).state == "open"
    assert len(_comments(gitea, "fleet:landed=")) == 1


async def test_an_already_closed_issue_gets_no_second_comment(world):
    loop, store, gitea = world
    run, attempt, pr = await _landed_run(world)
    await gitea.close_issue(REPO, 1)
    fresh = await gitea.get_pr(REPO, pr.number)
    assert await loop._close_landed_issue(run, attempt, fresh, landed_by="outside the fleet") is False
    assert _comments(gitea, "fleet:landed=") == []


async def test_a_merge_commit_missing_from_the_base_head_does_not_close(world):
    loop, store, gitea = world
    run, attempt, pr = await _landed_run(world)
    gitea.seed_compare(REPO, BASE_SHA, MERGE_SHA, [{"sha": MERGE_SHA, "message": "not on master"}])

    await loop.sweep_resolved_blocked()

    assert (await store.get_run(run.id)).state is State.DONE  # the merge itself is still recorded
    assert (await gitea.get_issue(REPO, 1)).state == "open"
    assert _comments(gitea, "fleet:landed=") == []


async def test_an_unmerged_pr_never_closes_the_issue(world):
    loop, store, gitea = world
    run, attempt, pr = await _landed_run(world, merged=False)
    fresh = await gitea.get_pr(REPO, pr.number)
    assert await loop._close_landed_issue(run, attempt, fresh, landed_by="outside the fleet") is False
    assert (await gitea.get_issue(REPO, 1)).state == "open"


@pytest.mark.parametrize("fixes", ["partial", "no", ""])
async def test_an_outside_merge_the_review_did_not_confirm_leaves_the_issue_open(world, fixes):
    """corner#1577: the merged PR shipped the step-1 tool; the defect persisted until an operator swap."""
    loop, store, gitea = world
    run, attempt, pr = await _landed_run(world, fixes=fixes)

    await loop.sweep_resolved_blocked()

    assert (await store.get_run(run.id)).state is State.DONE
    assert (await gitea.get_issue(REPO, 1)).state == "open"
    assert _comments(gitea, "fleet:landed=") == []


async def test_a_partial_run_is_not_closed_by_its_merged_pr(world):
    loop, store, gitea = world
    run, attempt, pr = await _landed_run(world)
    await store.update_attempt_state(attempt.id, State.PARKED, outcome=Outcome.PARTIAL, reason="partial")
    fresh = await gitea.get_pr(REPO, pr.number)
    assert await loop._close_landed_issue(run, attempt, fresh, landed_by="outside the fleet") is False
    assert (await gitea.get_issue(REPO, 1)).state == "open"


async def test_the_unworked_scan_closes_a_done_run_whose_merge_left_the_issue_open(world):
    """The backlog shape: an external merge recorded before closing existed."""
    loop, store, gitea = world
    await loop.label_diff()  # route the issue and open the scan's run
    run = await store.latest_run(REPO, 1)
    attempt = await store.latest_attempt(run.id)
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    gitea.seed_branch(REPO, "master", BASE_SHA)
    for seeded in gitea._prs[REPO]:
        seeded.state, seeded.merged, seeded.merge_commit_sha = "closed", True, MERGE_SHA
    await store.add_event(attempt.id, EventKind.VERDICT, _verdict())
    await store.add_event(attempt.id, EventKind.MERGE, {"pr": pr.number, "external": True})
    await store.update_attempt_state(attempt.id, State.PARKED, reason="CI timeout")
    await store.set_run_state(run.id, State.DONE)

    report = TickReport()
    await loop.label_diff(report)

    assert report.settled_unworked == 1 and report.unworked == 0
    assert (await gitea.get_issue(REPO, 1)).state == "closed"


# ---------------------------------------------------------- declined backlog


async def _declined(world, reason, *, outcome=Outcome.DECLINED, hours_ago=25):
    loop, store, gitea = world
    run = (await loop.label_diff())[0]
    attempt = await store.latest_attempt(run.id)
    await store.update_attempt_state(attempt.id, State.DECLINED, outcome=outcome, reason=reason)
    async with store.pool.acquire() as conn:
        await conn.execute(
            "UPDATE fleet.runs SET closed_at = $2 WHERE id = $1", run.id, datetime.now(UTC) - timedelta(hours=hours_ago)
        )
    return run


async def test_a_declined_issue_leaves_the_trigger_backlog_with_a_signed_reason(world):
    loop, store, gitea = world
    run = await _declined(world, "already fixed on master by merged PR #57 (merge abc123)")

    report = TickReport()
    assert await loop.label_diff(report) == []

    assert report.unworked == 0 and report.settled_unworked == 1
    issue = await gitea.get_issue(REPO, 1)
    assert issue.state == "open", "a decline is not a fix: the issue stays open"
    assert "bug" not in issue.labels and DECLINED_LABEL in issue.labels
    [body] = _comments(gitea, f"fleet:declined={run.id}")
    assert "already fixed on master by merged PR #57" in body and "Re-add `bug`" in body
    # A second tick neither re-comments nor counts it.
    report = TickReport()
    await loop.label_diff(report)
    assert report.unworked == 0 and len(_comments(gitea, "fleet:declined=")) == 1


async def test_re_adding_the_trigger_label_dispatches_a_fresh_run(world):
    loop, store, gitea = world
    run = await _declined(world, "duplicate of #9, whose PR is in flight")
    await loop.label_diff()
    await gitea.set_labels(REPO, 1, add=["bug"])

    created = await loop.label_diff()

    assert len(created) == 1 and created[0].id != run.id


@pytest.mark.parametrize(
    "reason,outcome",
    [
        ("ejected by operator: wrong approach", Outcome.DECLINED),
        ("forbidden_path: .gitea/workflows/ci.yml", Outcome.DECLINED),
        ("asked in prose — see issue comment", Outcome.DECLINED),
        ("already fixed on branch fix/issue-1-x (tests green)", Outcome.DECLINED),
        ("question Q1 unanswered after 5s (decline)", None),
    ],
)
async def test_declines_that_are_not_the_pods_verdict_stay_in_the_backlog(world, reason, outcome):
    loop, store, gitea = world
    await _declined(world, reason, outcome=outcome)

    report = TickReport()
    await loop.label_diff(report)

    assert report.unworked == 1 and report.settled_unworked == 0
    assert "bug" in (await gitea.get_issue(REPO, 1)).labels
    assert _comments(gitea, "fleet:declined=") == []


async def test_a_fresh_decline_retires_the_issue_at_decline_time(world):
    from fleet.sentinel import SentinelResult

    loop, store, gitea = world
    run = (await loop.label_diff())[0]
    attempt = await store.latest_attempt(run.id)
    await store.update_attempt_state(attempt.id, State.RUNNING)
    result = SentinelResult(attempt.id, Outcome.DECLINED, reason="not a code defect: a one-off CI runner outage")

    await loop.post_harness(run, attempt, result)

    issue = await gitea.get_issue(REPO, 1)
    assert "bug" not in issue.labels and DECLINED_LABEL in issue.labels
    bodies = [c.body for c in gitea.comments_for(REPO, 1)]
    assert any("one-off CI runner outage" in b and "fleet:declined=" in b for b in bodies)
    assert not any(b.startswith("<!-- fleet:run=") and "Declined:" in b for b in bodies)
