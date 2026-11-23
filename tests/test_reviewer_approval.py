"""The critic's approval has to reach Gitea, and a stale head has to rebase (#247).

A verdict row in fleet's ledger is invisible to branch protection. corner's
master requires one approval from a whitelisted approver and requires the head
to be up to date with base, so a fleet that never submits a review and never
rebases can pass every one of its own gates and still never land anything:
`POST /pulls/{n}/merge` answers 405 "Does not have enough approvals", and after
any other PR lands, 405 "The head branch is behind the base branch".
"""

from __future__ import annotations

import logging

from wp2_support import (
    REPO,
    critic_harness,
    fixing_harness,
    git,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
)

from fleet.gitea import FakeGitea, GiteaError
from fleet.model import EventKind, State
from fleet.reconcile import ADVISORY_LABEL, HUMAN_REBASE_MARKER, NEEDS_HUMAN_LABEL

REVIEWER_TOKEN_ENV = "FLEET_TEST_REVIEWER_TOKEN"


def _world(store, tmp_path):
    """A loop whose critic approves, wired to a reviewer-token variable of our own."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, gitea={"reviewer_token_env": REVIEWER_TOKEN_ENV, "reviewer_login": "reviewer-bot"})
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved", "Fixes it; the test asserts it."),
    )
    return cfg, gitea, loop


def _real_rebase(tmp_path):
    """Make `update_branch` move the branch on the real origin, as Gitea's rebase does.

    The critic reads a workspace cloned from that origin and reports the sha it
    actually saw, so a *synthetic* rebase sha would leave the PR head and every
    future verdict permanently disagreeing — the merge would never bind again.
    """

    def rebase(repo: str, branch: str) -> str:
        origin = tmp_path / "origins" / f"{repo}.git"
        work = tmp_path / "rebase-work"
        git("clone", str(origin), str(work), cwd=tmp_path)
        git("config", "user.email", "rebase@fleet.test", cwd=work)
        git("config", "user.name", "rebase", cwd=work)
        git("checkout", branch, cwd=work)
        git("commit", "--allow-empty", "-m", "rebase onto master", cwd=work)
        git("push", "origin", branch, cwd=work)
        return git("rev-parse", "HEAD", cwd=work).strip()

    return rebase


async def _drive_to_review(store, gitea, loop):
    """Tick until the PR exists with green CI, then tick again to review + merge."""
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    return attempt, pr


async def test_independent_approval_is_submitted_to_gitea_as_the_reviewer(store, tmp_path, monkeypatch) -> None:
    """An approved, independent verdict posts an APPROVED review bound to the reviewed head."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    cfg, gitea, loop = _world(store, tmp_path)
    attempt, pr = await _drive_to_review(store, gitea, loop)

    await loop.tick()
    await loop.wait_idle()

    reviews = gitea.reviews.get((REPO, pr.number), [])
    assert len(reviews) == 1, "exactly one approval per approved head"
    assert reviews[0]["event"] == "APPROVED"
    assert reviews[0]["commit_id"] == pr.head_sha, "dismiss_stale_approvals: the sha the critic read, or nothing"
    assert reviews[0]["token"] == "reviewer-token", "the author's own token cannot approve the author's PR"
    assert "approved" in reviews[0]["body"]

    events = await store.list_events(attempt_id=attempt.id, kind=EventKind.REVIEW, limit=5)
    assert len(events) == 1
    assert events[0].payload == {
        "pr": pr.number,
        "head_sha": pr.head_sha,
        "event": "APPROVED",
        "as": "reviewer-bot",
    }
    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "and the merge still happens"


async def test_no_reviewer_token_submits_nothing_and_warns_once(store, tmp_path, monkeypatch, caplog) -> None:
    """Without a reviewer identity the fleet must not pretend, and must not spam."""
    await seed_model(store)
    monkeypatch.delenv(REVIEWER_TOKEN_ENV, raising=False)
    import fleet.reconcile as reconcile_module

    monkeypatch.setattr(reconcile_module, "_REVIEWER_TOKEN_WARNED", False)
    cfg, gitea, loop = _world(store, tmp_path)
    _, pr = await _drive_to_review(store, gitea, loop)

    with caplog.at_level(logging.WARNING, logger="fleet.reconcile"):
        await loop.tick()
        await loop.wait_idle()

    assert gitea.reviews == {}, "no token, no review"
    assert gitea.calls.get("submit_review", 0) == 0
    warnings = [r for r in caplog.records if "no reviewer token" in r.getMessage()]
    assert len(warnings) == 1, "one warning per process, not one per verdict"
    assert "approvals cannot satisfy branch protection" in warnings[0].getMessage()


async def test_head_behind_base_rebases_and_returns_to_the_ci_wait(store, tmp_path, monkeypatch) -> None:
    """A stale head is a mechanical rebase, not a park — but the new head is re-reviewed."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    cfg, gitea, loop = _world(store, tmp_path)
    gitea.rebase_branch = _real_rebase(tmp_path)
    attempt, pr = await _drive_to_review(store, gitea, loop)
    gitea.behind.add((REPO, pr.number))

    await loop.tick()
    await loop.wait_idle()

    assert gitea.calls.get("update_branch", 0) == 1, "rebased once"
    after = await store.get_attempt(attempt.id)
    assert after.state is State.CI_WAIT, "back to the CI wait on the new head, not parked"
    assert "rebased" in (after.reason or "")
    assert not [p for p in gitea.prs.get(REPO, []) if p.merged]
    merges = await store.list_events(attempt_id=attempt.id, kind=EventKind.MERGE, limit=10)
    assert merges[0].payload["rebased"] is True
    assert "behind the base branch" in merges[0].payload["reason"]

    # The rebase moved the head, so the standing approval no longer binds: the
    # next pass re-reviews the rebased head and only then merges.
    rebased = await gitea.get_pr(REPO, pr.number)
    assert rebased.head_sha != pr.head_sha
    gitea.set_ci(REPO, rebased.head_sha, "success", {"fleet-ci": "success"})
    await loop.tick()
    await loop.wait_idle()
    await loop.tick()
    await loop.wait_idle()

    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "the rebased head lands"
    assert [r["commit_id"] for r in gitea.reviews[(REPO, pr.number)]][-1] == rebased.head_sha
    assert gitea.calls.get("update_branch", 0) == 1, "and it is not rebased again"


async def test_rebase_conflict_parks_needs_human_with_the_runbook(store, tmp_path, monkeypatch) -> None:
    """A rebase that CONFLICTS is a wall no pod can cross (#265): park the issue
    for a human, name the runbook, keep the exact conflict in the reason, and
    stop spending attempts on it."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    cfg, gitea, loop = _world(store, tmp_path)
    attempt, pr = await _drive_to_review(store, gitea, loop)
    gitea.behind.add((REPO, pr.number))
    conflict = "rebase: CONFLICT (content): Merge conflict in tests/test_reconcile.py; could not apply 131eb5c"
    gitea.fail("update_branch", GiteaError(500, conflict))

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED, "the conflict is standing; a park, not a retry"
    assert HUMAN_REBASE_MARKER in (after.reason or ""), "the marker is what keeps the requeue scan out"
    assert "Merge conflict in tests/test_reconcile.py" in (after.reason or ""), "the exact conflict, not a bare failure"

    # The issue says what to do, in one comment a human can follow.
    runbook = [c.body for c in gitea.comments_for(REPO, 1) if NEEDS_HUMAN_LABEL in c.body]
    assert runbook, "the conflict is named in an issue comment"
    assert "CONFLICT" in runbook[0] and "force-push" in runbook[0], "the runbook, not just the failure"

    # The established skip label is what stops the scan re-opening a run.
    labels = gitea.labels_for(REPO, 1)
    assert NEEDS_HUMAN_LABEL in labels
    assert ADVISORY_LABEL not in labels, "a human rebase is not a review advisory"

    # The ledger records the conflict, not a bare 'rebase failed'.
    merges = await store.list_events(attempt_id=attempt.id, kind=EventKind.MERGE, limit=10)
    assert merges[0].payload["merged"] is False
    assert merges[0].payload["rebase_conflict"] is True
    assert "CONFLICT (content)" in merges[0].payload["rebase_error"]

    # And it is parked: no blind rebase on the next tick.
    rebases = gitea.calls.get("update_branch", 0)
    await loop.tick()
    await loop.wait_idle()
    assert gitea.calls.get("update_branch", 0) == rebases, "parked means parked; no blind retry"


async def test_rebase_blip_keeps_the_advisory_park(store, tmp_path, monkeypatch) -> None:
    """A rebase that fails with a 5xx is a blip, not a wall: the existing
    `review:advisory` park stands, with no human signal, and the cooldown
    requeue may still follow it."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    cfg, gitea, loop = _world(store, tmp_path)
    attempt, pr = await _drive_to_review(store, gitea, loop)
    gitea.behind.add((REPO, pr.number))
    gitea.fail("update_branch", GiteaError(502, "update_branch: bad gateway"))

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED
    assert HUMAN_REBASE_MARKER not in (after.reason or ""), "a blip is not a standing wall"
    labels = gitea.labels_for(REPO, 1)
    assert ADVISORY_LABEL in labels, "the existing park stands"
    assert NEEDS_HUMAN_LABEL not in labels, "no human signal for a blip"
    assert gitea.calls.get("update_branch", 0) == 1


async def test_missing_approvals_records_the_reason_and_does_not_loop(store, tmp_path, monkeypatch) -> None:
    """405 "not enough approvals" is a standing condition: record it, park, stop."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    cfg, gitea, loop = _world(store, tmp_path)
    attempt, pr = await _drive_to_review(store, gitea, loop)
    gitea.fail("merge_pr", GiteaError(405, "Does not have enough approvals"))

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED
    merges = await store.list_events(attempt_id=attempt.id, kind=EventKind.MERGE, limit=10)
    assert merges[0].payload["merged"] is False
    assert merges[0].payload["reason"] == "Does not have enough approvals", "visible in the ledger, not just a log"
    assert gitea.calls.get("update_branch", 0) == 0, "a missing approval is not a stale branch"

    merge_attempts = gitea.calls.get("merge_pr", 0)
    await loop.tick()
    await loop.wait_idle()
    assert gitea.calls.get("merge_pr", 0) == merge_attempts, "parked means parked; no blind retry"
    assert len(await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=10)) == 1
