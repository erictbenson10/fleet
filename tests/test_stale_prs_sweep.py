"""The stale-base sweep (#408): approved-and-green fleet PRs that fall behind.

corner's master moves every ~30 min and `block_on_outdated_branch` refuses a
merge of a head that lags it. Once the merge stage has *left* a PR — parked
after a hold, escalated, the attempt terminal — nothing on the fleet side
re-updates it: corner PR #2392 sat approved and green for 17 hours until a
human updated the branch by hand. The sweep runs every tick (the review
feeder's cadence) and merges the base into the head with `style=merge`,
because on this Gitea a rebase invalidates the approval riding on the head.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from wp2_support import (
    REPO,
    make_attempt,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
)

from fleet.config import Config
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State


async def _seed(
    store: Any,
    tmp_path: Path,
    pg_url: str,
    *,
    state: State = State.REVIEW,
    issue: int = 1,
) -> tuple[Any, Any, FakeGitea, Config]:
    """A run+attempt at `state` plus a FakeGitea with the attempt's issue."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, pg_url=pg_url)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, issue, "a prod job keeps failing", labels=["bug"])
    await seed_model(store)
    run, attempt = await make_attempt(store, issue=issue, state=state)
    return run, attempt, gitea, cfg


async def _behind_approved_pr(
    gitea: FakeGitea, cfg: Config, *, issue: int = 1, pr_number: int = 7, branch: str | None = None
) -> None:
    """An open fleet-authored PR, approved by the fleet reviewer on its head,
    whose `merge_base` lags the base tip — the exact corner PR #2392 state."""
    gitea.seed_pr(
        REPO,
        pr_number,
        f"fix issue {issue}",
        user=cfg.gitea.bot_login,
        head_branch=branch or f"fix/issue-{issue}",
        base_branch="master",
    )
    pr = gitea._pr(REPO, pr_number)
    pr.merge_base = "stale-base"  # base has moved on since
    reviewer = gitea.with_token("reviewer-token")
    gitea.token_logins["reviewer-token"] = cfg.gitea.reviewer_login
    await reviewer.submit_review(REPO, pr_number, event="APPROVED", body="LGTM", commit_id=pr.head_sha)


@pytest.mark.asyncio
async def test_the_sweep_merges_base_into_an_approved_behind_fleet_pr(store, tmp_path, pg_url) -> None:
    """The whole point: an approved-and-green PR behind base gets updated,
    and the attempt waits for CI on the new head — it re-enters the merge stage."""
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url)
    await _behind_approved_pr(gitea, cfg, branch=attempt.branch)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    updated = await loop.sweep_stale_prs()

    assert updated == 1
    assert (await store.get_attempt(attempt.id)).state == State.CI_WAIT
    pr = await gitea.get_pr(REPO, 7)
    assert pr.merge_base == (await gitea.branch_sha(REPO, "master"))
    assert pr.head_sha != "sha-7"
    # the approval survived the merge-style update, bound to the new head
    reviews = await gitea.list_reviews(REPO, 7)
    assert reviews[-1]["state"] == "approved"
    assert reviews[-1]["commit_id"] == pr.head_sha
    events = await store.list_events(attempt_id=attempt.id, kind=EventKind.REBASE)
    assert events[0].payload["swept"] is True
    assert events[0].payload["pr"] == 7
    assert events[0].payload["style"] == "merge"
    comments = await gitea.list_comments(REPO, 1)
    assert any("Stale-base sweep" in c.body for c in comments)


@pytest.mark.asyncio
async def test_the_sweep_uses_the_merge_style_not_rebase(store, tmp_path, pg_url) -> None:
    """`style=merge` is the load-bearing detail: a rebase invalidates the approval."""
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url)
    await _behind_approved_pr(gitea, cfg, branch=attempt.branch)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    await loop.sweep_stale_prs()

    assert gitea.calls.get("update_pr_branch") == 1
    assert gitea.calls.get("update_branch", 0) == 0  # the rebase endpoint must not be touched


@pytest.mark.asyncio
async def test_a_pr_without_the_fleet_reviewer_approval_is_not_touched(store, tmp_path, pg_url) -> None:
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url)
    gitea.seed_pr(
        REPO, 7, "fix issue 1", user=cfg.gitea.bot_login, head_branch=attempt.branch, base_branch="master"
    )
    gitea._pr(REPO, 7).merge_base = "stale-base"
    human = gitea.with_token("human-token")
    gitea.token_logins["human-token"] = "operator"
    await human.submit_review(REPO, 7, event="APPROVED", body="looks fine", commit_id="sha-7")
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    updated = await loop.sweep_stale_prs()

    assert updated == 0
    assert gitea.calls.get("update_pr_branch", 0) == 0
    assert (await store.get_attempt(attempt.id)).state == State.REVIEW


@pytest.mark.asyncio
async def test_an_up_to_date_pr_is_not_touched(store, tmp_path, pg_url) -> None:
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url)
    await _behind_approved_pr(gitea, cfg, branch=attempt.branch)
    gitea._pr(REPO, 7).merge_base = await gitea.branch_sha(REPO, "master")  # not behind
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_stale_prs() == 0
    assert gitea.calls.get("update_pr_branch", 0) == 0


@pytest.mark.asyncio
async def test_a_pr_a_human_authored_is_not_touched(store, tmp_path, pg_url) -> None:
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url)
    gitea.seed_pr(REPO, 7, "human's PR", user="operator", head_branch="fix/human", base_branch="master")
    gitea._pr(REPO, 7).merge_base = "stale-base"
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_stale_prs() == 0
    assert gitea.calls.get("update_pr_branch", 0) == 0


@pytest.mark.asyncio
async def test_the_sweep_never_touches_a_mid_attempt_branch(store, tmp_path, pg_url) -> None:
    """A `running` pod owns its branch; the merge stage handles freshness at the end."""
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url, state=State.RUNNING)
    await _behind_approved_pr(gitea, cfg, branch=attempt.branch)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_stale_prs() == 0
    assert gitea.calls.get("update_pr_branch", 0) == 0


@pytest.mark.asyncio
async def test_at_most_n_updates_per_tick(store, tmp_path, pg_url) -> None:
    """Bounded: the budget is across repos, not per repo."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, pg_url=pg_url, stale_prs={"max_updates_per_tick": 3})
    gitea = FakeGitea()
    await seed_model(store)
    for issue in range(1, 6):
        gitea.seed_issue(REPO, issue, f"job {issue} keeps failing", labels=["bug"])
        _, attempt = await make_attempt(store, issue=issue, state=State.REVIEW)
        await _behind_approved_pr(gitea, cfg, issue=issue, pr_number=10 + issue, branch=attempt.branch)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    updated = await loop.sweep_stale_prs()

    assert updated == 3
    assert gitea.calls.get("update_pr_branch") == 3


@pytest.mark.asyncio
async def test_a_pr_updated_three_times_without_merging_is_parked_with_a_treadmill_comment(
    store, tmp_path, pg_url
) -> None:
    """The treadmill: a head that keeps falling behind a moving base is a
    human's decision, said exactly once."""
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url)
    await _behind_approved_pr(gitea, cfg, branch=attempt.branch)
    # three prior base updates of this PR, all without a merge
    for _ in range(3):
        await store.add_event(
            attempt.id,
            EventKind.REBASE,
            {"attempt": attempt.id, "run": run.id, "reason": "stale-base", "base": "master", "pr": 7, "updated": True},
        )
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_stale_prs() == 0
    assert gitea.calls.get("update_pr_branch", 0) == 0
    parked = await store.get_attempt(attempt.id)
    assert parked.state == State.PARKED
    assert "treadmill" in (parked.reason or "")
    comments = await gitea.list_comments(REPO, 1)
    assert any("Treadmill" in c.body and "3 times" in c.body for c in comments)

    # the sweep runs every tick and must say this exactly once
    await loop.sweep_stale_prs()
    assert len([c for c in await gitea.list_comments(REPO, 1) if "Treadmill" in c.body]) == 1


@pytest.mark.asyncio
async def test_a_parked_attempts_pr_stays_fresh_for_a_human_requeue(store, tmp_path, pg_url) -> None:
    """A terminal attempt cannot re-enter the merge stage, but the PR itself
    must not rot: the sweep keeps the approved head up to date, silently."""
    run, attempt, gitea, cfg = await _seed(store, tmp_path, pg_url, state=State.PARKED)
    await _behind_approved_pr(gitea, cfg, branch=attempt.branch)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    updated = await loop.sweep_stale_prs()

    assert updated == 1
    assert (await store.get_attempt(attempt.id)).state == State.PARKED  # terminal: no state change
    pr = await gitea.get_pr(REPO, 7)
    assert pr.merge_base == (await gitea.branch_sha(REPO, "master"))
    assert gitea.calls.get("update_pr_branch") == 1
