"""The merge itself has to be made by a whitelisted identity (#247).

corner's master carries `enable_merge_whitelist: true` with a short
`merge_whitelist_usernames`. Fleet's default token belongs to the PR's *author*,
which is not on that list, so a PR that passed every fleet gate — CI green, the
critic's APPROVED review posted by the reviewer identity — was still answered
405 "User not allowed to merge PR" and parked. The merger is a third account:
not the author (it wrote the branch) and not the reviewer (it approved it).
"""

from __future__ import annotations

import logging

from wp2_support import (
    REPO,
    critic_harness,
    fixing_harness,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
)

from fleet.gitea import FakeGitea, GiteaError
from fleet.model import EventKind

MERGER_TOKEN_ENV = "FLEET_TEST_MERGER_TOKEN"
REVIEWER_TOKEN_ENV = "FLEET_TEST_REVIEWER_TOKEN"


def _world(store, tmp_path):
    """A loop whose critic approves, wired to token variables of our own."""
    make_origin(tmp_path)
    cfg = make_config(
        tmp_path,
        gitea={
            "reviewer_token_env": REVIEWER_TOKEN_ENV,
            "reviewer_login": "reviewer-bot",
            "merger_token_env": MERGER_TOKEN_ENV,
            "merger_login": "merger-bot",
        },
    )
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


async def _drive_to_review(store, gitea, loop):
    """Tick until the PR exists with green CI, then hand back the attempt and PR."""
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    return attempt, pr


async def test_merge_is_made_as_the_merger_identity(store, tmp_path, monkeypatch) -> None:
    """With a merger token provisioned, the merge call is bound to *that* token."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    monkeypatch.setenv(MERGER_TOKEN_ENV, "merger-token")
    _, gitea, loop = _world(store, tmp_path)
    _, pr = await _drive_to_review(store, gitea, loop)

    await loop.tick()
    await loop.wait_idle()

    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "it lands"
    assert len(gitea.merges) == 1
    assert gitea.merges[0]["token"] == "merger-token", "the author's token is not on the merge whitelist"
    reviews = gitea.reviews[(REPO, pr.number)]
    assert reviews[0]["token"] == "reviewer-token", "and the merger is not the reviewer either"


async def test_no_merger_token_merges_as_the_author_and_warns_once(store, tmp_path, monkeypatch, caplog) -> None:
    """No merger token is a valid config (no whitelist): merge as the author, say so once."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    monkeypatch.delenv(MERGER_TOKEN_ENV, raising=False)
    import fleet.reconcile as reconcile_module

    monkeypatch.setattr(reconcile_module, "_MERGER_TOKEN_WARNED", False)
    _, gitea, loop = _world(store, tmp_path)
    await _drive_to_review(store, gitea, loop)

    with caplog.at_level(logging.WARNING, logger="fleet.reconcile"):
        await loop.tick()
        await loop.wait_idle()

    assert len(gitea.merges) == 1
    assert gitea.merges[0]["token"] is None, "the default client, not a clone bound to some token"
    warnings = [r for r in caplog.records if "no merger token" in r.getMessage()]
    assert len(warnings) == 1, "one warning per process, not one per merge"
    assert "refused by a merge whitelist" in warnings[0].getMessage()


async def test_a_refused_merge_records_who_tried(store, tmp_path, monkeypatch) -> None:
    """The 405 is only diagnosable with the identity on it, so the event carries it."""
    await seed_model(store)
    monkeypatch.setenv(REVIEWER_TOKEN_ENV, "reviewer-token")
    monkeypatch.setenv(MERGER_TOKEN_ENV, "merger-token")
    _, gitea, loop = _world(store, tmp_path)
    attempt, _ = await _drive_to_review(store, gitea, loop)
    gitea.fail("merge_pr", GiteaError(405, "User not allowed to merge PR"))

    await loop.tick()
    await loop.wait_idle()

    merges = await store.list_events(attempt_id=attempt.id, kind=EventKind.MERGE, limit=10)
    assert merges[0].payload["merged"] is False
    assert merges[0].payload["reason"] == "User not allowed to merge PR"
    assert merges[0].payload["as"] == "merger-bot", "which account was refused is the whole diagnosis"
