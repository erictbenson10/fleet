"""`REJECT` and its escalation (docs/AUTOMATIONS.md §4).

`DECLINED` says the issue is wrong. `REJECT` says the issue is right and the
*pod* is wrong for it — a design decision, a large refactor, a domain it cannot
verify. That is a different thing and it is worth money: the loop buys one tier
up (the review model on the review harness) rather than burning two more
attempts of the same configuration on it.

What these tests pin down is the whole of the rule:

* a rejection is **not a failure** — `failure_class` stays NULL, so nothing is
  fingerprinted and nothing parks on a repeat;
* the escalation happens **once** per run and is capped **per day**, because
  the tier it buys is Opus through claude-code and that is real money;
* an escalated attempt that rejects again **parks** with `needs-human`, because
  the next tier up is a person.
"""

from __future__ import annotations

import pytest
from wp2_support import REPO, critic_harness, make_config, make_origin, make_reconcile, seed_model

from fleet.gitea import FakeGitea
from fleet.harness.dsh import parse_markers
from fleet.harness.fake import FakeHarness
from fleet.model import EventKind, Outcome, State
from fleet.reconcile import ESCALATION_BY, NEEDS_HUMAN_LABEL, PARKED_EVENT, REJECT_MARKER

REJECT_REASON = "this needs a schema redesign and a migration; I cannot verify either"


def rejecting_harness(reason: str = REJECT_REASON):
    """A pod that thinks a bit, spends a few tokens, and rejects."""
    return FakeHarness([("tokens", 4000, 900), ("exit", "rejected", reason)])


@pytest.fixture
async def world(store, tmp_path):
    """A loop whose review tier is reachable, so an escalation can actually run."""
    make_origin(tmp_path)
    cfg = make_config(
        tmp_path,
        harness={"ic": "fake", "review": "fake"},
        models={"ic": "test-ic", "review": "test-review"},
        escalation={"rejected": {"max_per_day": 5}},
    )
    await seed_model(store)
    await seed_model(store, "test-review", endpoint="http://review.test:8000/v1")
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: rejecting_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop, "tmp_path": tmp_path}


# ------------------------------------------------------------------- the marker


@pytest.mark.parametrize(
    "text,summary",
    [
        ("**REJECT:** out of my league", "out of my league"),
        ("REJECT: out of my league", "out of my league"),
        ("**REJECTED:** out of my league", "out of my league"),
        ("  reject:   out of my league  ", "out of my league"),
        # The shape that actually arrives: dsh streams its thinking into the
        # same buffer as the final message, so the marker is never at index 0.
        ("<think>maybe I can\nno, I cannot</think>\n**REJECT:** out of my league", "out of my league"),
        ("dsh: reasoning: I'll read CONTEXT.md\nREJECT: out of my league", "out of my league"),
    ],
)
def test_parse_markers_reads_a_reject(text: str, summary: str) -> None:
    assert parse_markers(text) == (Outcome.REJECTED, summary)


def test_declined_still_outranks_reject() -> None:
    """A turn that says both refuses the issue, which is the stronger claim."""
    assert parse_markers("**DECLINED:** not a bug\n**REJECT:** and too big") == (Outcome.DECLINED, "not a bug")


def test_a_plain_turn_is_still_done() -> None:
    assert parse_markers("I rejected the first approach and shipped the second") == (Outcome.DONE, "")


# ------------------------------------------------------------ not a failure


async def test_a_rejection_is_recorded_without_a_failure_class(world) -> None:
    store, loop = world["store"], world["loop"]
    await loop.tick()
    await loop.wait_idle()

    first = (await store.list_attempts())[0]
    assert first.outcome is Outcome.REJECTED
    assert first.failure_class is None
    assert first.state is State.ESCALATED
    assert REJECT_REASON in (first.reason or "")
    # No `failure` event means no fingerprint, so a second identical rejection
    # in the same run can never trip the park-on-repeat guard.
    assert await store.list_events(first.id, kind=EventKind.FAILURE) == []


async def test_the_rejection_and_its_reason_land_on_the_issue(world) -> None:
    gitea, loop = world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()

    bodies = [c.body for c in gitea.comments_for(REPO, 1)]
    assert any(REJECT_MARKER in b and f"> {REJECT_REASON}" in b for b in bodies)


# --------------------------------------------------------------- the escalation


async def test_a_rejection_escalates_once_to_the_review_tier(world) -> None:
    store, loop = world["store"], world["loop"]
    await loop.tick()
    await loop.wait_idle()

    attempts = sorted(await store.list_attempts(), key=lambda a: a.n)
    assert [a.n for a in attempts] == [1, 2]
    escalated = attempts[1]
    assert escalated.state is State.QUEUED
    assert escalated.harness == "fake"  # cfg.harness.review, wired to the fake in tests
    assert escalated.branch == attempts[0].branch

    run = await store.get_run(escalated.run_id)
    assert run.overrides["by"] == ESCALATION_BY
    assert run.overrides["model"] == "test-review"
    assert run.overrides["harness"] == "fake"
    assert run.closed_at is None

    starts = await store.list_events(escalated.id, kind=EventKind.ATTEMPT_START)
    assert any(e.payload.get("reason") == "escalated after reject" for e in starts)
    assert any(e.payload.get("model") == "test-review" for e in starts)


async def test_the_escalated_attempt_runs_on_the_review_model(world) -> None:
    """The override is not decoration: attempt 2 leases `models.review`."""
    store, loop = world["store"], world["loop"]
    await loop.tick()
    await loop.wait_idle()

    loop.harness_factory = lambda a: FakeHarness([("exit", "done", "fixed it")])
    await loop.tick()
    await loop.wait_idle()

    second = next(a for a in await store.list_attempts() if a.n == 2)
    assert second.model_name == "test-review"


async def test_an_escalated_attempt_that_rejects_again_parks(world) -> None:
    """One rung only: above the review tier there is a human, not another model."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    await loop.tick()  # attempt 2, the escalated one, rejects too
    await loop.wait_idle()

    attempts = sorted(await store.list_attempts(), key=lambda a: a.n)
    assert [a.n for a in attempts] == [1, 2]
    second = attempts[1]
    assert second.state is State.PARKED
    assert second.failure_class is None
    assert "rejected again after escalation" in (second.reason or "")
    assert NEEDS_HUMAN_LABEL in gitea.labels_for(REPO, 1)
    parked = await store.list_events(second.id, kind=PARKED_EVENT)
    assert parked and parked[0].payload["label"] == NEEDS_HUMAN_LABEL


# ------------------------------------------------------------------- the cap


async def test_the_daily_cap_bounds_what_the_paid_tier_can_cost(store, tmp_path) -> None:
    """`max_per_day: 1` means exactly one escalated attempt exists that day.

    The second rejection parks instead — the cap is a spend control, so it has
    to hold across runs and across issues, not merely within one run.
    """
    make_origin(tmp_path)
    cfg = make_config(
        tmp_path,
        harness={"ic": "fake", "review": "fake"},
        models={"ic": "test-ic", "review": "test-review"},
        escalation={"rejected": {"max_per_day": 1}},
    )
    await seed_model(store)
    await seed_model(store, "test-review", endpoint="http://review.test:8000/v1")
    gitea = FakeGitea()
    for number in (1, 2, 3):
        gitea.seed_issue(REPO, number, f"Broken thing {number}", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: rejecting_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )

    await loop.tick()
    await loop.wait_idle()

    escalated = [a for a in await store.list_attempts() if a.n == 2]
    assert len(escalated) == 1, "the cap let a second paid attempt through"
    assert await loop._escalations_today() == 1

    rejected_first = [a for a in await store.list_attempts() if a.n == 1]
    parked = [a for a in rejected_first if a.state is State.PARKED]
    assert len(parked) == 2
    assert all("escalation budget is spent" in (a.reason or "") for a in parked)
    assert all(a.outcome is Outcome.REJECTED and a.failure_class is None for a in parked)
    # The park is the one that asks for a human, and it says so on the issue.
    parked_issues = {(await store.get_run(a.run_id)).issue for a in parked}
    assert all(NEEDS_HUMAN_LABEL in gitea.labels_for(REPO, issue) for issue in parked_issues)


async def test_the_cap_counter_is_keyed_on_the_operators_own_day(world, monkeypatch) -> None:
    """Yesterday's spend must not bound today's — the key rolls with the date."""
    loop = world["loop"]
    key = loop._escalation_day_key()
    assert key.startswith("escalation:rejected:")
    assert await loop._escalations_today() == 0
    assert await loop.store.reserve_counter(key, 5) == 1
    assert await loop._escalations_today() == 1
    await loop.store.kv_set(key, 0)
    assert await loop._escalations_today() == 0


# -------------------------------------------------------------------- counting


async def test_status_counts_rejections_apart_from_parks(world) -> None:
    """An escalated rejection is not waiting on anybody, so it is not a park."""
    store, loop = world["store"], world["loop"]
    await loop.tick()
    await loop.wait_idle()

    stats = await store.stats_for_watch()
    assert [r["escalated"] for r in stats["rejected"]] == [True]
    assert stats["parked"] == []

    from fleet.cli import tui
    from fleet.cli.render import strip

    header = strip(tui.header_line(stats, {"daemon": "up", "tick_age_s": 1}, 214))
    assert "0 parked" in header and "1 rejected" in header
    pane = "\n".join(strip(line) for line in tui.fleet_pane(stats, 132, 10))
    assert "1 rejected" in pane
    assert tui.waiting_total(stats) == 0


async def test_a_rejection_that_parks_is_still_waiting_on_a_human(store, tmp_path) -> None:
    store, tmp_path  # noqa: B018 - fixtures, used through `world`-shaped setup below
    make_origin(tmp_path)
    cfg = make_config(
        tmp_path,
        harness={"ic": "fake", "review": "fake"},
        models={"ic": "test-ic", "review": "test-review"},
        escalation={"rejected": {"max_per_day": 0}},
    )
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: rejecting_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    await loop.tick()
    await loop.wait_idle()

    stats = await store.stats_for_watch()
    assert len(stats["parked"]) == 1
    assert [r["escalated"] for r in stats["rejected"]] == [False]

    from fleet.cli import tui

    assert tui.waiting_total(stats) == 1
