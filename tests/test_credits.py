"""Credits (spec 13b): the `fleet.credits` view, `Store.credits`, and the
reconcile spend/burn hooks.

Balance per (model_name, prompt_version, area) = mint + earned − spent −
burned: the mint is the daily token-budget share per namespace (kv
`credits_mint_rate`, 40/6 fallback that matches the config defaults), earned
is the `fleet.merit` score, spent and burned are the debit `budget` events the
hooks write with `{credits: delta, why}`. Every debit falls back to defaults at
a zero balance — credits shape resources, they are not a second admission
gate.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

from wp2_support import make_config, make_reconcile, seed_model

from fleet.cli import demo
from fleet.gitea import FakeGitea
from fleet.model import EventKind, FailureClass, Outcome, State, Tier, Verdict
from fleet.store import Store
from fleet.workflow import PodSpec

MINT_KEY = "credits_mint_rate"


async def _keyed_attempt(
    store: Store,
    issue: int,
    *,
    model_name: str = "Qwen3.8-27B-FP8",
    prompt_version: str | None = "p1",
    area: str | None = "client",
    policy: dict | None = None,
    state: State = State.QUEUED,
):
    """A run + attempt carrying the credit key (model, prompt_version, area)."""
    run = await store.create_run("cornerstone/corner", issue, "bugfix")
    attempt = await store.create_attempt(
        run.id,
        1,
        branch=f"fix/issue-{issue}-credits",
        harness="fake",
        model_name=model_name,
        prompt_version=prompt_version,
        area=area,
        policy=policy or {},
        state=state,
    )
    return run, attempt


def _credit_events(events) -> list[dict]:
    return [
        e.payload
        for e in events
        if e.kind == str(EventKind.BUDGET) and e.payload.get("credits") is not None
    ]


def _has(moves: list[dict], **want) -> bool:
    """True when some move carries all of `want` (dicts have no subset op)."""
    return any(all(m.get(k) == v for k, v in want.items()) for m in moves)


async def _drain_to_zero(store: Store, key: dict) -> None:
    """Debit the key below zero so the hooks take the fallback path.

    The drain rides as a daemon-level debit (no attempt id) so the attempt's
    own event list stays clean for the assertions below.
    """
    await store.add_event(
        None,
        EventKind.BUDGET,
        {"credits": -999, "why": "kv_reserve_above_default", **key},
    )


async def _loop(store: Store, tmp_path, **cfg_overrides):
    cfg = make_config(tmp_path, **cfg_overrides)
    await seed_model(store)
    await seed_model(store, "test-review", tier=Tier.REVIEW)
    await store.kv_set(MINT_KEY, {"ic": 1, "review": 1})
    return make_reconcile(store, cfg, FakeGitea(), tmp_path)


# --------------------------------------------------------------------- the view


async def test_view_balance_is_mint_plus_earned_minus_spent_minus_burned(store: Store):
    await store.kv_set(MINT_KEY, {"ic": 2, "review": 1})
    _run, attempt = await _keyed_attempt(store, 1)
    key = {"model": "Qwen3.8-27B-FP8", "prompt_version": "p1", "area": "client"}
    # earned +1: a clean merge (outcome done, merge event, no held verdict).
    await store.update_attempt_state(attempt.id, State.MERGED)
    await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)
    # spent: two debit events with spend whys.
    await store.add_event(attempt.id, EventKind.BUDGET, {"credits": -3, "why": "kv_reserve_above_default", **key})
    await store.add_event(attempt.id, EventKind.BUDGET, {"credits": -1, "why": "attempt_n", **key})
    # burned: the two burn whys.
    await store.add_event(attempt.id, EventKind.BUDGET, {"credits": -1, "why": "held_verdict", **key})
    await store.add_event(attempt.id, EventKind.BUDGET, {"credits": -1, "why": "revert", **key})

    rows = await store.credits(area="client")
    assert len(rows) == 1
    row = rows[0]
    assert row["model_name"] == "Qwen3.8-27B-FP8" and row["prompt_version"] == "p1"
    assert row["mint"] == 2  # one day alive, rate 2
    assert row["earned"] == 1
    assert row["spent"] == 4
    assert row["burned"] == 2
    assert row["balance"] == row["mint"] + row["earned"] - row["spent"] - row["burned"] == -3


async def test_view_mint_falls_back_to_config_default_rates(store: Store):
    """No `credits_mint_rate` kv: 40/day for ic models, 6/day for review."""
    await seed_model(store, "ic-model")
    await seed_model(store, "review-model", tier=Tier.REVIEW)
    for model_name, mint in (("ic-model", 40), ("review-model", 6)):
        _run, _ = await _keyed_attempt(store, 10 + mint, model_name=model_name, area=f"area-{model_name}")
        row = (await store.credits(area=f"area-{model_name}"))[0]
        assert row["mint"] == mint


async def test_credit_balance_accessor(store: Store):
    _run, attempt = await _keyed_attempt(store, 2)
    assert await store.credit_balance(model_name="Qwen3.8-27B-FP8", prompt_version="p1", area="client") == 40
    # A key with no row at all is zero, and so is a key with no model.
    assert await store.credit_balance(model_name="ghost", prompt_version="p1", area="client") == 0
    assert await store.credit_balance(model_name=None, prompt_version="p1", area="client") == 0
    await _drain_to_zero(store, {"model": "Qwen3.8-27B-FP8", "prompt_version": "p1", "area": "client"})
    assert await store.credit_balance(model_name="Qwen3.8-27B-FP8", prompt_version="p1", area="client") < 0


# ----------------------------------------------------------------- spend hooks


async def test_zero_balance_falls_back_to_default_reserve(store: Store, tmp_path):
    """A zero balance books the default ctx_reserve and writes no debit."""
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 3)
    key = {"model": "Qwen3.8-27B-FP8", "prompt_version": "p1", "area": "client"}
    await _drain_to_zero(store, key)
    keys = {"prompt_version": "p1", "effort": None, "area": "client"}

    booked = await loop._seated_reserve("fix", "Qwen3.8-27B-FP8", keys)
    assert booked == loop.cfg.model_plane.reserve_for("fix")  # the default ctx_reserve
    assert _credit_events(await store.list_events(attempt.id)) == []


async def test_headroom_seats_cost_credits(store: Store, tmp_path):
    """A positive balance buys headroom seats, one credit each, above default."""
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 4)
    await store.update_attempt_state(attempt.id, State.MERGED)
    await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)  # +1
    # balance = 1 (mint) + 1 (earned) = 2 seats.
    base = loop.cfg.model_plane.reserve_for("fix")
    booked = await loop._seated_reserve(
        "fix", "Qwen3.8-27B-FP8", {"prompt_version": "p1", "area": "client"}, attempt.id
    )
    assert booked == base * 3
    moves = _credit_events(await store.list_events(attempt.id))
    assert moves == [{"credits": -2, "why": "kv_reserve_above_default", "model": "Qwen3.8-27B-FP8",
                      "prompt_version": "p1", "area": "client", "seats": 2}]


async def test_seats_beyond_the_config_cap_cost_credits(store: Store, tmp_path):
    """Above the config headroom the seats keep costing, under a 2x cap."""
    loop = await _loop(store, tmp_path)
    await store.kv_set(MINT_KEY, {"ic": 8, "review": 1})  # balance 8 = 2x headroom (4)
    _run, attempt = await _keyed_attempt(store, 5)
    base = loop.cfg.model_plane.reserve_for("fix")
    headroom = loop.cfg.model_plane.subagent_headroom
    booked = await loop._seated_reserve(
        "fix", "Qwen3.8-27B-FP8", {"prompt_version": "p1", "area": "client"}, attempt.id
    )
    assert booked == base * (1 + 2 * headroom)
    by_why = {m["why"]: m for m in _credit_events(await store.list_events(attempt.id))}
    assert by_why["kv_reserve_above_default"]["credits"] == -headroom
    assert by_why["subagent_headroom_above_config"]["credits"] == -headroom


async def test_reattempt_debits_a_credit(store: Store, tmp_path):
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 6)
    await loop._consume_attempt(_run, attempt, "task failed", FailureClass.TASK)
    moves = _credit_events(await store.list_events(attempt.id))
    assert _has(moves, credits=-1, why="attempt_n", attempt_n=2)
    # The re-attempt was still queued — credits never block a run.
    assert len(await store.list_attempts(run_id=_run.id)) == 2


async def test_wall_past_ceiling_costs_credits(store: Store, tmp_path):
    """A policy wall above per_run.wall_s is granted while the balance pays."""
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 7, policy={"wall_s": 120})
    await store.update_attempt_state(attempt.id, State.MERGED)
    await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)  # balance 2
    ceiling = loop.cfg.budgets.per_run.wall_s
    assert ceiling < 120
    updated = await loop._credit_wall_ceiling(_run, attempt)
    assert updated.policy.wall_s == 120
    moves = _credit_events(await store.list_events(attempt.id))
    assert _has(moves, credits=-1, why="wall_s_above_ceiling", wall_s=120)


async def test_wall_clamps_to_default_at_zero_balance(store: Store, tmp_path):
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 8, policy={"wall_s": 120})
    await _drain_to_zero(store, {"model": "Qwen3.8-27B-FP8", "prompt_version": "p1", "area": "client"})
    updated = await loop._credit_wall_ceiling(_run, attempt)
    assert updated.policy.wall_s is None  # back to the per-run default ceiling
    assert _credit_events(await store.list_events(attempt.id)) == []
    assert (await store.get_attempt(attempt.id)).policy.wall_s is None


# ----------------------------------------------------------------- burn hooks


async def test_held_verdict_burns_a_credit(store: Store, tmp_path):
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 9)
    await loop._record_verdict(_run, attempt, Verdict.HELD, "risky change", independent=True, stage=None)
    by_why = {m["why"]: m for m in _credit_events(await store.list_events(attempt.id))}
    assert by_why["held_verdict"]["credits"] == -1
    # The hold also consumes the attempt: the re-attempt debit rides along.
    assert by_why["attempt_n"]["credits"] == -1
    # The view carries the burn.
    row = (await store.credits(area="client"))[0]
    assert row["burned"] == 1 and row["earned"] == -2


async def test_revert_signal_debits_a_credit(store: Store, tmp_path):
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 10)
    await loop.burn_for_revert(attempt, reason="PR was reverted")
    moves = _credit_events(await store.list_events(attempt.id))
    assert _has(moves, credits=-1, why="revert", reason="PR was reverted")
    row = (await store.credits(area="client"))[0]
    assert row["burned"] == 1 and row["balance"] == row["mint"] - 1


async def test_required_paid_review_withholds_at_zero_balance(store: Store, tmp_path):
    """Credit exhaustion cannot downgrade a review required by risk policy."""
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 11, model_name="test-review")
    await _drain_to_zero(store, {"model": "test-review", "prompt_version": "p1", "area": "client"})
    model, harness, _ = await loop.select_critic_model(
        PodSpec(model="test-review", harness="claude-code"),
        paid_reason="risk requires paid review: security",
        paid_allowed=(await store.credit_balance(model_name="test-review", prompt_version="p1", area="client")) > 0,
    )
    assert model is None and harness == "claude-code"


async def test_review_tier_debits_a_credit(store: Store, tmp_path):
    loop = await _loop(store, tmp_path)
    _run, attempt = await _keyed_attempt(store, 12, state=State.REVIEW)
    model = await seed_model(store, "test-review", tier=Tier.REVIEW)
    loop._require_ci_green = AsyncMock(return_value=(True, ""))
    loop._prepare_review_evidence = AsyncMock(return_value=(True, ""))
    loop.critic_factory = lambda *args: _FakeCritic()
    loop.sentinel_factory = lambda: (_ for _ in ()).throw(AssertionError("stop before the pod starts"))
    outcome = await loop._run_critic_pod(
        _run, attempt, None, PodSpec(), model, "claude-code", None, paid_reason="security"
    )
    assert outcome.verdict is None
    assert outcome.interrupted
    moves = _credit_events(await store.list_events(attempt.id))
    assert _has(moves, credits=-1, why="review_tier")


# ------------------------------------------------------------------- surfaces


async def test_stats_for_watch_carries_credits(store: Store, tmp_path):
    await _keyed_attempt(store, 13)
    stats = await store.stats_for_watch()
    assert "credits" in stats
    rows = stats["credits"]
    assert rows and (
        {"model_name", "prompt_version", "area", "mint", "earned", "spent", "burned", "balance"} <= set(rows[0])
    )


async def test_credit_events_do_not_pollute_token_stats(store: Store):
    _run, attempt = await _keyed_attempt(store, 14)
    key = {"model": "Qwen3.8-27B-FP8", "prompt_version": "p1", "area": "client"}
    await store.add_event(attempt.id, EventKind.BUDGET, {"credits": -3, "why": "kv_reserve_above_default", **key})
    assert await store.budget_today("ic") == 0
    stats = await store.stats_for_watch(minutes=10)
    assert sum(stats["tokens_per_min"]) == 0
    assert "ic" not in stats["budget_today"] or stats["budget_today"].get("ic", 0) == 0


async def test_watch_model_pane_shows_credits_per_area(store: Store, tmp_path):
    from fleet.cli.tui import model_pane

    await demo.seed(store)
    stats = await store.stats_for_watch()
    pane = model_pane(stats, 100, 12)
    text = "\n".join(pane)
    assert "credits" in text
    for area in ("client", "reports", "exports"):
        assert area in text


# ---------------------------------------------------------------- demo round trip


async def _mint_days(store: Store, model_name: str, prompt_version: str | None, area: str | None) -> int:
    """The day count the view mints for a key: today − its first `attempt.start`
    day + 1, the same `first_day` computation the view uses."""
    async with store.pool.acquire() as conn:
        return await conn.fetchval(
            """
            SELECT GREATEST(1, (date_trunc('day', now())::date
                   - min(date_trunc('day', e.ts))::date) + 1)
            FROM fleet.attempts a
            JOIN fleet.events e ON e.attempt_id = a.id AND e.kind = 'attempt.start'
            WHERE a.model_name = $1
              AND a.prompt_version IS NOT DISTINCT FROM $2
              AND a.area IS NOT DISTINCT FROM $3
            """,
            model_name,
            prompt_version,
            area,
        )


async def test_demo_seed_mint_spend_burn_round_trip(store: Store):
    """The seeded scene: mint + earned − spent − burned, row by row."""
    # The scene backdates its structural `attempt.start` events to now-125min,
    # so the mint's day count is 1 normally — but 2 when the run lands in the
    # 00:00-02:05 UTC window. Pin the rate (the kv, per the plan) and compute
    # the mint from the scene's actual first start day instead of assuming it.
    await store.kv_set(MINT_KEY, {"ic": 40, "review": 6})
    result = await demo.seed(store)
    assert result["seeded"] is True
    by_key = {(r["model_name"], r["area"]): r for r in await store.credits()}
    expected = {
        # earned from the merit ledger, spent/burned from the scene's debit events.
        ("Qwen3.8-27B-FP8", "client"): {"earned": 1, "spent": 4, "burned": 0},
        ("Qwen3.8-27B-FP8", "exports"): {"earned": 1, "spent": 3, "burned": 0},
        ("Qwen3.8-27B-FP8", "listings"): {"earned": 0, "spent": 3, "burned": 0},
        ("Qwen3.8-27B-FP8", "reports"): {"earned": -1, "spent": 2, "burned": 1},
        ("claude-opus-5", "reports"): {"earned": 0, "spent": 0, "burned": 0},
    }
    assert set(by_key) == set(expected)
    for key, parts in expected.items():
        row = by_key[key]
        # The pinned kv per the scene's model tiers (ic 40, review 6).
        rate = 6 if row["model_name"] == "claude-opus-5" else 40
        days = await _mint_days(store, row["model_name"], row["prompt_version"], row["area"])
        assert {k: row[k] for k in ("mint", "earned", "spent", "burned")} == {
            "mint": rate * days,
            **parts,
        }, key
        assert row["balance"] == row["mint"] + row["earned"] - row["spent"] - row["burned"]


class _FakeCritic:
    """A critic harness with no preflight and no pod: the debit test stops here."""


async def test_concurrent_headroom_spending_cannot_reuse_credits(store, tmp_path):
    import asyncio

    loop = await _loop(store, tmp_path)
    _, first = await _keyed_attempt(store, 30)
    _, second = await _keyed_attempt(store, 31)
    key = {"model": first.model_name, "prompt_version": first.prompt_version, "area": first.area}
    balance = await store.credit_balance(
        model_name=first.model_name, prompt_version=first.prompt_version, area=first.area
    )
    await store.add_event(first.id, EventKind.BUDGET, {"credits": 1 - balance, "why": "review_tier", **key})
    results = await asyncio.gather(*[
        loop._seated_reserve("fix", first.model_name, key, attempt.id) for attempt in (first, second)
    ])
    base = loop.cfg.model_plane.reserve_for("fix")
    assert sorted(results) == [base, 2 * base]
