"""Merit ledger (spec 13b): the `fleet.merit` view, `Store.merit`, and `fleet merit`.

Each test writes a small run by hand — states, outcome, events — and checks the
view's score. Weights under test (documented in docs/FLEET_ALGORITHM.md §13):
`+1` merged clean, `+1` evidence pass, `+1` first-push CI green, `-2` a held
verdict, `0` a declined outcome, `0` (but counted) a rejection. No model lease
means no row.
"""

from __future__ import annotations

import pytest

from fleet.cli import cli, demo
from fleet.model import EventKind, Outcome, State
from fleet.store import Store


async def _attempt(
    store: Store,
    issue: int = 1,
    *,
    model_name: str | None = "Qwen3.8-27B-FP8",
    prompt_version: str | None = "p1",
    effort: str | None = "low",
    area: str | None = "client",
):
    """A run + attempt with the merit keys stamped, ready for events."""
    run = await store.create_run("cornerstone/corner", issue, "bugfix")
    return await store.create_attempt(
        run.id,
        branch=f"fix/issue-{issue}-merit",
        model_name=model_name,
        prompt_version=prompt_version,
        effort=effort,
        area=area,
    )


async def _row(store: Store, **key: str | None) -> dict | None:
    rows = await store.merit(**{k: v for k, v in key.items() if v is not None})
    assert len(rows) <= 1
    return rows[0] if rows else None


# --------------------------------------------------------------------- signals


async def test_merged_clean_is_plus_one(store: Store):
    """`+1`: outcome `done`, a `merge` event, no held verdict anywhere in the run."""
    attempt = await _attempt(store, 10)
    await store.update_attempt_state(attempt.id, State.MERGED)
    await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)
    row = await _row(store)
    assert row is not None and row["score"] == 1 and row["n_attempts"] == 1
    assert row["prompt_version"] == "p1" and row["effort"] == "low" and row["area"] == "client"


async def test_merge_without_done_earns_nothing(store: Store):
    """The merge event alone is not a clean merge: the attempt never reached `done`."""
    attempt = await _attempt(store, 11)
    await store.update_attempt_state(attempt.id, State.MERGED)
    row = await _row(store)
    assert row is not None and row["score"] == 0


async def test_held_verdict_before_merge_blocks_the_bonus(store: Store):
    """A `held` verdict earlier in the run: the merge is not clean, and the hold is `-2`."""
    attempt = await _attempt(store, 12)
    await store.add_event(attempt.id, EventKind.VERDICT, {"verdict": "held", "reason": "risky"})
    await store.update_attempt_state(attempt.id, State.MERGED)
    await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)
    row = await _row(store)
    assert row is not None and row["score"] == -2  # the hold, and no clean-merge bonus


async def test_held_verdict_is_minus_two(store: Store):
    """`-2` per `held` verdict event; nothing else in the run changes that."""
    attempt = await _attempt(store, 13)
    await store.add_event(attempt.id, EventKind.VERDICT, {"verdict": "held", "reason": "risky"})
    row = await _row(store)
    assert row is not None and row["score"] == -2


async def test_evidence_pass_is_plus_one(store: Store):
    """`+1` when any `evidence` event has `ok=true` — capped at +1 per attempt."""
    attempt = await _attempt(store, 14)
    await store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": True})
    row = await _row(store)
    assert row is not None and row["score"] == 1


async def test_failed_evidence_earns_nothing(store: Store):
    """An `evidence` event with `ok=false` is a miss, not a pass, and not negative."""
    attempt = await _attempt(store, 15)
    await store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": False})
    row = await _row(store)
    assert row is not None and row["score"] == 0


async def test_first_push_ci_green_is_plus_one(store: Store):
    """`+1` when CI reports `success` and nothing failed earlier in the run."""
    attempt = await _attempt(store, 16)
    await store.update_attempt_state(attempt.id, State.PUSHED)
    await store.update_attempt_state(attempt.id, State.CI_WAIT)
    await store.add_event(attempt.id, EventKind.CI, {"status": "success", "checks": 5})
    row = await _row(store)
    assert row is not None and row["score"] == 1


async def test_ci_failure_then_success_is_zero(store: Store):
    """CI that went red and then green is not the *first* push's green: no bonus."""
    attempt = await _attempt(store, 17)
    await store.update_attempt_state(attempt.id, State.CI_WAIT)
    await store.add_event(attempt.id, EventKind.CI, {"status": "failure", "checks": 4})
    await store.add_event(attempt.id, EventKind.CI, {"status": "success", "checks": 4})
    row = await _row(store)
    assert row is not None and row["score"] == 0


async def test_declined_outcome_is_zero(store: Store):
    """A correctly declined run neither earns nor loses merit."""
    attempt = await _attempt(store, 18)
    await store.update_attempt_state(attempt.id, State.DECLINED, outcome=Outcome.DECLINED)
    row = await _row(store)
    assert row is not None and row["score"] == 0


async def test_a_rejection_is_neutral_and_is_counted_apart(store: Store):
    """`REJECT` (docs/AUTOMATIONS.md §4) never moves the score, in either direction.

    A configuration that correctly knew its limits must not be punished — that
    is the whole point of the outcome — and it must not be *rewarded* either,
    or the cheapest way to a high score is to reject everything. So the signal
    is the count next to the score, not a term inside it.
    """
    attempt = await _attempt(store, 20)
    await store.update_attempt_state(attempt.id, State.ESCALATED, outcome=Outcome.REJECTED)
    row = await _row(store)
    assert row is not None
    assert row["score"] == 0
    assert row["n_attempts"] == 1
    assert row["n_rejected"] == 1


async def test_a_rejection_does_not_cancel_earned_merit(store: Store):
    """One good attempt and one rejection score 1 between them, not 0 or 2."""
    good = await _attempt(store, 21)
    await store.update_attempt_state(good.id, State.MERGED)
    await store.update_attempt_state(good.id, State.DONE, outcome=Outcome.DONE)
    rejected = await _attempt(store, 22)
    await store.update_attempt_state(rejected.id, State.PARKED, outcome=Outcome.REJECTED)
    row = await _row(store)
    assert row is not None and row["score"] == 1 and row["n_attempts"] == 2 and row["n_rejected"] == 1


async def test_no_model_lease_is_no_row(store: Store):
    """Attempts that never leased a model have no configuration to score."""
    attempt = await _attempt(store, 19, model_name=None)
    await store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "build-log", "ok": True})
    assert await _row(store) is None


# --------------------------------------------------------------------- grouping


async def test_signals_add_per_attempt_and_key_groups(store: Store):
    """The same key: scores of its attempts add; a different area is a different row."""
    a = await _attempt(store, 20, area="client")
    await store.add_event(a.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": True})
    b = await _attempt(store, 21, area="client")
    await store.add_event(b.id, EventKind.VERDICT, {"verdict": "held"})
    c = await _attempt(store, 22, area="reports")
    await store.add_event(c.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": True})
    rows = await store.merit()
    client = next(r for r in rows if r["area"] == "client")
    reports = next(r for r in rows if r["area"] == "reports")
    assert client["score"] == -1 and client["n_attempts"] == 2  # +1 (a) -2 (b)
    assert reports["score"] == 1 and reports["n_attempts"] == 1
    # The filters select rows; they do not change the score.
    assert await store.merit(area="client") == [client]
    by_model = await store.merit(model_name="Qwen3.8-27B-FP8")
    assert by_model == [reports, client]  # view order: score desc, then key


# --------------------------------------------------------------------- demo scene


async def test_demo_seed_yields_nontrivial_merit(store: Store):
    """`fleet demo --seed` must light up the ledger: positive and negative rows alike."""
    result = await demo.seed(store)
    assert result["seeded"] is True
    rows = await store.merit()
    assert rows, "the seeded scene should produce merit rows"
    by_key = {(r["model_name"], r["prompt_version"], r["effort"], r["area"]): r for r in rows}
    # The clean closed run of yesterday (issue 1441, area `exports`): merged
    # clean, no hold in the run — a positive row.
    assert by_key[("Qwen3.8-27B-FP8", "p1", "low", "exports")]["score"] == 1
    # The running attempt (1349) passed tests-red-green evidence.
    assert by_key[("Qwen3.8-27B-FP8", "p1", "low", "client")]["score"] == 1
    # `reports` (IC) is a negative row: the review attempt (1446) saw its first
    # push go CI green (+1) but the parked attempt (1402) took a held verdict (−2).
    reports = by_key[("Qwen3.8-27B-FP8", "p1", "low", "reports")]
    assert reports["score"] == -1 and reports["n_attempts"] == 2
    # The CI-wait attempt (1385) saw CI `pending` on its first push: not green yet.
    assert by_key[("claude-opus-5", "p1", "high", "reports")]["score"] == 0
    # All six scene attempts plus the closed one carry a model lease.
    assert sum(r["n_attempts"] for r in rows) == 7


# --------------------------------------------------------------------- CLI


@pytest.fixture
async def seeded(store: Store) -> Store:
    result = await demo.seed(store)
    assert result["seeded"] is True
    return store


@pytest.fixture
def runner():
    from click.testing import CliRunner

    return CliRunner()


async def test_merit_cli_table(seeded, pg_url, runner):
    import json

    result = runner.invoke(cli, ["--pg", pg_url, "merit"], catch_exceptions=False)
    assert result.exit_code == 0
    assert "model_name" in result.output and "n_attempts" in result.output
    assert "Qwen3.8-27B-FP8" in result.output and "reports" in result.output
    json_result = runner.invoke(cli, ["--pg", pg_url, "merit", "--json"], catch_exceptions=False)
    assert json_result.exit_code == 0
    document = json.loads(json_result.output)
    assert document["merit"], "the machine output carries the rows"
    assert {"model_name", "prompt_version", "effort", "area", "score", "n_attempts"} <= set(document["merit"][0])


async def test_merit_cli_filters(seeded, pg_url, runner):
    import json

    result = runner.invoke(cli, ["--pg", pg_url, "merit", "--area", "reports", "--json"], catch_exceptions=False)
    assert result.exit_code == 0
    document = json.loads(result.output)
    assert document["merit"] and all(row["area"] == "reports" for row in document["merit"])
    model_result = runner.invoke(
        cli, ["--pg", pg_url, "merit", "--model", "claude-opus-5", "--json"], catch_exceptions=False
    )
    assert model_result.exit_code == 0
    document = json.loads(model_result.output)
    assert document["merit"] and all(row["model_name"] == "claude-opus-5" for row in document["merit"])
