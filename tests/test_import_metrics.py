"""Issue #11 — importing agent-dispatch's metrics.jsonl into the ledger."""

from __future__ import annotations

from pathlib import Path

import import_metrics_jsonl as im

from fleet.model import State
from fleet.store import Store

FIXTURE = Path(__file__).parent / "fixtures" / "metrics.jsonl"


async def _counts(store: Store) -> dict[str, int]:
    async with store.pool.acquire() as conn:
        return {
            t: int(await conn.fetchval(f"SELECT count(*) FROM fleet.{t}"))
            for t in ("runs", "attempts", "events")
        }


async def test_import_fixture(store: Store):
    """One import of the fixture: 4 runs, 4 attempts, 4 attempt.end events, fields mapped."""
    summary = await im.import_file(FIXTURE, store)
    assert (summary.lines, summary.imported, summary.skipped, summary.invalid) == (4, 4, 0, 0)
    assert await _counts(store) == {"runs": 4, "attempts": 4, "events": 4}

    # The pr_opened line: deterministic ids, dsh-legacy harness, mapped state/outcome, tokens.
    run = await store.get_run("legacy-bede5224-e5e4-4771-8538-f169764d7e56")
    assert run is not None
    assert (run.repo, run.issue, run.workflow, run.state) == ("cornerstone/bugfix-testbed", 22, "bugfix", State.PUSHED)
    assert run.closed_at is not None  # history is over; the open-run-per-issue index stays quiet
    attempt = await store.get_attempt("legacy-bede5224-e5e4-4771-8538-f169764d7e56.1")
    assert attempt is not None
    assert attempt.harness == im.LEGACY_HARNESS
    assert (attempt.model_name, attempt.state.value, attempt.outcome.value) == ("MiniMax-M2.7", "pushed", "done")
    assert (attempt.tokens_in, attempt.tokens_out, attempt.tokens_cache, attempt.wall_s) == (136901, 717, 0, 15)

    # One attempt.end event per attempt, carrying the four fields the issue names.
    events = await store.list_events(attempt.id, kind="attempt.end")
    assert len(events) == 1
    payload = events[0].payload
    assert payload["outcome"] == "pr_opened"  # the original string, before mapping
    assert payload["pr_number"] == 23
    assert payload["cost"] == 0.0
    assert payload["usage"]["output_tokens"] == 717

    # A review line: workflow from `kind`, issue from `pr_number`, no model recorded.
    review = await store.get_run("legacy-03c1d082-010f-48d8-b0bf-d4cecc95be13")
    assert review is not None and (review.workflow, review.issue) == ("review", 679)
    review_attempt = await store.get_attempt("legacy-03c1d082-010f-48d8-b0bf-d4cecc95be13.1")
    assert review_attempt.model_name is None
    assert (review_attempt.tokens_in, review_attempt.tokens_out, review_attempt.tokens_cache) == (70, 22118, 2211060)

    # A line with no usage/model at all (budget_exhausted) still imports, with zeros.
    budget = await store.get_attempt("legacy-4ecc8560-d4f4-42f0-828f-c23af4801b69.1")
    assert budget is not None
    assert budget.wall_s == 0
    assert (budget.tokens_in, budget.tokens_out, budget.tokens_cache) == (0, 0, 0)
    assert budget.state is State.ESCALATED and budget.outcome.value == "interrupted"


async def test_import_is_idempotent(store: Store):
    """Importing the same file twice leaves the row counts unchanged."""
    first = await _counts(store)
    summary = await im.import_file(FIXTURE, store)
    assert summary.imported == 4
    assert await _counts(store) == {"runs": 4, "attempts": 4, "events": 4}

    again = await im.import_file(FIXTURE, store)
    assert (again.imported, again.skipped) == (0, 4)
    assert await _counts(store) == {"runs": 4, "attempts": 4, "events": 4}

    # No duplicate attempt.end events and no run state drift.
    async with store.pool.acquire() as conn:
        dupes = await conn.fetchval(
            "SELECT count(*) FROM (SELECT attempt_id FROM fleet.events "
            "WHERE kind = 'attempt.end' GROUP BY attempt_id HAVING count(*) > 1) d"
        )
    assert int(dupes) == 0
    assert first == {"runs": 0, "attempts": 0, "events": 0}


async def test_overlapping_import_is_idempotent(store: Store, tmp_path: Path):
    """A file that overlaps the fixture by one line adds exactly one attempt per table."""
    await im.import_file(FIXTURE, store)
    lines = FIXTURE.read_text(encoding="utf-8").splitlines()
    new_line = lines[2].replace("4ecc8560-d4f4-42f0-828f-c23af4801b69", "deadbeef-0000-0000-0000-000000000000")
    tail = [lines[1], new_line]
    partial = tmp_path / "overlap.jsonl"
    partial.write_text("\n".join(tail) + "\n", encoding="utf-8")
    summary = await im.import_file(partial, store)
    assert (summary.imported, summary.skipped) == (1, 1)
    assert await _counts(store) == {"runs": 5, "attempts": 5, "events": 5}


async def test_dry_run_writes_nothing(store: Store, capsys: object):
    """--dry-run prints the plan and leaves the ledger empty."""
    summary = await im.import_file(FIXTURE, store, dry_run=True)
    assert (summary.lines, summary.imported, summary.skipped) == (4, 4, 0)
    assert await _counts(store) == {"runs": 0, "attempts": 0, "events": 0}
    out = capsys.readouterr().out
    assert "dry run: would import 4 line(s)" in out
    assert "legacy-bede5224-e5e4-4771-8538-f169764d7e56" in out


async def test_invalid_lines_are_reported(store: Store, tmp_path: Path):
    """Malformed lines are skipped and counted, not fatal; the rest still import."""
    good = FIXTURE.read_text(encoding="utf-8").splitlines()[0]
    bad = '{"ts": "not-a-date", "run_id": "x", "repo": "a/b", "issue": 1}'
    p = tmp_path / "mixed.jsonl"
    p.write_text("\n".join([good, bad]) + "\n", encoding="utf-8")
    summary = await im.import_file(p, store)
    assert (summary.imported, summary.invalid, summary.skipped) == (1, 1, 0)
    assert await _counts(store) == {"runs": 1, "attempts": 1, "events": 1}


def _cli(args: list[str]) -> int:
    """`im.main` in a fresh event loop (asyncio.run cannot nest in the test loop)."""
    import threading

    box: dict[int, int] = {}

    def runner() -> None:
        box["code"] = im.main(args)

    t = threading.Thread(target=runner)
    t.start()
    t.join()
    return box["code"]


async def test_cli_dry_run_and_import(store: Store, pg_url: str, monkeypatch, capsys):
    """The CLI entry point: dry run writes nothing, a real run migrates and imports."""
    monkeypatch.setenv("FLEET_PG_URL", pg_url)
    assert _cli([str(FIXTURE), "--dry-run"]) == 0
    assert "dry run: would import 4 line(s)" in capsys.readouterr().out

    assert _cli([str(FIXTURE)]) == 0
    assert "4 imported, 0 skipped" in capsys.readouterr().out

    assert _cli([str(FIXTURE)]) == 0
    assert "0 imported, 4 skipped" in capsys.readouterr().out


def test_cli_missing_file():
    assert im.main(["/no/such/metrics.jsonl"]) == 2
