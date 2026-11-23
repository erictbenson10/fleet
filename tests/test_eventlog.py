"""`fleetd --events-log PATH`: one JSON line per `fleet.events` row, for promtail.

Acceptance (cornerstone/fleet#10):

* one valid JSON line per `fleet.events` row written, with the fields
  `ts, run, attempt, kind, model, harness, tier, node, failure_class,
  tokens_in, tokens_out, tokens_cache, ms, outcome` (null where not applicable);
* rotation across a simulated day boundary produces two files (injectable
  clock, no real sleep);
* omitting `--events-log` / `FLEET_EVENTS_LOG` changes nothing: no file is
  written and the ledger behaves exactly as before;
* a failing writer never breaks or blocks the ledger (best-effort).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from fleet import daemon as daemon_mod
from fleet.config import Config
from fleet.db.migrate import migrate
from fleet.eventlog import EventLog
from fleet.model import ModelRef, State, Tier
from fleet.store import Store

FLEET_TABLES = "fleet.events, fleet.attempts, fleet.runs, fleet.routes, fleet.models, fleet.kv"
FIELDS = (
    "ts",
    "run",
    "attempt",
    "kind",
    "model",
    "harness",
    "tier",
    "node",
    "failure_class",
    "tokens_in",
    "tokens_out",
    "tokens_cache",
    "ms",
    "outcome",
)


def _lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


async def _empty_store(pg_url: str) -> Store:
    """A migrated, truncated store — the same ground the `store` fixture gives."""
    await migrate(pg_url)
    s = await Store.connect(pg_url, node="test-node")
    async with s.pool.acquire() as conn:
        await conn.execute(f"TRUNCATE {FLEET_TABLES} RESTART IDENTITY CASCADE")
    return s


async def test_one_json_line_per_event_with_spec_fields(pg_url: str, tmp_path: Path):
    """`fleetd --events-log PATH` writes one valid JSON line per `fleet.events` row."""
    path = tmp_path / "events.jsonl"
    writer = EventLog(path)
    store = await _empty_store(pg_url)
    store.on_event = writer.on_event
    try:
        await store.upsert_model(ModelRef(name="qwen-test", endpoint="http://127.0.0.1:8001/v1", tier=Tier.REVIEW))
        run = await store.create_run("cornerstone/corner", 10, "bugfix")
        att = await store.create_attempt(run.id, branch="fix/x", harness="dsh", node="ct-42", model_name="qwen-test")
        await store.add_tokens(att.id, tokens_in=11, tokens_out=4, tokens_cache=7)
        async with store.pool.acquire() as conn:
            await conn.execute("UPDATE fleet.attempts SET wall_s = 7 WHERE id = $1", att.id)
        await store.set_policy(att.id, {"paused": False})  # any event after the wall_s stamp

        lines = _lines(path)
        db_events = await store.list_events(limit=1000)
        assert len(lines) == len(db_events), "one line per row, no more, no less"
        assert len(db_events) == 4  # run.start, attempt.start, budget, policy
        for line in lines:
            assert set(line) == set(FIELDS)
            assert line["ts"], "every line carries the event's timestamp"

        run_start = next(e for e in lines if e["kind"] == "run.start")
        assert run_start["run"] == run.id
        assert run_start["attempt"] is None
        assert run_start["model"] is None and run_start["tier"] is None
        assert run_start["ms"] is None and run_start["outcome"] is None

        attempt_start = next(e for e in lines if e["kind"] == "attempt.start")
        assert attempt_start["run"] == run.id and attempt_start["attempt"] == att.id
        assert attempt_start["model"] == "qwen-test"
        assert attempt_start["harness"] == "dsh" and attempt_start["node"] == "ct-42"

        budget = next(e for e in lines if e["kind"] == "budget")
        assert budget["tier"] == "review"
        assert (budget["tokens_in"], budget["tokens_out"], budget["tokens_cache"]) == (11, 4, 7)

        policy = next(e for e in lines if e["kind"] == "policy")
        assert policy["ms"] == 7000, "wall_s 7 is reported as 7000 ms"
        assert policy["outcome"] is None, "the attempt has not ended yet"
    finally:
        writer.close()
        await store.close()


async def test_rotation_rolls_over_at_the_day_boundary(pg_url: str, tmp_path: Path):
    """Running across a (simulated) UTC day boundary produces two files."""
    path = tmp_path / "events.jsonl"
    now = datetime(2026, 9, 3, 23, 59, 59, tzinfo=UTC)
    writer = EventLog(path, clock=lambda: now)
    store = await _empty_store(pg_url)
    store.on_event = writer.on_event
    try:
        await store.create_run("cornerstone/corner", 1, "bugfix")
        now = datetime(2026, 9, 4, 0, 0, 1, tzinfo=UTC)  # the clock crosses midnight
        await store.create_run("cornerstone/corner", 2, "bugfix")

        assert path.exists(), "the current day keeps the stable, promtail-tailed name"
        rolled = tmp_path / "events.jsonl.2026-09-03"
        assert rolled.exists(), "the first day's file is closed with a date suffix"
        assert len(_lines(rolled)) == 1
        assert len(_lines(path)) == 1
        assert len(list(tmp_path.glob("events.jsonl*"))) == 2
    finally:
        writer.close()
        await store.close()


async def test_no_events_log_changes_nothing(pg_url: str, tmp_path: Path):
    """Omitting `--events-log`/`FLEET_EVENTS_LOG` writes no file, changes no behavior."""
    store = await _empty_store(pg_url)
    assert store.on_event is None
    try:
        run = await store.create_run("cornerstone/corner", 3, "bugfix")
        assert run is not None
        assert await store.list_events(), "the ledger still records its events"
        assert list(tmp_path.iterdir()) == [], "no file is written without the flag"
    finally:
        await store.close()


async def test_a_broken_writer_never_breaks_the_ledger(pg_url: str, tmp_path: Path):
    """A log write that cannot succeed must not block or fail the ledger."""
    bad = tmp_path / "events"
    bad.mkdir()  # the "file" is a directory: every write fails
    writer = EventLog(bad)
    store = await _empty_store(pg_url)
    store.on_event = writer.on_event
    try:
        run = await store.create_run("cornerstone/corner", 4, "bugfix")
        att = await store.create_attempt(run.id)
        await store.update_attempt_state(att.id, State.DONE, outcome="done")
        # the ledger is untouched by the writer's failures:
        assert (await store.get_run(run.id)) is not None
        assert (await store.get_attempt(att.id)).state is State.DONE
        assert len(await store.list_events(limit=100)) >= 3
    finally:
        writer.close()
        await store.close()


def test_main_passes_events_log_to_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """`--events-log PATH` and `FLEET_EVENTS_LOG` reach `run()`; neither set = None."""
    captured: dict[str, object] = {}

    async def fake_run(cfg, *, once=False, config_path=None, events_log=None):
        captured["events_log"] = events_log
        return 0

    monkeypatch.setattr(daemon_mod, "run", fake_run)
    monkeypatch.setattr(daemon_mod.config_mod, "load", lambda _path: Config())

    path = tmp_path / "events.jsonl"
    assert daemon_mod.main(["--events-log", str(path)]) == 0
    assert captured["events_log"] == str(path)

    captured.clear()
    monkeypatch.setenv("FLEET_EVENTS_LOG", "/tmp/elsewhere.jsonl")
    assert daemon_mod.main(["--once"]) == 0
    assert captured["events_log"] == "/tmp/elsewhere.jsonl"

    captured.clear()
    monkeypatch.delenv("FLEET_EVENTS_LOG", raising=False)
    assert daemon_mod.main(["--once"]) == 0
    assert captured["events_log"] is None
