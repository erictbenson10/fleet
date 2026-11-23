"""#176 — admission withheld is an operator-visible fact, not a debug line.

The 2026-09-05 incident: fleetd up, `paused=false`, 27 queued, both GPUs idle,
zero attempts admitted for 33 h, and `fleet watch` said `up · 0/min` with no
reason in sight. The only record was a per-attempt `debug` line in the journal.

The withheld reason is now a node fact: one `admission` kv verdict per tick,
one `admission` event and one alert on the transition into the fully-withheld
state (not one per attempt per tick), `withheld`/`withheld_reason` in the tick
report and the status payload, and a red chip in the TUI header / `fleet
status` once the stall has outlived two ticks.

Repro per the issue: `node.disk_max: 0.0` in a test config, one queued attempt,
tick twice, assert the status payload carries the reason.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import pytest
from wp2_support import REPO, make_attempt, make_config, make_origin, make_reconcile, seed_model, seed_route

from fleet.config import NodeConfig
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State
from fleet.reconcile import Reconcile, TickReport
from fleet.store import ADMISSION_KEY, Store


async def _stalled(store: Store, tmp_path: pytest.TempPath) -> tuple[Reconcile, Any, FakeGitea]:
    """A fleet with queued attempt(s) and a disk gate that can never pass."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node={"disk_max": 0.0})
    await seed_model(store)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    return loop, cfg, gitea


@pytest.mark.parametrize("blocker", ["capacity", "unhealthy", "missing", "seats"])
async def test_model_selection_blockers_are_visible(store, tmp_path, blocker):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    model = await seed_model(store)
    if blocker == "capacity":
        cfg.model_plane.kv_pool_tokens = {model.name: 1}
    elif blocker == "unhealthy":
        await store.record_probe(model.name, False)
    elif blocker == "missing":
        cfg.models.ic = "not-configured"
    else:
        cfg.model_plane.max_seqs = 1  # one job needs five sequence slots
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    await seed_route(store)
    _, attempt = await make_attempt(store)
    report = TickReport()
    assert await loop.admit_queued(report) == []
    assert report.withheld == 1
    expected = {"capacity": "capacity", "unhealthy": "healthy", "missing": "configured", "seats": "sequence"}
    assert expected[blocker] in report.withheld_reason
    assert (await store.kv_get(ADMISSION_KEY))["reason"] == report.withheld_reason
    assert (await store.get_attempt(attempt.id)).state == State.QUEUED


async def test_fully_withheld_fleet_records_one_verdict_per_tick(store: Store, tmp_path: pytest.TempPath) -> None:
    """disk_max: 0.0 withholds every attempt; the reason must be a node fact."""
    loop, _, gitea = await _stalled(store, tmp_path)
    await seed_route(store)
    _, attempt = await make_attempt(store)

    first = await loop.tick()
    assert first.admitted == 0
    assert first.withheld == 1
    assert first.withheld_reason is not None and first.withheld_reason.startswith("disk")

    verdict = await store.kv_get(ADMISSION_KEY)
    assert verdict["ts"]
    assert verdict["withheld"] == 1
    assert verdict["reason"].startswith("disk")
    assert verdict["reasons"] == {verdict["reason"]: 1}
    assert verdict["streak"] == 1

    # The transition into the fully-withheld state fires exactly one event,
    # daemon-level (no attempt owns it), carrying the whole verdict.
    events = await store.list_events(kind=EventKind.ADMISSION)
    assert len(events) == 1
    assert events[0].attempt_id is None
    assert events[0].payload["withheld"] == 1
    assert events[0].payload["reason"] == verdict["reason"]
    assert events[0].payload["reasons"] == {verdict["reason"]: 1}

    second = await loop.tick()
    assert second.admitted == 0 and second.withheld == 1
    # …but not twice: the second tick increments the streak instead.
    assert len(await store.list_events(kind=EventKind.ADMISSION)) == 1
    verdict = await store.kv_get(ADMISSION_KEY)
    assert verdict["streak"] == 2

    # Withholding defers, it does not fail: the attempt is still queued.
    row = await store.get_attempt(attempt.id)
    assert row.state == State.QUEUED


async def test_withheld_surfaces_in_the_tick_report_and_status_payload(store: Store, tmp_path: pytest.TempPath) -> None:
    """The tick line (logged at info) and the status payload both carry the reason."""
    loop, _, gitea = await _stalled(store, tmp_path)
    await seed_route(store)
    await make_attempt(store)

    report = await loop.tick()
    await loop.tick()

    # `run_forever` logs `json.dumps(report.as_dict())` at info — the fields
    # must survive that round trip.
    data = json.loads(json.dumps(report.as_dict()))
    assert data["withheld"] == 1
    assert data["withheld_reason"].startswith("disk")
    assert data["admitted"] == 0

    stats = await store.stats_for_watch()
    assert stats["work"]["queued"] == 1
    assert stats["admission"]["reason"].startswith("disk")
    assert stats["admission"]["streak"] == 2


async def test_the_reason_is_one_node_fact_not_one_line_per_attempt(
    store: Store, tmp_path: pytest.TempPath, caplog: pytest.LogCaptureFixture
) -> None:
    """27 attempts behind one disk fact must not leave 27 per-attempt lines."""
    loop, _, gitea = await _stalled(store, tmp_path)
    attempts = []
    for issue in (1, 2, 3):
        await seed_route(store, issue=issue)
        _, attempt = await make_attempt(store, issue=issue, title=f"bug {issue}")
        attempts.append(attempt)

    with caplog.at_level(logging.DEBUG, logger="fleet.reconcile"):
        report = await loop.tick()
    assert report.withheld == 3 and report.admitted == 0

    per_attempt = [
        record
        for record in caplog.records
        if record.name == "fleet.reconcile" and "admission withheld for" in record.getMessage()
    ]
    assert per_attempt == []  # the node fact is recorded once, in the verdict

    verdict = await store.kv_get(ADMISSION_KEY)
    assert verdict["withheld"] == 3
    assert verdict["reasons"] == {verdict["reason"]: 3}
    assert len(await store.list_events(kind=EventKind.ADMISSION)) == 1

    # all three attempts are still queued
    for attempt in attempts:
        assert (await store.get_attempt(attempt.id)).state == State.QUEUED


async def test_a_tick_that_admits_again_resets_the_streak(store: Store, tmp_path: pytest.TempPath) -> None:
    """The stall is real only while it lasts: admission clears the verdict."""
    loop, _, gitea = await _stalled(store, tmp_path)
    await seed_route(store)
    await make_attempt(store)
    # The per-attempt gates (route, labels, open run/PR) only run once the node
    # gate clears, so the issue must exist for the "admits again" half.
    gitea.seed_issue(REPO, 1, "dead package report button", labels=["bug"])
    await loop.tick()
    assert (await store.kv_get(ADMISSION_KEY))["streak"] == 1

    # Free the node: a normal disk ceiling admits the attempt on the next tick.
    loop.cfg = loop.cfg.model_copy(
        update={"node": NodeConfig(**{**loop.cfg.node.model_dump(), "disk_max": 0.99})}
    )
    report = await loop.tick()
    assert report.admitted == 1 and report.withheld == 0
    await loop.wait_idle()

    verdict = await store.kv_get(ADMISSION_KEY)
    assert verdict["withheld"] == 0
    assert verdict["reason"] is None
    assert verdict["streak"] == 0

    # A later re-stall is a fresh transition: exactly one more event.
    loop.cfg = loop.cfg.model_copy(update={"node": NodeConfig(**{**loop.cfg.node.model_dump(), "disk_max": 0.0})})
    await make_attempt(store, issue=2, title="second bug")
    await seed_route(store, issue=2)
    await loop.tick()
    assert (await store.kv_get(ADMISSION_KEY))["streak"] == 1
    assert len(await store.list_events(kind=EventKind.ADMISSION)) == 2
