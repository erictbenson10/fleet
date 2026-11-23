"""#375 — a NUL byte in ledger data must not raise on the write.

Since ~2026-09-13 23:12Z fleetd logged, on every tick, for a growing set of
attempts:

    attempt 18d1.1 raised in the tick: unsupported Unicode escape sequence
    DETAIL:  u0000 cannot be converted to text

A NUL byte in harness data reached the ledger. `json.dumps` escapes a NUL as
`\\u0000`, and Postgres's jsonb input refuses that escape (its text type
cannot hold a NUL). The tick's `_attempt_error` handler re-queued the attempt
at the same `n`; the same NUL-bearing content re-raised on every tick until
the run parked as a harness error.

Postgres rejects NUL in text columns too ("invalid byte sequence for
encoding "UTF8": 0x00"), so the store sanitizes at the write boundary for
both column kinds: each NUL becomes the visible marker `\\x00`.
"""

from __future__ import annotations

from fleet.model import State
from fleet.store import Store

REPO = "cornerstone/nul-tests"


async def _run_attempt(store: Store, issue: int = 375):
    run = await store.create_run(REPO, issue, "bugfix")
    attempt = await store.create_attempt(run.id, state=State.RUNNING)
    return run, attempt


async def test_event_payload_with_nul_byte_lands(store: Store):
    """The reported error: a NUL in an event payload must not raise on the write."""
    run, attempt = await _run_attempt(store)
    await store.add_event(attempt.id, "tool.call", {"tool": "exec", "ok": True, "output": "head\x00tail"})
    events = await store.list_events(attempt_id=attempt.id, kind="tool.call", limit=1)
    assert len(events) == 1
    assert events[0].payload["output"] == "head\\x00tail"


async def test_event_payload_with_nul_in_nested_structures_lands(store: Store):
    """NUL bytes are stripped from list items and dict keys, not just top-level strings."""
    run, attempt = await _run_attempt(store, issue=376)
    await store.add_event(
        attempt.id,
        "tool.call",
        {"tool": "git.commit", "paths": ["src/a\x00b.py"], "extra": {"k\x00ey": ["v\x001", "v2"]}},
    )
    events = await store.list_events(attempt_id=attempt.id, kind="tool.call", limit=1)
    payload = events[0].payload
    assert payload["paths"] == ["src/a\\x00b.py"]
    assert payload["extra"] == {"k\\x00ey": ["v\\x001", "v2"]}


async def test_kv_value_with_nul_byte_lands(store: Store):
    """`kv_set` serializes through the same jsonb cast as events."""
    await store.kv_set("nul-key", {"detail": "a\x00b", "nested": ["c\x00d", 7]})
    assert await store.kv_get("nul-key") == {"detail": "a\\x00b", "nested": ["c\\x00d", 7]}


async def test_attempt_reason_with_nul_byte_lands(store: Store):
    """`reason` is a text column: a raw NUL byte would raise there too."""
    run, attempt = await _run_attempt(store, issue=377)
    updated = await store.update_attempt_state(attempt.id, State.PARKED, reason="pod said: x\x00y")
    assert updated.reason == "pod said: x\\x00y"


async def test_claim_note_with_nul_byte_lands(store: Store):
    run, attempt = await _run_attempt(store, issue=378)
    claim = await store.add_claim(attempt.id, REPO, "src/**", note="editing\x00now")
    assert claim.note == "editing\\x00now"


async def test_schedule_detail_with_nul_byte_lands(store: Store):
    from datetime import UTC, datetime

    await store.record_firing(
        "nul-automation",
        fired_at=datetime.now(UTC),
        next_fire_at=None,
        status="error",
        detail="boom\x00trace",
    )
    row = await store.get_schedule("nul-automation")
    assert row.last_detail == "boom\\x00trace"


async def test_crew_message_text_with_nul_byte_lands(store: Store):
    """Crew messages carry pod text into a text column and a jsonb payload."""
    parent = await store.create_run(REPO, 379, "feature", title="Nul crew")
    backend = await store.create_run(
        REPO, 379, "feature", title="Backend", parent_run_id=parent.id, task_id="backend"
    )
    reviewer = await store.create_run(
        REPO, 379, "feature", title="Review", parent_run_id=parent.id, task_id="review"
    )
    backend_attempt = await store.create_attempt(backend.id, 1, state=State.RUNNING)
    sent = await store.send_crew_message(
        backend_attempt.id,
        "handoff\x00body",
        recipient=reviewer.id,
        kind="message",
        payload={"note": "see\x00file"},
    )
    assert sent["text"] == "handoff\\x00body"
    assert sent["payload"] == {"note": "see\\x00file"}
