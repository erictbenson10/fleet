"""`fleet.loki` and the `loki.query` tool (AUTOMATIONS.md §3, §5.2).

The handler is exercised directly rather than through `ToolContext.call`: the
dispatcher's duties (policy, pause, fences, the `tool.call` event) are already
tested once in `test_mcp.py`, and re-testing them here would only mean this file
needs a Postgres to assert that a byte cap works.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from fleet.loki import (
    MAX_BYTES,
    MAX_LIMIT,
    FakeLoki,
    LokiClient,
    LokiEntry,
    LokiUnreachable,
    _entries_from_streams,
)
from fleet.mcp_tools import ToolContext, ToolError
from fleet.mcp_tools.loki_ops import DEFAULT_LIMIT, MAX_SINCE_MINUTES, loki_query

NOW = datetime(2026, 9, 5, 6, 0, tzinfo=UTC)

#: A real `query_range` answer shape, trimmed (corn3r-ingest, 2026-09-04).
PAYLOAD = {
    "status": "success",
    "data": {
        "resultType": "streams",
        "result": [
            {
                "stream": {"host": "corn3r-ingest", "unit": "corner-mcp.service", "detected_level": "error"},
                "values": [
                    ["1788585874825685000", '{"level":"error","msg":"boom"}'],
                    ["1788585874824806000", '{"level":"error","msg":"boom again"}'],
                ],
            }
        ],
    },
}


def ctx(loki=None, *, url: str = "http://10.0.1.10:3101") -> ToolContext:
    return ToolContext(store=None, attempt_id="a1", workdir=Path("."), loki=loki, loki_url=url)


# --- parsing ----------------------------------------------------------------


def test_entries_carry_their_stream_labels_and_a_utc_timestamp():
    entries = _entries_from_streams(PAYLOAD)
    assert [e.line for e in entries] == ['{"level":"error","msg":"boom"}', '{"level":"error","msg":"boom again"}']
    assert entries[0].unit == "corner-mcp.service"
    assert entries[0].ts.tzinfo is UTC


def test_a_malformed_value_pair_is_skipped_not_fatal():
    payload = {"data": {"result": [{"stream": {}, "values": [["not-a-number", "x"], ["1788585874825685000", "y"]]}]}}
    assert [e.line for e in _entries_from_streams(payload)] == ["y"]


def test_unit_falls_back_to_service_name():
    assert LokiEntry(ts=NOW, line="x", labels={"service_name": "client"}).unit == "client"


# --- caps -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_line_cap_is_applied_newest_first():
    loki = FakeLoki()
    for n in range(10):
        loki.seed(NOW - timedelta(minutes=n), f"line {n}")

    result = await loki.query_range("{}", start=NOW - timedelta(hours=1), end=NOW, limit=3)

    assert [e.line for e in result.entries] == ["line 0", "line 1", "line 2"]
    assert result.truncated


@pytest.mark.asyncio
async def test_byte_cap_truncates_before_the_line_cap():
    loki = FakeLoki()
    for n in range(10):
        loki.seed(NOW - timedelta(minutes=n), "x" * 500)

    result = await loki.query_range("{}", start=NOW - timedelta(hours=1), end=NOW, limit=100, max_bytes=1200)

    assert len(result.entries) == 2
    assert result.truncated
    assert result.bytes_read == 1000


@pytest.mark.asyncio
async def test_a_single_oversized_line_still_comes_back():
    """Better one huge line than an empty answer that reads as 'no errors'."""
    loki = FakeLoki()
    loki.seed(NOW, "y" * 5000)
    result = await loki.query_range("{}", start=NOW - timedelta(hours=1), end=NOW, max_bytes=100)
    assert len(result.entries) == 1


@pytest.mark.asyncio
async def test_the_window_filters_entries():
    loki = FakeLoki()
    loki.seed(NOW - timedelta(minutes=5), "inside")
    loki.seed(NOW - timedelta(hours=9), "outside")
    result = await loki.query_range("{}", start=NOW - timedelta(hours=1), end=NOW)
    assert [e.line for e in result.entries] == ["inside"]


# --- the HTTP client --------------------------------------------------------


@pytest.mark.asyncio
async def test_client_sends_nanosecond_bounds_and_a_capped_limit():
    seen: dict[str, str] = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen.update(dict(request.url.params))
        return httpx.Response(200, json=PAYLOAD)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as http:
        client = LokiClient("http://loki:3100/", client=http)
        result = await client.query_range('{unit="x"}', start=NOW - timedelta(hours=2), end=NOW, limit=99_999)

    assert seen["start"] == str(int((NOW - timedelta(hours=2)).timestamp() * 1_000_000_000))
    assert seen["end"] == str(int(NOW.timestamp() * 1_000_000_000))
    assert seen["limit"] == str(MAX_LIMIT)
    assert seen["direction"] == "backward"
    assert len(result.entries) == 2


@pytest.mark.asyncio
async def test_a_transport_error_is_lokiunreachable():
    async def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = LokiClient("http://10.0.2.12:3100", client=http)
        with pytest.raises(LokiUnreachable, match="ConnectError"):
            await client.query_range("{}", start=NOW - timedelta(hours=1), end=NOW)


@pytest.mark.asyncio
async def test_a_non_2xx_is_lokiunreachable_with_the_body():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, text="parse error at line 1")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = LokiClient("http://loki:3100", client=http)
        with pytest.raises(LokiUnreachable, match="parse error"):
            await client.query_range("{bad", start=NOW - timedelta(hours=1), end=NOW)


# --- the tool ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_tool_returns_lines_and_defaults_to_an_hour():
    loki = FakeLoki()
    loki.seed(datetime.now(tz=UTC) - timedelta(minutes=5), "recent", unit="corner-mcp.service")

    out = await loki_query(ctx(loki), {"query": '{unit="corner-mcp.service"}'})

    assert out["ok"] is True
    assert out["count"] == 1
    assert out["since_minutes"] == 60
    assert out["lines"][0]["labels"]["unit"] == "corner-mcp.service"
    assert loki.queries[0]["limit"] == DEFAULT_LIMIT
    assert loki.queries[0]["max_bytes"] == MAX_BYTES


@pytest.mark.asyncio
async def test_tool_clamps_limit_and_since_minutes():
    loki = FakeLoki()
    await loki_query(ctx(loki), {"query": "{}", "limit": 999_999, "since_minutes": 999_999})
    assert loki.queries[0]["limit"] == MAX_LIMIT

    out = await loki_query(ctx(loki), {"query": "{}", "since_minutes": 999_999})
    assert out["since_minutes"] == MAX_SINCE_MINUTES

    await loki_query(ctx(loki), {"query": "{}", "limit": 0, "since_minutes": 0})
    assert loki.queries[-1]["limit"] == DEFAULT_LIMIT


@pytest.mark.asyncio
async def test_tool_needs_a_query():
    with pytest.raises(ToolError, match="needs a LogQL"):
        await loki_query(ctx(FakeLoki()), {"query": "  "})


@pytest.mark.asyncio
async def test_tool_without_a_configured_url_is_unavailable_not_a_crash():
    with pytest.raises(ToolError, match="no telemetry.loki_url"):
        await loki_query(ctx(FakeLoki(), url=""), {"query": "{}"})


@pytest.mark.asyncio
async def test_tool_turns_an_unreachable_loki_into_a_tool_error():
    loki = FakeLoki()
    loki.fail()
    with pytest.raises(ToolError, match="unavailable: loki unreachable"):
        await loki_query(ctx(loki), {"query": "{}"})


@pytest.mark.asyncio
async def test_tool_reports_truncation():
    loki = FakeLoki()
    now = datetime.now(tz=UTC)
    for n in range(5):
        loki.seed(now - timedelta(seconds=n), "z" * 100)
    out = await loki_query(ctx(loki), {"query": "{}", "limit": 2})
    assert out["truncated"] is True
    assert out["count"] == 2


def test_the_tool_is_registered_on_the_surface():
    from fleet.mcp_tools import HANDLERS, TOOL_NAMES

    assert "loki.query" in HANDLERS
    assert "loki.query" in TOOL_NAMES
