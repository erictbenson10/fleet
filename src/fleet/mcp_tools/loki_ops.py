"""`loki.query` — LogQL against corner's production logs, host-side (§3, §5.2).

Report-shaped workflows (`recap`, `uitest`) need to *read* prod telemetry to write
anything true about it. This is that tool, and it is deliberately the thinnest
possible one: a LogQL string, a window in minutes, a line cap. No label
discovery, no metric queries, no arbitrary URL — the endpoint comes from
`telemetry.loki_url` in the fleet's own config, so a pod cannot point it at the
LAN and use fleet-mcp as a port scanner.

The caps (`limit <= 2000`, 2 MB of text) are enforced in `fleet.loki`, so the
originator and the tool cannot drift apart on what "capped" means.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from fleet.loki import MAX_BYTES, MAX_LIMIT, LokiClient, LokiUnreachable
from fleet.mcp_tools.context import ToolContext, ToolError

#: Default lookback when the caller gives none.
DEFAULT_SINCE_MINUTES = 60
#: Longest lookback a single call may ask for (7 days: Loki's retention here).
MAX_SINCE_MINUTES = 60 * 24 * 7
#: Default line cap when the caller gives none.
DEFAULT_LIMIT = 200


async def loki_query(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Run one LogQL range query against `telemetry.loki_url`."""
    query = str(args.get("query") or "").strip()
    if not query:
        raise ToolError("loki.query needs a LogQL `query`")

    url = (ctx.loki_url or "").strip()
    if not url:
        raise ToolError("unavailable: no telemetry.loki_url configured")

    try:
        since_minutes = int(args.get("since_minutes") or DEFAULT_SINCE_MINUTES)
        limit = int(args.get("limit") or DEFAULT_LIMIT)
    except (TypeError, ValueError) as exc:
        raise ToolError(f"loki.query: since_minutes and limit must be integers ({exc})") from exc
    since_minutes = max(1, min(since_minutes, MAX_SINCE_MINUTES))
    limit = max(1, min(limit, MAX_LIMIT))

    end = datetime.now(tz=UTC)
    start = end - timedelta(minutes=since_minutes)

    client = ctx.loki or LokiClient(url, timeout_s=ctx.loki_timeout_s)
    try:
        result = await client.query_range(query, start=start, end=end, limit=limit, max_bytes=MAX_BYTES)
    except LokiUnreachable as exc:
        # Loki lives on another VLAN; "the relay is not up" must read as a tool
        # error the agent can route around, never as a dead MCP server.
        raise ToolError(f"unavailable: loki unreachable: {exc}") from exc
    finally:
        if ctx.loki is None and isinstance(client, LokiClient):
            await client.aclose()

    return {
        "ok": True,
        "query": query,
        "since_minutes": since_minutes,
        "count": len(result.entries),
        "truncated": result.truncated,
        "bytes": result.bytes_read,
        "lines": [e.as_dict() for e in result.entries],
    }


HANDLERS = {"loki.query": loki_query}

__all__ = ["DEFAULT_LIMIT", "DEFAULT_SINCE_MINUTES", "HANDLERS", "MAX_BYTES", "MAX_SINCE_MINUTES", "loki_query"]
