"""`ledger.query` — the fleet's own runs/attempts/events, for a report pod (§3).

Report-shaped workflows (`recap`, `triage`) have to describe what the fleet did.
The data is in Postgres, so the temptation is a tool that takes SQL. It does
not: a pod is an untrusted author of strings, the connection is the daemon's
own, and there is no read-only role between them. Instead there is a **fixed
set of named queries**, each with one parameter (`since_hours`), and the name is
looked up in a dict. A pod cannot express anything the dict does not already
contain, which is the property that makes this safe to hand to a model.

`loki.query` (WP-C2) and `gitea.search` (`gitea_ops`) are the other two of the
three read-only tools §3 gives report pods.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from fleet.mcp_tools.context import ToolContext, ToolError

#: Longest window a single call may look back over. A recap needs 24 hours and a
#: weekly consolidation 168; beyond that the answer is a dashboard, not a tool
#: result a pod has to hold in its context.
MAX_SINCE_HOURS = 720

#: Default window: one working day, which is what `recap` asks for.
DEFAULT_SINCE_HOURS = 24

#: Rows one query may return. Enough for a busy day, small enough to read.
ROW_LIMIT = 500

#: The whole vocabulary. `$1` is always the window's start timestamp.
QUERIES: dict[str, str] = {
    # Runs opened in the window, with their current state and issue.
    "runs_window": """
        SELECT r.id AS run, r.repo, r.issue, r.workflow, r.name, r.state,
               r.created_at, r.closed_at
        FROM fleet.runs r
        WHERE r.created_at >= $1
        ORDER BY r.created_at DESC
        LIMIT {limit}
    """,
    # Attempts in the window: who ran, on what, how it ended, what it cost.
    "attempts_window": """
        SELECT a.id AS attempt, a.run_id AS run, a.n, a.state, a.outcome,
               a.failure_class, a.reason, a.model_name, a.harness, a.effort, a.area,
               a.tokens_in + a.tokens_out + a.tokens_cache AS tokens,
               a.wall_s, a.started_at, a.ended_at
        FROM fleet.attempts a
        WHERE coalesce(a.started_at, a.ended_at) >= $1
        ORDER BY coalesce(a.started_at, a.ended_at) DESC
        LIMIT {limit}
    """,
    # Questions still waiting on a human, oldest first — the "what needs the operator" list.
    "questions_open": """
        SELECT q.payload->>'qid' AS qid, q.attempt_id AS attempt, q.ts,
               q.payload->>'summary' AS summary, q.payload->>'class' AS class,
               (q.payload->>'ttl_s')::int AS ttl_s
        FROM fleet.events q
        WHERE q.kind = 'question'
          AND q.ts >= $1
          AND NOT EXISTS (
                SELECT 1 FROM fleet.events ans
                WHERE ans.kind = 'answer'
                  AND ans.payload->>'qid' = q.payload->>'qid')
        ORDER BY q.ts ASC
        LIMIT {limit}
    """,
    # Token spend in the window, by tier and model.
    "budget_window": """
        SELECT coalesce(m.tier, 'unknown') AS tier,
               coalesce(a.model_name, 'unknown') AS model,
               count(*) AS attempts,
               sum(a.tokens_in)    AS tokens_in,
               sum(a.tokens_out)   AS tokens_out,
               sum(a.tokens_cache) AS tokens_cache
        FROM fleet.attempts a
        LEFT JOIN fleet.models m ON m.name = a.model_name
        WHERE coalesce(a.started_at, a.ended_at) >= $1
        GROUP BY 1, 2
        ORDER BY sum(a.tokens_in + a.tokens_out + a.tokens_cache) DESC
        LIMIT {limit}
    """,
    # Event kinds in the window — the cheapest shape of "what happened".
    "events_counts": """
        SELECT e.kind, count(*) AS n
        FROM fleet.events e
        WHERE e.ts >= $1
        GROUP BY 1
        ORDER BY 2 DESC
        LIMIT {limit}
    """,
}

#: The names a pod may ask for, for the error message and the tool description.
QUERY_NAMES: tuple[str, ...] = tuple(QUERIES)


def _since_hours(args: Mapping[str, Any]) -> int:
    raw = args.get("since_hours", DEFAULT_SINCE_HOURS)
    try:
        hours = int(raw)
    except (TypeError, ValueError):
        raise ToolError(f"ledger.query: since_hours must be a number, not {raw!r}") from None
    if hours <= 0:
        raise ToolError("ledger.query: since_hours must be positive")
    return min(hours, MAX_SINCE_HOURS)


async def ledger_query(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Run one named query. Unknown names are refused, never interpolated."""
    name = str(args.get("name") or "").strip()
    if name not in QUERIES:
        raise ToolError(f"ledger.query: unknown query {name!r}; the names are {', '.join(QUERY_NAMES)}")
    hours = _since_hours(args)
    # The window's start is computed here and bound as `$1`, so the SQL string
    # is a constant from the dict above and nothing a pod typed ever reaches the
    # parser. `ROW_LIMIT` is a module int, not an argument, for the same reason.
    since = datetime.now(UTC) - timedelta(hours=hours)
    sql = QUERIES[name].format(limit=ROW_LIMIT)
    async with ctx.store.pool.acquire() as conn:
        rows = await conn.fetch(sql, since)
    out = [{k: _jsonable(v) for k, v in dict(r).items()} for r in rows]
    ctx.note(query=name, rows=len(out))
    return {
        "ok": True,
        "query": name,
        "since_hours": hours,
        "since": since.isoformat(),
        "rows": out,
        "truncated": len(out) >= ROW_LIMIT,
    }


def _jsonable(value: Any) -> Any:
    isoformat = getattr(value, "isoformat", None)
    return isoformat() if callable(isoformat) else value


HANDLERS = {"ledger.query": ledger_query}

__all__ = ["DEFAULT_SINCE_HOURS", "HANDLERS", "MAX_SINCE_HOURS", "QUERIES", "QUERY_NAMES", "ROW_LIMIT"]
