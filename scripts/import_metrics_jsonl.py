#!/usr/bin/env python3
"""One-off backfill: `agent-dispatch`'s metrics.jsonl into the fleet ledger (issue #11).

`agent-dispatch`'s `metrics.jsonl` is superseded by `fleet.attempts` (spec 12b);
this imports its history so `fleet.merit` starts with months of 101 runs
instead of none. Each source line (one per legacy dispatch) becomes:

  * one `fleet.runs` row     id = `legacy-<run_id>`         (upserted on id)
  * one `fleet.attempts` row id = `legacy-<run_id>.<attempt>`, harness = `dsh-legacy`
  * one `fleet.events` row   kind = `attempt.end`, payload `{outcome, usage, cost, pr_number}`

Idempotent: rows are keyed on deterministic ids derived from the source
`run_id`, so re-running on the same file (or an overlapping file) is a no-op.
Legacy runs are history, so they are always written closed (`closed_at` = the
line's `ts`) and never compete with the one-open-run-per-issue invariant.

The database URL comes from `FLEET_PG_URL` / the fleet config, as with `fleet`.

Usage:

    uv run python scripts/import_metrics_jsonl.py PATH [--dry-run]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from fleet.config import pg_url
from fleet.db.migrate import migrate
from fleet.model import Outcome, State
from fleet.store import Store

LEGACY_HARNESS = "dsh-legacy"

#: Legacy `outcome` -> (attempts.state, attempts.outcome). Outcomes fleet never
#: used map to the nearest ledger values; the original string is preserved in
#: the `attempt.end` payload. Unknown outcomes default to escalated/error.
_LEGACY_OUTCOME: dict[str, tuple[State, Outcome]] = {
    "pr_opened": (State.PUSHED, Outcome.DONE),
    "approve": (State.DONE, Outcome.DONE),
    "hold": (State.DONE, Outcome.DONE),
    "no_verdict": (State.DONE, Outcome.PARTIAL),
    "scoped": (State.DONE, Outcome.DONE),
    "voided": (State.DONE, Outcome.PARTIAL),
    "declined": (State.DECLINED, Outcome.DECLINED),
    "forbidden_paths": (State.DECLINED, Outcome.DECLINED),
    "no_changes": (State.DONE, Outcome.DONE),
    "no_work": (State.DONE, Outcome.DONE),
    "executor_error": (State.ESCALATED, Outcome.ERROR),
    "model_error": (State.ESCALATED, Outcome.ERROR),
    "opus_unavailable": (State.ESCALATED, Outcome.ERROR),
    "timeout": (State.ESCALATED, Outcome.ERROR),
    "budget_exhausted": (State.ESCALATED, Outcome.INTERRUPTED),
}
_DEFAULT_OUTCOME: tuple[State, Outcome] = (State.ESCALATED, Outcome.ERROR)

#: Legacy `kind` field -> fleet workflow name. Missing kind (early lines) is a fix dispatch.
_LEGACY_WORKFLOW = {"fix": "bugfix", "review": "review"}

INSERT_RUN = """
INSERT INTO fleet.runs (id, repo, issue, workflow, name, state, created_at, closed_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (id) DO UPDATE SET state = EXCLUDED.state, closed_at = EXCLUDED.closed_at
"""

INSERT_ATTEMPT = """
INSERT INTO fleet.attempts
  (id, run_id, n, state, outcome, harness, model_name,
   tokens_in, tokens_out, tokens_cache, wall_s, started_at, ended_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (id) DO NOTHING
"""

INSERT_EVENT = (
    "INSERT INTO fleet.events (attempt_id, ts, kind, payload) "
    "VALUES ($1, $2, 'attempt.end', $3::jsonb)"
)


@dataclass
class _Line:
    """One parsed, ledger-ready metrics.jsonl line."""

    fleet_run_id: str
    fleet_attempt_id: str
    n: int
    repo: str
    issue: int
    workflow: str
    state: State
    outcome: Outcome
    raw_outcome: str
    model: str | None
    tokens_in: int
    tokens_out: int
    tokens_cache: int
    wall_s: int
    ts: datetime
    payload: dict[str, Any]


def _parse_line(raw: str) -> _Line:
    rec = json.loads(raw)
    run_id = str(rec["run_id"])
    raw_outcome = str(rec.get("outcome") or "unknown")
    state, outcome = _LEGACY_OUTCOME.get(raw_outcome, _DEFAULT_OUTCOME)
    workflow = _LEGACY_WORKFLOW.get(str(rec.get("kind") or "fix"), "bugfix")
    usage = rec.get("usage")
    if not isinstance(usage, dict):
        usage = {}
    model = rec.get("model")
    # Review lines carry `pr_number` instead of `issue`; the ledger key is one integer.
    issue = int(rec.get("issue") or rec.get("pr_number") or 0)
    return _Line(
        fleet_run_id=f"legacy-{run_id}",
        fleet_attempt_id=f"legacy-{run_id}.{int(rec.get('attempt') or 1)}",
        n=int(rec.get("attempt") or 1),
        repo=str(rec["repo"]),
        issue=issue,
        workflow=workflow,
        state=state,
        outcome=outcome,
        raw_outcome=raw_outcome,
        model=str(model) if model is not None else None,
        tokens_in=int(usage.get("input_tokens") or 0),
        tokens_out=int(usage.get("output_tokens") or 0),
        tokens_cache=int(
            usage.get("cache_read_input_tokens") or usage.get("cache_creation_input_tokens") or 0
        ),
        wall_s=round(float(rec.get("duration_s") or 0)),
        ts=datetime.fromisoformat(str(rec["ts"])),
        payload={
            "outcome": raw_outcome,
            "usage": usage,
            "cost": rec.get("cost"),
            "pr_number": rec.get("pr_number"),
        },
    )


@dataclass
class Summary:
    lines: int = 0
    imported: int = 0
    skipped: int = 0  # already present (idempotent re-run)
    invalid: int = 0


async def import_file(path: Path, store: Store | None = None, *, dry_run: bool = False) -> Summary:
    """Import one metrics.jsonl. `dry_run` prints the plan and writes nothing."""
    summary = Summary()
    lines: list[_Line] = []
    for lineno, raw in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), start=1):
        raw = raw.strip()
        if not raw:
            continue
        summary.lines += 1
        try:
            lines.append(_parse_line(raw))
        except (ValueError, KeyError, TypeError) as exc:
            summary.invalid += 1
            print(f"  line {lineno}: skipped ({exc})", file=sys.stderr)

    if dry_run:
        summary.imported = len(lines)
        for ln in lines:
            print(
                f"  {ln.fleet_run_id} ({ln.repo}#{ln.issue} attempt {ln.n}, "
                f"{ln.raw_outcome!r}, {ln.model!r}) -> run + attempt + attempt.end event"
            )
        print(
            f"dry run: would import {len(lines)} line(s) as "
            f"{len({ln.fleet_run_id for ln in lines})} run(s), {len(lines)} attempt(s), "
            f"{len(lines)} event(s); nothing written"
        )
        return summary

    if store is None:
        raise TypeError("import_file() needs a Store unless dry_run=True")

    async with store.transaction() as conn:
        for ln in lines:
            if await conn.fetchval("SELECT 1 FROM fleet.attempts WHERE id = $1", ln.fleet_attempt_id):
                summary.skipped += 1
                continue
            await conn.execute(
                INSERT_RUN,
                ln.fleet_run_id,
                ln.repo,
                ln.issue,
                ln.workflow,
                f"issue-{ln.issue}",
                str(ln.state),
                ln.ts,
                ln.ts,  # closed_at: history is over; keeps the open-run-per-issue index quiet
            )
            await conn.execute(
                INSERT_ATTEMPT,
                ln.fleet_attempt_id,
                ln.fleet_run_id,
                ln.n,
                str(ln.state),
                str(ln.outcome),
                LEGACY_HARNESS,
                ln.model,
                ln.tokens_in,
                ln.tokens_out,
                ln.tokens_cache,
                ln.wall_s,
                ln.ts,
                ln.ts,  # started_at: only the completion time is recorded
            )
            await conn.execute(INSERT_EVENT, ln.fleet_attempt_id, ln.ts, json.dumps(ln.payload))
            summary.imported += 1
    return summary


async def _run(path: Path, *, dry_run: bool) -> int:
    store: Store | None = None
    try:
        if not dry_run:
            url = pg_url()
            await migrate(url)
            store = await Store.connect(url)
        summary = await import_file(path, store, dry_run=dry_run)
    finally:
        if store is not None:
            await store.close()
    print(
        f"{'dry run: ' if dry_run else ''}{summary.imported} imported, "
        f"{summary.skipped} skipped (already present), {summary.invalid} invalid "
        f"of {summary.lines} line(s)"
    )
    if summary.lines == 0 or (summary.imported == 0 and summary.skipped == 0):
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="import_metrics_jsonl",
        description="Backfill agent-dispatch's metrics.jsonl into the fleet ledger.",
    )
    parser.add_argument("path", help="path to a metrics.jsonl file")
    parser.add_argument("--dry-run", action="store_true", help="print what would be imported; write nothing")
    args = parser.parse_args(argv)
    path = Path(args.path)
    if not path.is_file():
        print(f"error: no such file: {path}", file=sys.stderr)
        return 2
    return asyncio.run(_run(path, dry_run=args.dry_run))


if __name__ == "__main__":
    sys.exit(main())
