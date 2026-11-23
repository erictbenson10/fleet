"""One JSON line per `fleet.events` row, for promtail to ship to Loki (spec §12b).

app VLAN cannot reach Loki directly — fleetd's event shipping goes via a relay or
pinhole (infra-repo) — and a JSONL file promtail can tail is the fleetd-side
half of that. The scrape config itself, the relay, and the infra-repo node
allowlist are **not** implemented here; the labels it must carry are:

    # promtail static config (infra-repo): tail the file at exactly
    # `--events-log PATH` (e.g. /var/log/fleet/events.jsonl) with
    #   app=fleet
    #   node=<fleet node name>
    # and extract per-line labels from the JSON fields:
    #   kind  — the event kind (run.start, attempt.end, budget, …)
    #   model — the attempt's model name (null for daemon-level events)

Format: one compact JSON object per line, with exactly the fields
    ts, run, attempt, kind, model, harness, tier, node, failure_class,
    tokens_in, tokens_out, tokens_cache, ms, outcome
in that order; fields not applicable to a given event kind are null. `ms` is
the attempt's `wall_s` in milliseconds (null until a duration is measured);
`ts` is the event's own `fleet.events.ts`.

Rotation (documented per issue #10): the active file is *exactly* the
configured path, so promtail tails one stable name. When the UTC day changes,
the current file is closed and renamed to `<path>.<YYYY-MM-DD>` — the day it
started — and a fresh `<path>` is opened, so a run across midnight leaves one
file per day. A same-day restart appends to the existing file.

The writer is best-effort by contract: `on_event` never raises into the
ledger. A log write must not slow, block, or break the reconcile loop
(issue #10 acceptance).
"""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import asyncpg

log = logging.getLogger("fleet.eventlog")

#: The attempt row behind an event, enriched into the line. `wall_s` is 0 until
#: a terminal transition measures a duration, which is why `ms` can be null.
_ATTEMPT_SELECT = (
    "SELECT node, harness, model_name, failure_class, tokens_in, "
    "tokens_out, tokens_cache, wall_s, outcome FROM fleet.attempts WHERE id = $1"
)


class EventLog:
    """Appends one JSON line per event to a daily-rotated file.

    `clock` is injectable so a test can simulate a day boundary without
    sleeping; it defaults to `datetime.now(UTC)`.
    """

    def __init__(self, path: str | Path, *, clock: Callable[[], datetime] | None = None) -> None:
        self._path = Path(path)
        self._clock = clock or (lambda: datetime.now(UTC))
        self._file: Any = None
        self._day: date | None = None

    # ----------------------------------------------------------- the callback

    async def on_event(
        self,
        conn: asyncpg.Connection,
        ts: datetime,
        attempt_id: str | None,
        kind: str,
        payload: dict[str, Any],
    ) -> None:
        """One `Store.add_event` → one JSON line. Best-effort: never raises."""
        try:
            fields = await self._fields(conn, ts, attempt_id, kind, payload)
            self._append(fields)
        except Exception:
            log.warning("events-log %s: dropping an event line (best-effort)", self._path, exc_info=True)

    async def _fields(
        self,
        conn: asyncpg.Connection,
        ts: datetime,
        attempt_id: str | None,
        kind: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        fields: dict[str, Any] = {
            "ts": ts.isoformat(),
            "run": None,
            "attempt": attempt_id,
            "kind": kind,
            "model": None,
            "harness": None,
            "tier": None,
            "node": None,
            "failure_class": None,
            "tokens_in": None,
            "tokens_out": None,
            "tokens_cache": None,
            "ms": None,
            "outcome": None,
        }
        if attempt_id is not None:
            # Attempt ids are `<run_id>.<n>`, so the run is derivable without a join.
            fields["run"] = attempt_id.rsplit(".", 1)[0]
            row = await conn.fetchrow(_ATTEMPT_SELECT, attempt_id)
            if row is not None:
                fields["node"] = row["node"]
                fields["harness"] = row["harness"]
                fields["model"] = row["model_name"]
                fields["failure_class"] = row["failure_class"]
                fields["tokens_in"] = row["tokens_in"]
                fields["tokens_out"] = row["tokens_out"]
                fields["tokens_cache"] = row["tokens_cache"]
                fields["ms"] = int(row["wall_s"]) * 1000 if row["wall_s"] else None
                fields["outcome"] = row["outcome"]
                if row["model_name"] is not None:
                    fields["tier"] = await conn.fetchval(
                        "SELECT tier FROM fleet.models WHERE name = $1", row["model_name"]
                    )
        elif payload.get("run"):
            # Daemon-level events (run.start / run.end) carry the run in the payload.
            fields["run"] = payload["run"]
        return fields

    # ------------------------------------------------------------- rotation

    def _ensure_file(self) -> None:
        day = self._clock().date()
        if self._file is not None and self._day != day:
            # The UTC day changed while we ran: close the old file under the
            # day it started, then open the new one at the stable path.
            old_day = self._day
            self._file.close()
            self._file = None
            self._day = None
            with contextlib.suppress(OSError):
                self._path.replace(self._path.with_name(f"{self._path.name}.{old_day:%Y-%m-%d}"))
        if self._file is None:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._file = self._path.open("a", encoding="utf-8")
            self._day = day

    def _append(self, fields: dict[str, Any]) -> None:
        # One `write` + `flush` per line, no awaits inside: concurrent events
        # can reorder but never interleave. The flush is what lets promtail
        # ship a line within its tail interval.
        self._ensure_file()
        self._file.write(json.dumps(fields, separators=(",", ":"), default=str) + "\n")
        self._file.flush()

    def close(self) -> None:
        """Flush and release the open file (daemon shutdown); a no-op if never opened."""
        try:
            if self._file is not None:
                self._file.close()
        finally:
            self._file = None
            self._day = None
