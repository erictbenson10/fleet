"""Reconcile progress, separate from the receipt for a completed tick (#296)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

PROGRESS_KEY = "tick-progress"
PROGRESS_STALE_S = 60
log = logging.getLogger(__name__)


def _timestamp(value: Any) -> datetime | None:
    try:
        stamp = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    return stamp.replace(tzinfo=UTC) if stamp.tzinfo is None else stamp


def active_progress(row: Any, tick: Any) -> dict[str, Any] | None:
    """Describe an unfinished pass; old-process rows cannot overrule a new tick."""
    if not isinstance(row, dict) or row.get("state") not in {"running", "failed", "stopped"}:
        return None
    started, stamp = _timestamp(row.get("started_at")), _timestamp(row.get("ts"))
    completed = _timestamp(tick.get("ts")) if isinstance(tick, dict) else _timestamp(tick)
    if started is None or stamp is None or (completed is not None and started <= completed):
        return None
    age = (datetime.now(UTC) - stamp).total_seconds()
    if age < 0 or not isinstance(row.get("phase"), str):
        return None
    state = "stalled" if age > PROGRESS_STALE_S else row["state"]
    return {
        "state": state, "phase": row["phase"], "item": row.get("item"),
        "age_s": round(age, 3), "started_at": row["started_at"], "node": row.get("node"),
    }


class ReconcileProgress:
    """Only the task executing a pass may advance its progress signal.

    There is no timer: a wedged await or a stuck event loop ages past the same
    60-second freshness limit. Background workers and webhook scans cannot
    make a stalled main scheduler appear healthy.
    """

    def __init__(self, store: Any, node: str):
        self.store, self.node = store, node
        self.owner: asyncio.Task | None = None
        self.row: dict[str, Any] = {}

    async def advance(self, phase: str, item: str | None = None) -> None:
        if self.owner is None or asyncio.current_task() is not self.owner:
            return
        self.row.update(phase=phase, item=item, ts=datetime.now(UTC).isoformat())
        await self.store.kv_set(PROGRESS_KEY, self.row.copy())

    @asynccontextmanager
    async def track(self) -> AsyncIterator[None]:
        if self.owner is not None:
            raise RuntimeError("a reconcile pass is already running")
        self.owner = asyncio.current_task()
        self.row = {"started_at": datetime.now(UTC).isoformat(), "node": self.node, "state": "running"}
        try:
            await self.advance("start")
            yield
        except BaseException as exc:
            self.row["state"] = "stopped" if isinstance(exc, asyncio.CancelledError) else "failed"
            raise
        else:
            self.row["state"] = "idle"
        finally:
            try:
                await self.advance(self.row.get("phase", "start"), self.row.get("item"))
            except Exception:
                # Keep the original failure; the previous progress row will
                # expire naturally if the ledger is unavailable.
                log.exception("could not finish reconcile progress record")
            finally:
                self.owner = None
