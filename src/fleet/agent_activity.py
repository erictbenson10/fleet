"""Read-only session telemetry for the selected attempt in fleet watch."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from functools import lru_cache
from pathlib import Path
from typing import Any

from fleet.harness.dsh import session_logs, session_records


@lru_cache(maxsize=128)
def _session(path: str, size: int, modified: int) -> dict[str, Any]:
    # Cache by file identity/size/time: unchanged logs need no decompression on refresh.
    if size > 16 * 1024 * 1024:
        raise ValueError("session exceeds preview size limit")
    result: dict[str, Any] = {"id": Path(path).parent.name, "depth": 0, "activity": "Session observed"}
    for record in session_records(Path(path)):
        kind = record.get("type")
        data = record.get("data") or {}
        if not isinstance(data, Mapping):
            continue
        if kind == "session":
            result.update(id=str(record.get("id") or result["id"]), depth=int(record.get("delegationDepth") or 0))
        elif kind == "session/title":
            result["title"] = str(data.get("title") or "")[:160]
        elif kind == "tool/call":
            result["activity"] = "Called " + str(data.get("name") or "tool")[:80]
        elif kind in ("turn/start", "step/start", "reasoning-chunks"):
            result["activity"] = "Working"
        elif kind == "turn/end":
            result["activity"] = "Turn finished"
        elif kind == "assistant/message":
            result["activity"] = "Wrote a response"
    return result


def read_agents(workspace_events: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Inspect only homes recorded by the sentinel for this attempt, including review stages."""
    sessions: list[dict[str, Any]] = []
    seen: set[Path] = set()
    available = False
    incomplete = False
    for event in workspace_events:
        payload = event.get("payload") or {}
        if payload.get("stage") != "workspace" or not payload.get("path"):
            continue
        home = Path(str(payload["path"]) + ".dsh") / "sessions"
        if not home.is_dir():
            continue
        available = True
        paths = session_logs(home)
        incomplete |= len(paths) > 64
        for path in paths[:64]:
            if path in seen:
                continue
            seen.add(path)
            try:
                stat = path.stat()
                sessions.append(dict(_session(str(path), stat.st_size, stat.st_mtime_ns)))
            except Exception:  # noqa: BLE001 - corrupt telemetry cannot fail an attempt detail read
                incomplete = True
    return {"available": available, "sessions": sessions, "incomplete": incomplete}
