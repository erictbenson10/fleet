"""A very small Loki client — enough for `loki.query` and the `logsweep` originator.

Loki lives on services VLAN (`10.0.2.12:3100`) and the fleet CT is on app VLAN, so in
production this talks to a socat relay (`deploy/fleet-loki-relay.service`) exactly
as the Gitea traffic does. That is the whole reason `LokiUnreachable` exists as a
named error: "the relay is not installed yet" is the *normal* state of this code
path on a fresh node, and callers are expected to degrade rather than raise.

Two caps are enforced here rather than by every caller: a line count and a byte
budget. A `query_range` that would return 40 MB of dagster tracebacks truncates
and says so (`truncated`), because the alternative — a pod's tool result or an
originator's memory blowing up on a bad LogQL — is worse than an incomplete answer.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

import httpx

log = logging.getLogger("fleet.loki")

#: Hard ceiling on lines any single query may return, whatever the caller asks for.
MAX_LIMIT = 2000
#: Hard ceiling on the bytes of log text a single query may return (2 MB).
MAX_BYTES = 2_000_000
#: Default wall clock for one Loki HTTP call.
DEFAULT_TIMEOUT_S = 30.0


class LokiUnreachable(Exception):
    """Loki could not be reached or answered with an error.

    Deliberately *not* a subclass of anything fleet retries: callers either
    degrade (the originator files nothing) or surface it as a tool error.
    """


@dataclass(frozen=True)
class LokiEntry:
    """One log line, with the stream labels it arrived under."""

    ts: datetime
    line: str
    labels: Mapping[str, str] = field(default_factory=dict)

    @property
    def unit(self) -> str:
        """The systemd unit, the label `logsweep` routes on."""
        return self.labels.get("unit", "") or self.labels.get("service_name", "")

    def as_dict(self) -> dict[str, Any]:
        return {"ts": self.ts.isoformat(), "line": self.line, "labels": dict(self.labels)}


@dataclass(frozen=True)
class LokiResult:
    """What a `query_range` returned, plus whether a cap cut it short."""

    entries: list[LokiEntry]
    truncated: bool = False
    bytes_read: int = 0

    def __len__(self) -> int:
        return len(self.entries)

    def __iter__(self) -> Any:
        return iter(self.entries)


class LokiLike(Protocol):
    """The slice of the client the tool and the originator use (so both fake it)."""

    async def query_range(
        self,
        query: str,
        *,
        start: datetime,
        end: datetime,
        limit: int = 1000,
        max_bytes: int = MAX_BYTES,
    ) -> LokiResult: ...


def _ns(moment: datetime) -> str:
    """Loki wants nanoseconds since the epoch, as a string."""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return str(int(moment.timestamp() * 1_000_000_000))


def _entries_from_streams(payload: Any) -> list[LokiEntry]:
    """Flatten Loki's `{data: {result: [{stream, values}]}}` into entries."""
    data = (payload or {}).get("data") or {}
    out: list[LokiEntry] = []
    for stream in data.get("result") or []:
        labels = {str(k): str(v) for k, v in (stream.get("stream") or {}).items()}
        for pair in stream.get("values") or []:
            if len(pair) < 2:
                continue
            try:
                ts = datetime.fromtimestamp(int(pair[0]) / 1_000_000_000, tz=UTC)
            except (TypeError, ValueError):
                continue
            out.append(LokiEntry(ts=ts, line=str(pair[1]), labels=labels))
    return out


def _cap(entries: Iterable[LokiEntry], *, limit: int, max_bytes: int) -> LokiResult:
    """Newest first, then cut at whichever cap bites first."""
    ordered = sorted(entries, key=lambda e: e.ts, reverse=True)
    kept: list[LokiEntry] = []
    used = 0
    truncated = False
    for entry in ordered:
        if len(kept) >= limit:
            truncated = True
            break
        size = len(entry.line.encode("utf-8", "replace"))
        if used + size > max_bytes and kept:
            truncated = True
            break
        kept.append(entry)
        used += size
    return LokiResult(entries=kept, truncated=truncated, bytes_read=used)


class LokiClient:
    """`query_range` against one Loki, with the caps applied on the way out."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s
        self._client = client
        self._owned = client is None

    def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout_s)
        return self._client

    async def query_range(
        self,
        query: str,
        *,
        start: datetime,
        end: datetime,
        limit: int = 1000,
        max_bytes: int = MAX_BYTES,
    ) -> LokiResult:
        """Run a LogQL range query. Raises `LokiUnreachable` for anything but a 2xx."""
        limit = max(1, min(int(limit), MAX_LIMIT))
        max_bytes = max(1, min(int(max_bytes), MAX_BYTES))
        params = {
            "query": query,
            "start": _ns(start),
            "end": _ns(end),
            "limit": str(limit),
            "direction": "backward",
        }
        url = f"{self.base_url}/loki/api/v1/query_range"
        try:
            resp = await self._http().get(url, params=params)
        except httpx.HTTPError as exc:
            raise LokiUnreachable(f"{self.base_url}: {type(exc).__name__}: {exc}") from exc
        if resp.status_code >= 300:
            raise LokiUnreachable(f"{self.base_url}: HTTP {resp.status_code}: {resp.text[:200]}")
        try:
            payload = resp.json()
        except (json.JSONDecodeError, ValueError) as exc:
            raise LokiUnreachable(f"{self.base_url}: non-JSON answer: {exc}") from exc
        return _cap(_entries_from_streams(payload), limit=limit, max_bytes=max_bytes)

    async def aclose(self) -> None:
        if self._owned and self._client is not None:
            await self._client.aclose()
            self._client = None


class FakeLoki:
    """In-memory Loki for tests: seeded entries in, capped entries out.

    It does **not** evaluate LogQL — that is Loki's job and mocking it would test
    a fiction. It records every query it was asked so a test can assert on the
    query text, and filters only on the time window, which is the part the
    callers actually compute.
    """

    def __init__(self, entries: Sequence[LokiEntry] = ()) -> None:
        self.entries: list[LokiEntry] = list(entries)
        self.queries: list[dict[str, Any]] = []
        self._fail: BaseException | None = None

    # -- test helpers -------------------------------------------------------

    def seed(self, ts: datetime, line: str, **labels: str) -> LokiEntry:
        entry = LokiEntry(ts=ts, line=line, labels=labels)
        self.entries.append(entry)
        return entry

    def fail(self, exc: BaseException | None = None) -> None:
        """Make the next query behave like an unreachable Loki."""
        self._fail = exc or LokiUnreachable("fake: connection refused")

    def heal(self) -> None:
        self._fail = None

    # -- the surface --------------------------------------------------------

    async def query_range(
        self,
        query: str,
        *,
        start: datetime,
        end: datetime,
        limit: int = 1000,
        max_bytes: int = MAX_BYTES,
    ) -> LokiResult:
        self.queries.append({"query": query, "start": start, "end": end, "limit": limit, "max_bytes": max_bytes})
        if self._fail is not None:
            raise self._fail
        limit = max(1, min(int(limit), MAX_LIMIT))
        window = [e for e in self.entries if start <= e.ts <= end]
        return _cap(window, limit=limit, max_bytes=min(int(max_bytes), MAX_BYTES))


__all__ = [
    "DEFAULT_TIMEOUT_S",
    "MAX_BYTES",
    "MAX_LIMIT",
    "FakeLoki",
    "LokiClient",
    "LokiEntry",
    "LokiLike",
    "LokiResult",
    "LokiUnreachable",
]
