"""The ledger. This is the only module in fleet that contains SQL.

Design rules held here:

* Every state change writes an event **in the same transaction** as the change,
  so the ledger can never disagree with the timeline.
* `runs.state` is denormalized from the latest attempt so listing is one query.
* Conflicts that the schema is designed to produce (two open runs on an issue,
  two active attempts on a branch) surface as typed exceptions, not as raw
  asyncpg errors leaking into the reconcile loop.

Callers compose atomically with `async with store.transaction(): ...`; every
method inside that block joins the open transaction (a `ContextVar` carries the
connection, so no method needs a `conn=` parameter).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import re
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
from pydantic import BaseModel

from fleet.config import charged_tokens
from fleet.crew_message_store import CrewMessageStore
from fleet.db import clean_nul, redacted
from fleet.model import (
    TERMINAL_STATES,
    Attempt,
    Event,
    EventKind,
    FailureClass,
    ModelRef,
    Outcome,
    Policy,
    Question,
    Route,
    Run,
    State,
    activity_phrase,
    run_ref,
    slugify,
    subject_ref,
)
from fleet.paid_store import PaidStore
from fleet.questions import question_metadata
from fleet.scheduling import PRIORITY_FALLBACK_RANK, PRIORITY_LABEL_RANK, priority_label_rank

log = logging.getLogger("fleet.store")

#: Event kinds that mean the pod behind an attempt actually got somewhere. Used
#: to reset the lease-expiry counter: a retry after real work is a retry, a
#: retry after nothing is a loop.
PROGRESS_EVENT_KINDS = (
    EventKind.TOOL_CALL,
    EventKind.EVIDENCE,
    EventKind.PUSH,
    EventKind.CI,
    EventKind.VERDICT,
    EventKind.MERGE,
    EventKind.ATTEMPT_END,
)

_tx_conn: ContextVar[asyncpg.Connection | None] = ContextVar("fleet_tx_conn", default=None)

RUN_COLS = (
    "id, repo, issue, workflow, name, route_id, state, overrides, created_at, closed_at, "
    "parent_run_id, task_id, subject, batch_id"
)
ATTEMPT_COLS = (
    "id, run_id, n, state, failure_class, outcome, reason, node, branch, harness, "
    "model_name, model_endpoint, ctx_reserve, prompt_version, effort, area, session_log, lease_expires, policy, "
    "tokens_in, tokens_out, tokens_cache, wall_s, started_at, ended_at"
)
ROUTE_COLS = (
    "id, repo, issue, labels_seen, workflow, change_class, risk, owner, "
    "required_evidence, decided_by, created_at"
)
MODEL_COLS = "name, group_name, endpoint, tier, ctx_tokens, caps, probe_ok, probed_at"
EVENT_COLS = "id, attempt_id, ts, kind, payload"
#: WP3 addition (§6a): `fleet.claims`. Reads join runs, so they need the `c.` alias.
CLAIM_FIELDS = "id, attempt_id, repo, path_glob, note, contested, created_at, released_at"
CLAIM_COLS = ", ".join(f"c.{f}" for f in CLAIM_FIELDS.split(", "))

#: The attempt states that mean "finished". `stats_for_watch()` and
#: `graph_snapshot()` both draw the *live* fleet, so both exclude these —
#: except an attempt that still has an open question, which stays on the
#: graph so the pod remains visible and answerable.
FINISHED_STATES: tuple[str, ...] = ("done", "parked", "declined", "escalated", "merged")

#: `reason` is a human-readable line, not a log dump.
REASON_MAX = 500

#: The kv row the reconcile loop stamps once per tick (`{"ts": …, "node": …}`).
#: It records completed passes; fleet.progress also records in-flight progress.
#: The completion key is defined here — once — and
#: imported by everything that writes or reads it (`Reconcile.tick`,
#: `api.healthz`, `PgClient.healthz`, `fleet demo --seed`). Two spellings of
#: this key means `fleet status --pg` reports a live daemon as down.
TICK_KEY = "tick"
#: The daemon's last tick error: written by `run_forever` when a tick raises,
#: cleared by the next successful tick (#109). Readers judge it by age — a row
#: older than :data:`TICK_ERROR_STALE_S` is a dead daemon's last words, not a
#: live degradation, and must not keep the panel red.
TICK_ERROR_KEY = "tick-error"
TICK_ERROR_STALE_S = 60


def fresh_tick_error(row: Any) -> dict[str, Any] | None:
    """The `tick-error` kv row if it is still a live signal, else `None`.

    Readers (`fleet status` over `--pg` and over HTTP, `/api/status`) share the
    judgement here so a row older than :data:`TICK_ERROR_STALE_S` — the dead
    daemon's last words — never keeps the panel degraded.
    """
    if not isinstance(row, dict) or not row.get("ts"):
        return None
    try:
        ts = datetime.fromisoformat(str(row["ts"]))
    except ValueError:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    age = (datetime.now(UTC) - ts).total_seconds()
    return dict(row) if 0 <= age <= TICK_ERROR_STALE_S else None

#: The kv row the reconcile loop stamps with its last `TickReport`
#: (`{"routed": …, "runs_created": …, "unworked": …, …}`). `fleet status` and
#: `/api/status` merge it in as `last_tick`, so the unworked backlog count
#: (#235) reaches the operator without a second query the store cannot answer:
#: the trigger labels live in config, not in the ledger.
TICK_REPORT_KEY = "tick-report"

#: The kv row the reconcile loop stamps once per tick with the admission
#: verdict (`{"ts": …, "withheld": N, "reason": …, "reasons": {…: n},
#: "streak": …}`). Before #176 a fully-withheld fleet — queued work, zero
#: admitted — said nothing at all: the reason lived only in one debug line per
#: attempt per tick, and `fleet watch` read `up · 0/min` for 33 h. `streak`
#: counts consecutive fully-withheld ticks (queued > 0, admitted == 0); the TUI
#: header chip and the `fleet status` line wait for it to outlive two ticks.
#: `stats_for_watch` exposes the row as `admission`.
ADMISSION_KEY = "admission"
#: kv key the reconcile loop refreshes each tick with the merged automations
#: table (config + clock + overrides), so `fleet watch` can draw its one-line
#: strip without the panel process having to read config.yaml.
AUTOMATIONS_KEY = "automations.panel"

#: Last workdir measurement (`{"ts", "used_bytes", "trees"}`), written by the
#: workspace sweep so `fleet status` can show workdir usage without re-walking
#: the trees on every poll (cornerstone/fleet#177).
WORKDIR_USAGE_KEY = "workdir_usage"

#: kv key prefixes for the base-branch merge gate (#200). One `base_red:` row
#: per repo/branch that is currently withholding merges, one `base_watch:` row
#: per merge whose master push run has not reported yet.
BASE_RED_PREFIX = "base_red:"
BASE_WATCH_PREFIX = "base_watch:"


def base_red_key(repo: str, branch: str) -> str:
    """kv key for "this repo's branch is red"."""
    return f"{BASE_RED_PREFIX}{repo}:{branch}"


def base_watch_key(repo: str, branch: str, sha: str) -> str:
    """kv key for "watch this branch's push run for this merge commit"."""
    return f"{BASE_WATCH_PREFIX}{repo}:{branch}:{sha}"


#: `by` on the answer event the reconcile loop writes to close a timed-out
#: question. It is bookkeeping, not a decision — `Sentinel._answer_for` refuses
#: to deliver it to a pod, and `answer_question` lets a real answer supersede
#: it. It lives here rather than in `sentinel` so the store can recognise it
#: without importing the module that imports the store.
TTL_ANSWER_BY = "fleet:ttl"


class StoreError(RuntimeError):
    """Base for ledger-level errors."""


class ConflictError(StoreError):
    """A uniqueness invariant in the schema refused the write."""


class RunConflict(ConflictError):
    """There is already an open run for this (repo, issue)."""


class BranchConflict(ConflictError):
    """Another attempt is already active on this branch."""


class AlreadyAnswered(ConflictError):
    """The question already has an answer; a second one is not an update.

    It carries the standing answer because every caller needs to *show* it —
    the API returns it in the 409 body and the CLI prints it — and re-reading
    the ledger to find out what the first answer was would race with this one.
    """

    def __init__(self, qid: str, answer: str, by: str, ts: Any = None) -> None:
        self.qid = qid
        self.answer = answer
        self.by = by
        self.ts = ts
        when = f" at {ts}" if ts else ""
        super().__init__(f"{qid} was already answered by {by}{when}: {answer}")


class QuestionArchived(ConflictError):
    """An archived question is history, not an instruction a pod can receive."""

    def __init__(self, qid: str, reason: str) -> None:
        self.qid = qid
        self.reason = reason
        super().__init__(f"{qid} is archived: {reason}")


def _dumps(value: Any) -> str:
    # The write boundary for every jsonb column: Postgres's jsonb input rejects
    # the `\u0000` escape json.dumps produces for a NUL byte (#375), so NULs
    # become the visible marker before the cast, not an error on the tick.
    return json.dumps(clean_nul(value), default=str)


def prs_from_rows(rows: Sequence[Any]) -> dict[tuple[str, int], dict[str, Any]]:
    """PRs assembled from `push`/`ci`/`merge` event rows (`attempt_id, kind, payload`).

    `push` carries the number (the sentinel also writes a push with only a
    sha), the newest `ci` for that number carries the checks, `merge` closes it.
    Public because the `fleet graph` runs view (§12c) assembles PRs from
    `list_run_events` rows with the same rules.
    """
    prs: dict[tuple[str, int], dict[str, Any]] = {}
    merged_prs: set[int] = set()
    merged_attempts: set[str] = set()
    for row in rows:
        payload = _loads(row["payload"]) or {}
        number = payload.get("pr")
        if row["kind"] == "merge":
            if isinstance(number, int):
                merged_prs.add(number)
            else:
                merged_attempts.add(row["attempt_id"])
            continue
        if not isinstance(number, int):
            continue  # a push with only {"sha", "branch"} names no PR
        entry = prs.setdefault(
            (row["attempt_id"], number),
            {
                "attempt_id": row["attempt_id"],
                "pr": number,
                "url": None,
                "ci_status": None,
                "ci_green": 0,
                "ci_total": 0,
                "merged": False,
            },
        )
        if row["kind"] == "push":
            entry["url"] = payload.get("url") or entry["url"]
            continue
        contexts = payload.get("contexts") or {}
        entry["ci_status"] = payload.get("status")
        entry["ci_total"] = len(contexts) if contexts else int(payload.get("checks") or 0)
        entry["ci_green"] = sum(1 for v in contexts.values() if str(v) == "success")
    for (attempt_id, number), entry in prs.items():
        entry["merged"] = number in merged_prs or attempt_id in merged_attempts
    return prs


def _loads(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, str | bytes | bytearray):
        return json.loads(value)
    return value


def _truncate(text: str | None, limit: int = REASON_MAX) -> str | None:
    """Cap a human-readable text column value; a NUL becomes the marker first.

    `text` columns reject a raw NUL byte the way jsonb rejects its escape
    (#375), so the column's write boundary strips it before counting the
    (longer) replacement against `limit`.
    """
    if text is None:
        return None
    text = clean_nul(str(text))
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _state(value: Any) -> State:
    return value if isinstance(value, State) else State(str(value))


def _iso(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else value


# ---------------------------------------------------------------- waiting rows
#
# The urgency of a waiting row, computed once here so every consumer — the
# TUI, `fleet status`, `fleet held --json`, the digest, a notifier — agrees
# instead of re-deriving it in a renderer. Two inputs: the kind of blocker,
# which dominates (a row a human blocks on beats a row whose work is waiting
# to land, which beats everything else), and the issue's `priority:*` label
# from `routes.labels_seen`, which breaks ties within a kind.

#: Kind of blocker -> rank, highest first.
TIER_RANK: dict[str, int] = {"blocking": 2, "landable": 1, "informational": 0}


def waiting_priority(tier: str, labels: Any) -> int:
    """A waiting row's priority, 0-11, higher is more urgent.

    `tier` is the kind of blocker (:data:`TIER_RANK`); `labels` the issue's
    `routes.labels_seen` (see :func:`priority_label_rank`). The two signals
    the waiting panel used to throw away, baked into one number every consumer
    sorts by.
    """
    return 4 * TIER_RANK.get(str(tier), 0) + priority_label_rank(labels)


#: `fleet.schedules` columns, in `Schedule` field order.
SCHEDULE_COLS = "name, last_fired_at, next_fire_at, last_status, last_detail, fired_count"

#: `fleet.origins` columns, in `Origin` field order.
ORIGIN_COLS = "originator, key, repo, issue, created_at, last_seen_at, seen_count"


class Schedule(BaseModel):
    """One row of `fleet.schedules` — an automation's clock (docs/AUTOMATIONS.md §2.2)."""

    name: str
    last_fired_at: datetime | None = None
    next_fire_at: datetime | None = None
    last_status: str | None = None
    last_detail: str | None = None
    fired_count: int = 0


class Origin(BaseModel):
    """One row of `fleet.origins` — the dedup ledger keyed `(originator, key)`."""

    originator: str
    key: str
    repo: str
    issue: int
    created_at: datetime | None = None
    last_seen_at: datetime | None = None
    seen_count: int = 1


class Store(CrewMessageStore, PaidStore):
    """Async ledger over the five `fleet.*` tables."""

    def __init__(self, pool: asyncpg.Pool, *, node: str = "fleet-1", on_event: Any | None = None) -> None:
        self.pool = pool
        self.node = node
        #: Optional best-effort telemetry hook,
        #: `async (conn, ts, attempt_id, kind, payload) -> None`, fired once per
        #: `add_event` after the insert (issue #10: the `fleetd --events-log`
        #: JSONL writer). Never called when None, so omitting it changes nothing.
        self.on_event = on_event

    # ---------------------------------------------------------------- lifecycle

    @classmethod
    async def connect(cls, pg_url: str, *, node: str = "fleet-1", min_size: int = 1, max_size: int = 10) -> Store:
        pool = await asyncpg.create_pool(pg_url, min_size=min_size, max_size=max_size)
        # Say which ledger this is, every time. A pytest session pointed at the
        # production database truncated `fleet.models` and idled the fleet
        # (cornerstone/fleet#74) without a single log line naming the database.
        log.info("store connected to %s as node %s", redacted(pg_url), node)
        return cls(pool, node=node)

    async def close(self) -> None:
        await self.pool.close()

    async def __aenter__(self) -> Store:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    @contextlib.asynccontextmanager
    async def _conn(self) -> AsyncIterator[asyncpg.Connection]:
        existing = _tx_conn.get()
        if existing is not None:
            yield existing
            return
        async with self.pool.acquire() as conn:
            yield conn

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[asyncpg.Connection]:
        """Run several ledger writes atomically. Nested use joins the outer transaction."""
        existing = _tx_conn.get()
        if existing is not None:
            yield existing
            return
        async with self.pool.acquire() as conn, conn.transaction():
            token = _tx_conn.set(conn)
            try:
                yield conn
            finally:
                _tx_conn.reset(token)

    @contextlib.asynccontextmanager
    async def session_lock(self, key: str):
        """Serialize an external write while its individual checkpoints commit.

        Contenders release their pool connection while waiting, so they cannot
        starve the lock holder's checkpoint queries. Process death releases it.
        """
        while True:
            async with self.pool.acquire() as conn:
                acquired = await conn.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key)
                if acquired:
                    try:
                        yield
                    finally:
                        if not conn.is_closed():
                            await conn.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
                    return
            await asyncio.sleep(0.05)

    # ------------------------------------------------------ meeting workflows

    @contextlib.asynccontextmanager
    async def meeting_lock(self):
        """One operational worker; session lock disappears immediately on crash.

        No long transaction: each checkpoint commits independently. Model/STT
        calls do not block the code-workflow reconcile loop or hold row locks.
        """
        async with self.pool.acquire() as conn:
            acquired = await conn.fetchval("SELECT pg_try_advisory_lock(8300, 1)")
            try:
                yield acquired
            finally:
                if acquired and not conn.is_closed():
                    await conn.execute("SELECT pg_advisory_unlock(8300, 1)")

    async def enqueue_meeting(self, meeting_id: str, request: dict) -> dict:
        async with self.transaction() as conn:
            inserted = await conn.fetchval(
                "INSERT INTO fleet.meetings (id, request) VALUES ($1, $2::jsonb) "
                "ON CONFLICT (id) DO NOTHING RETURNING id", meeting_id, _dumps(request),
            )
            if inserted:
                await self.add_event(None, "meeting.queued", {"meeting_id": meeting_id})
            row = await conn.fetchrow("SELECT * FROM fleet.meetings WHERE id=$1", meeting_id)
            return self._meeting(row)

    @staticmethod
    def _meeting(row) -> dict:
        result = dict(row)
        for key in ("request", "data"):
            result[key] = _loads(result[key])
        return result

    async def list_meetings(self) -> list[dict]:
        async with self._conn() as conn:
            rows = await conn.fetch("SELECT * FROM fleet.meetings ORDER BY created_at DESC LIMIT 100")
            return [self._meeting(row) for row in rows]

    async def next_meeting(self) -> dict | None:
        # Caller must hold meeting_lock. Running means a previous worker died
        # before its checkpoint, so repeat only that stage.
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM fleet.meetings WHERE status IN ('queued','running','retry') "
                "AND available_at <= now() ORDER BY available_at, created_at LIMIT 1"
            )
            return self._meeting(row) if row else None

    async def checkpoint_meeting(
        self, meeting_id: str, stage: str, data: dict, *, status: str = "queued",
        failures: int = 0, error: str | None = None, delay: int = 0,
        canonical_meeting_id: str | None = None,
    ) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                "UPDATE fleet.meetings SET stage=$2, data=$3::jsonb, status=$4, failures=$5, "
                "error=$6, available_at=now()+make_interval(secs=>$7), updated_at=now(), "
                "canonical_meeting_id=COALESCE($8, canonical_meeting_id) WHERE id=$1",
                meeting_id, stage, _dumps(data), status, failures, clean_nul(error), delay, canonical_meeting_id,
            )
            await self.add_event(None, "meeting." + status, {
                "meeting_id": meeting_id, "stage": stage, "failures": failures, "error": error,
            })

    async def claim_meeting_content(self, room_token: str, content_sha256: str, meeting_id: str) -> str:
        """Atomically claim (room, content) for a meeting; return the owner's id.

        Content identity is resolved where the bytes are already fetched — before
        transcription. The claim is durable: a crash leaves it, and the owner
        re-claims its own slot when the stage replays. A meeting that finds
        another owner must not process the content again. Scope is per room, so
        identical bytes in a different room keep their own slot and results.
        """
        async with self.transaction() as conn:
            await conn.execute(
                "INSERT INTO fleet.meeting_content (room_token, content_sha256, meeting_id) "
                "VALUES ($1, $2, $3) ON CONFLICT (room_token, content_sha256) DO NOTHING",
                room_token, content_sha256, meeting_id,
            )
            owner = await conn.fetchval(
                "SELECT meeting_id FROM fleet.meeting_content WHERE room_token=$1 AND content_sha256=$2",
                room_token, content_sha256,
            )
            await conn.execute(
                "UPDATE fleet.meetings SET content_sha256=$2, updated_at=now() "
                "WHERE id=$1 AND content_sha256 IS DISTINCT FROM $2",
                meeting_id, content_sha256,
            )
            return owner

    async def retry_meeting(self, meeting_id: str) -> bool:
        async with self.transaction() as conn:
            row = await conn.fetchval(
                "UPDATE fleet.meetings SET status='queued', failures=0, error=NULL, "
                "available_at=now(), updated_at=now() WHERE id=$1 AND status IN ('retry','parked') RETURNING id",
                meeting_id,
            )
            if row:
                await self.add_event(None, "meeting.requeued", {"meeting_id": meeting_id})
            return bool(row)

    # ------------------------------------------------------------------- events

    async def add_event(
        self, attempt_id: str | None, kind: EventKind | str, payload: Mapping[str, Any] | None = None
    ) -> int:
        """Append one event. `attempt_id` is None for daemon-level events."""
        data = dict(payload or {})
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "INSERT INTO fleet.events (attempt_id, kind, payload) VALUES ($1, $2, $3::jsonb) RETURNING id, ts",
                attempt_id,
                str(kind),
                _dumps(data),
            )
            if self.on_event is not None:
                # Best-effort telemetry hook (issue #10): a writer failure must
                # never break, block, or roll back the ledger write itself.
                with contextlib.suppress(Exception):
                    await self.on_event(conn, row["ts"], attempt_id, str(kind), data)
        return row["id"]

    async def list_events(
        self,
        attempt_id: str | None = None,
        kind: EventKind | str | Sequence[str] | None = None,
        since: datetime | None = None,
        limit: int | None = 100,
    ) -> list[Event]:
        """Newest first. `kind` may be one kind or a sequence of kinds."""
        where: list[str] = []
        args: list[Any] = []
        if attempt_id is not None:
            args.append(attempt_id)
            where.append(f"attempt_id = ${len(args)}")
        if kind is not None:
            kinds = [str(kind)] if isinstance(kind, str | EventKind) else [str(k) for k in kind]
            args.append(kinds)
            where.append(f"kind = ANY(${len(args)})")
        if since is not None:
            args.append(since)
            where.append(f"ts >= ${len(args)}")
        args.append(limit)
        clause = f"WHERE {' AND '.join(where)}" if where else ""
        sql = f"SELECT {EVENT_COLS} FROM fleet.events {clause} ORDER BY id DESC LIMIT ${len(args)}"
        async with self._conn() as conn:
            rows = await conn.fetch(sql, *args)
        return [self._event(r) for r in rows]

    async def run_commit_paths(self, run_id: str) -> list[str]:
        async with self._conn() as conn:
            rows = await conn.fetch("""
                SELECT DISTINCT path.value AS path
                FROM fleet.events e
                JOIN fleet.attempts a ON a.id = e.attempt_id
                CROSS JOIN LATERAL jsonb_array_elements_text(
                    CASE WHEN jsonb_typeof(e.payload->'paths') = 'array'
                         THEN e.payload->'paths' ELSE '[]'::jsonb END
                ) AS path(value)
                WHERE a.run_id = $1 AND e.kind = 'tool.call'
                  AND e.payload->>'tool' = 'git.commit'
                  AND e.payload->'ok' = 'true'::jsonb
                ORDER BY path.value
            """, run_id)
        return [row["path"] for row in rows]

    async def list_recent_lessons(self, area: str, repo: str, limit: int = 5) -> list[Event]:
        """Newest first: the last `limit` `lesson` events for one area of one repo.

        The sentinel writes one `lesson` event per attempt that ended with a
        harness summary (spec §13b) and reads this back to feed prior attempts'
        learnings into the next attempt's context pack. `repo` is part of the
        key because an area name is not unique across repos.
        """
        sql = """
            SELECT e.id, e.attempt_id, e.ts, e.kind, e.payload
            FROM fleet.events e
            JOIN fleet.attempts a ON a.id = e.attempt_id
            JOIN fleet.runs r ON r.id = a.run_id
            WHERE e.kind = 'lesson'
              AND e.payload->>'area' = $1
              AND r.repo = $2
            ORDER BY e.id DESC
            LIMIT $3
        """
        async with self._conn() as conn:
            rows = await conn.fetch(sql, area, repo, limit)
        return [self._event(r) for r in rows]

    @staticmethod
    def _event(row: asyncpg.Record) -> Event:
        return Event(
            id=row["id"],
            attempt_id=row["attempt_id"],
            ts=row["ts"],
            kind=row["kind"],
            payload=_loads(row["payload"]) or {},
        )

    # --------------------------------------------------------------------- runs

    async def new_run_id(self, tries: int = 64) -> str:
        """A free 4-hex run id. Collisions are expected at this width; regenerate."""
        async with self._conn() as conn:
            for _ in range(tries):
                candidate = f"{random.randrange(0x10000):04x}"
                taken = await conn.fetchval("SELECT 1 FROM fleet.runs WHERE id = $1", candidate)
                if not taken:
                    return candidate
        raise StoreError("could not allocate a free 4-hex run id")

    async def create_run(
        self,
        repo: str,
        issue: int | None,
        workflow: str,
        *,
        name: str | None = None,
        title: str | None = None,
        route_id: int | None = None,
        state: State | str = State.QUEUED,
        run_id: str | None = None,
        overrides: Mapping[str, Any] | None = None,
        parent_run_id: str | None = None,
        task_id: str | None = None,
        subject: Mapping[str, Any] | None = None,
        batch_id: str | None = None,
    ) -> Run:
        """Open a run. Raises `RunConflict` when one is already open for the issue.

        `name` is the panel-facing slug: pass it directly, or pass the issue
        `title` to have it slugified. With neither, the run is named after its
        issue (`issue-1130`) so the column is never empty.

        `issue` is None for a submit-triggered run (#222); `subject` then names
        what it is about, and the slug is derived from the subject ref instead —
        an empty `name` column is the one thing every panel assumes away.
        """
        slug = name if name is not None else slugify(title or "")
        if not slug:
            slug = f"issue-{issue}" if issue is not None else slugify(subject_ref(subject)) or "subject"
        async with self.transaction() as conn:
            rid = run_id or await self.new_run_id()
            try:
                row = await conn.fetchrow(
                    "INSERT INTO fleet.runs "
                    "(id, repo, issue, workflow, name, route_id, state, overrides, "
                    "parent_run_id, task_id, subject, batch_id) "
                    f"VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,$10,$11::jsonb,$12) RETURNING {RUN_COLS}",
                    rid,
                    repo,
                    issue,
                    workflow,
                    slug,
                    route_id,
                    str(state),
                    _dumps(dict(overrides or {})),
                    parent_run_id,
                    task_id,
                    _dumps(dict(subject)) if subject else None,
                    batch_id,
                )
            except asyncpg.UniqueViolationError as exc:
                if "runs_open_per_issue" in str(exc):
                    raise RunConflict(f"a run is already open for {repo}#{issue}") from exc
                raise ConflictError(f"run id {rid} already exists") from exc
            await self.add_event(
                None,
                EventKind.RUN_START,
                {
                    "run": rid,
                    "name": slug,
                    "repo": repo,
                    "issue": issue,
                    "ref": run_ref(issue, subject),
                    "workflow": workflow,
                    "route_id": route_id,
                    "batch": batch_id,
                },
            )
        return self._run(row)

    async def reserve_counter(self, key: str, ceiling: int) -> int | None:
        """Atomically reserve one of a bounded number of slots across drivers."""
        async with self._conn() as conn:
            value = await conn.fetchval(
                "INSERT INTO fleet.kv (key, value) SELECT $1, '1'::jsonb WHERE $2::int > 0 "
                "ON CONFLICT (key) DO UPDATE SET value=to_jsonb((fleet.kv.value::text)::int + 1), "
                "updated_at=now() WHERE (fleet.kv.value::text)::int < $2 RETURNING value::text",
                key, ceiling,
            )
        return int(value) if value is not None else None

    async def set_run_overrides(self, run_id: str, patch: Mapping[str, Any]) -> Run | None:
        """Merge keys into `runs.overrides` — the operator-override channel.

        A *merge*, not a replace: the escalation writes `by`/`model`/`harness`
        onto a run that may already carry a human's `interactive` flag, and the
        mention originator writes `instruction` onto a run it has just opened.
        Done in SQL (`||`) rather than read-modify-write so two writers in one
        tick cannot lose each other's keys.
        """
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"UPDATE fleet.runs SET overrides = overrides || $2::jsonb WHERE id = $1 RETURNING {RUN_COLS}",
                run_id,
                _dumps(dict(patch or {})),
            )
        return self._run(row) if row else None

    async def get_run(self, run_id: str) -> Run | None:
        async with self._conn() as conn:
            row = await conn.fetchrow(f"SELECT {RUN_COLS} FROM fleet.runs WHERE id = $1", run_id)
        return self._run(row) if row else None

    async def get_open_run(self, repo: str, issue: int | None) -> Run | None:
        """Find work already owned, including active attempts on a stale closed run.

        A subject-keyed run has no issue to be "already owned" for, and
        `issue = NULL` matches nothing anyway — so answer None without asking,
        rather than returning an unrelated run to a caller that would then
        refuse to queue the batch.
        """
        if issue is None:
            return None
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"SELECT {RUN_COLS} FROM fleet.runs WHERE repo = $1 AND issue = $2 AND parent_run_id IS NULL "
                "AND (closed_at IS NULL OR EXISTS ("
                "SELECT 1 FROM fleet.attempts a WHERE a.run_id = fleet.runs.id "
                "AND NOT (a.state = ANY($3::text[])))) "
                "ORDER BY (closed_at IS NULL) DESC, created_at, id LIMIT 1",
                repo,
                issue,
                [str(state) for state in TERMINAL_STATES],
            )
        return self._run(row) if row else None

    async def latest_run(self, repo: str, issue: int | None) -> Run | None:
        """The newest run for one issue, open or closed — what last worked it.

        `get_open_run` answers "is anything working this right now"; this
        answers "when did its last run end, and how" — the two questions the
        re-open rule in `Reconcile._requeue_due` needs (cornerstone/fleet#235).
        Child runs belong to their parent's work, so they do not stand in for
        it, matching `get_open_run`.
        """
        if issue is None:
            return None
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"SELECT {RUN_COLS} FROM fleet.runs "
                "WHERE repo = $1 AND issue = $2 AND parent_run_id IS NULL "
                "ORDER BY created_at DESC, id DESC LIMIT 1",
                repo,
                issue,
            )
        return self._run(row) if row else None

    async def list_runs_for_issue(self, repo: str, issue: int) -> list[Run]:
        """Every run ever started on one issue, oldest first.

        The `supersede` gate (#201) needs the *earlier* runs on an issue to find
        the PRs a replacement replaces, and `get_open_run` deliberately returns
        at most one. Ordered oldest first so the caller reads them as history.
        """
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"SELECT {RUN_COLS} FROM fleet.runs WHERE repo = $1 AND issue = $2 ORDER BY created_at, id",
                repo,
                issue,
            )
        return [self._run(r) for r in rows]

    async def list_runs(self, open_only: bool = True) -> list[Run]:
        clause = "WHERE closed_at IS NULL " if open_only else ""
        async with self._conn() as conn:
            rows = await conn.fetch(f"SELECT {RUN_COLS} FROM fleet.runs {clause}ORDER BY created_at DESC, id")
        return [self._run(r) for r in rows]

    async def list_runs_window(self, since: datetime, until: datetime | None = None) -> list[Run]:
        """Runs opened **or** closed inside `[since, until)`, newest first.

        The recap's unit of work is a run that *moved* in the window, which is
        not the same set as "open now": a run opened and parked at 02:00 is the
        whole point of a morning brief, and it appears in neither
        `list_runs(True)` nor an undated `list_runs(False)` a reader can use.
        """
        args: list[Any] = [since]
        clause = "WHERE (created_at >= $1 OR closed_at >= $1)"
        if until is not None:
            args.append(until)
            clause += " AND created_at < $2 AND (closed_at IS NULL OR closed_at < $2)"
        async with self._conn() as conn:
            rows = await conn.fetch(f"SELECT {RUN_COLS} FROM fleet.runs {clause} ORDER BY created_at DESC, id", *args)
        return [self._run(r) for r in rows]

    async def list_runs_in_state(self, states: Sequence[State | str], *, limit: int = 200) -> list[Run]:
        """Runs whose denormalized state is one of `states`, newest first.

        Parked runs are closed, so `list_runs(open_only=False)` is the only way
        to see them and it returns the whole history. This is that query with
        the state pushed into Postgres and a ceiling on it, which is what the
        human re-queue scan (#198) needs every tick.
        """
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"SELECT {RUN_COLS} FROM fleet.runs WHERE state = ANY($1) ORDER BY created_at DESC, id LIMIT $2",
                [str(s) for s in states],
                limit,
            )
        return [self._run(r) for r in rows]

    async def set_run_state(self, run_id: str, state: State | str, *, close: bool | None = None) -> Run | None:
        """Set a run's denormalized state.

        `close=None` closes the run iff the state is terminal; `close=False`
        explicitly reopens it (a requeue). `closed_at` is otherwise never cleared.
        """
        st = _state(state)
        async with self.transaction():
            return await self._write_run_state(run_id, st, close)

    async def lock_run(self, run_id: str) -> None:
        """Serialize a recovery request inside the caller's transaction."""
        async with self._conn() as conn:
            await conn.fetchval("SELECT id FROM fleet.runs WHERE id = $1 FOR UPDATE", run_id)

    async def refresh_subject_uri(self, run_id: str, uri: str) -> None:
        """Renew transport credentials without changing the document identity."""
        async with self._conn() as conn:
            await conn.execute(
                "UPDATE fleet.runs SET subject = jsonb_set(subject, '{uri}', to_jsonb($2::text)) WHERE id = $1",
                run_id, uri,
            )

    @staticmethod
    def _run(row: asyncpg.Record) -> Run:
        return Run(
            id=row["id"],
            repo=row["repo"],
            issue=row["issue"],
            workflow=row["workflow"],
            name=row["name"],
            route_id=row["route_id"],
            state=_state(row["state"]),
            overrides=_loads(row["overrides"]) or {},
            parent_run_id=row["parent_run_id"],
            task_id=row["task_id"],
            subject=_loads(row["subject"]) or None,
            batch_id=row["batch_id"],
            created_at=row["created_at"],
            closed_at=row["closed_at"],
        )

    # ----------------------------------------------------------------- attempts

    async def next_attempt_n(self, run_id: str) -> int:
        async with self._conn() as conn:
            n = await conn.fetchval("SELECT max(n) FROM fleet.attempts WHERE run_id = $1", run_id)
        return (n or 0) + 1

    async def create_attempt(
        self,
        run_id: str,
        n: int | None = None,
        *,
        state: State | str = State.QUEUED,
        branch: str | None = None,
        harness: str | None = None,
        node: str | None = None,
        policy: Policy | Mapping[str, Any] | None = None,
        model_name: str | None = None,
        model_endpoint: str | None = None,
        ctx_reserve: int | None = None,
        prompt_version: str | None = None,
        effort: str | None = None,
        area: str | None = None,
    ) -> Attempt:
        """Create attempt `n` of a run (default: the next one)."""
        pol = policy if isinstance(policy, Policy) else Policy.model_validate(dict(policy or {}))
        async with self.transaction() as conn:
            num = n if n is not None else await self.next_attempt_n(run_id)
            attempt_id = f"{run_id}.{num}"
            try:
                row = await conn.fetchrow(
                    f"INSERT INTO fleet.attempts "
                    f"(id, run_id, n, state, branch, harness, node, policy, model_name, model_endpoint, "
                    f"ctx_reserve, prompt_version, effort, area) "
                    f"VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,$10,$11,$12,$13,$14) RETURNING {ATTEMPT_COLS}",
                    attempt_id,
                    run_id,
                    num,
                    str(state),
                    branch,
                    harness,
                    node,
                    _dumps(pol.model_dump(mode="json")),
                    model_name,
                    model_endpoint,
                    ctx_reserve,
                    prompt_version,
                    effort,
                    area,
                )
            except asyncpg.UniqueViolationError as exc:
                if "attempts_active_branch" in str(exc):
                    raise BranchConflict(f"branch {branch!r} already has an active attempt") from exc
                raise ConflictError(f"attempt {attempt_id} already exists") from exc
            previous = await conn.fetch(
                "SELECT id FROM fleet.attempts WHERE run_id = $1 AND n < $2 ORDER BY n", run_id, num
            )
            for old in previous:
                await self.archive_questions(old["id"], "superseded", superseded_by=attempt_id)
            await self.add_event(
                attempt_id,
                EventKind.ATTEMPT_START,
                {"attempt": attempt_id, "run": run_id, "n": num, "state": str(state), "branch": branch},
            )
            await self._mirror_run_state(run_id, _state(state))
        return self._attempt(row)

    async def get_attempt(self, attempt_id: str) -> Attempt | None:
        async with self._conn() as conn:
            row = await conn.fetchrow(f"SELECT {ATTEMPT_COLS} FROM fleet.attempts WHERE id = $1", attempt_id)
        return self._attempt(row) if row else None

    async def stamp_attempt(
        self,
        attempt_id: str,
        *,
        prompt_version: str | None = None,
        effort: str | None = None,
        area: str | None = None,
    ) -> Attempt | None:
        """Fill in the merit-ledger keys (spec 13b) without disturbing anything else.

        COALESCE, not overwrite: whatever was known at creation time wins, so a
        lease that re-stamps an attempt cannot rewrite its history. Returns None
        when there is no such attempt.
        """
        if prompt_version is None and effort is None and area is None:
            return await self.get_attempt(attempt_id)
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"""
                UPDATE fleet.attempts SET
                  prompt_version = COALESCE(prompt_version, $2),
                  effort         = COALESCE(effort, $3),
                  area           = COALESCE(area, $4)
                WHERE id = $1
                RETURNING {ATTEMPT_COLS}
                """,
                attempt_id,
                prompt_version,
                effort,
                area,
            )
        return self._attempt(row) if row else None

    async def list_attempts(
        self, states: Iterable[State | str] | None = None, *, run_id: str | None = None
    ) -> list[Attempt]:
        where: list[str] = []
        args: list[Any] = []
        if states is not None:
            args.append([str(s) for s in states])
            where.append(f"state = ANY(${len(args)})")
        if run_id is not None:
            args.append(run_id)
            where.append(f"run_id = ${len(args)}")
        clause = f"WHERE {' AND '.join(where)} " if where else ""
        async with self._conn() as conn:
            rows = await conn.fetch(f"SELECT {ATTEMPT_COLS} FROM fleet.attempts {clause}ORDER BY run_id, n", *args)
        return [self._attempt(r) for r in rows]

    async def latest_attempt(self, run_id: str) -> Attempt | None:
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"SELECT {ATTEMPT_COLS} FROM fleet.attempts WHERE run_id = $1 ORDER BY n DESC LIMIT 1", run_id
            )
        return self._attempt(row) if row else None

    async def update_attempt_state(
        self,
        attempt_id: str,
        state: State | str,
        *,
        failure_class: FailureClass | str | None = None,
        outcome: Outcome | str | None = None,
        reason: str | None = None,
        clear_failure: bool = False,
    ) -> Attempt:
        """Move an attempt to `state`, writing the matching event in the same transaction.

        `failure_class` / `outcome` / `reason` left as None are *unchanged*; pass
        `clear_failure=True` to blank the failure fields (a retry of the same `n`).
        Entering a terminal state stamps `ended_at`, computes `wall_s` and drops
        the lease; entering `running` stamps `started_at` once. Finished attempts
        (including `merged`) release file claims in the same transaction.
        """
        st = _state(state)
        terminal = st in TERMINAL_STATES
        async with self.transaction() as conn:
            prev = await conn.fetchrow(
                "SELECT run_id, state, branch, model_name FROM fleet.attempts WHERE id = $1", attempt_id
            )
            if prev is None:
                raise StoreError(f"no such attempt: {attempt_id}")
            try:
                row = await conn.fetchrow(
                    f"""
                    UPDATE fleet.attempts SET
                      state         = $2,
                      failure_class = CASE WHEN $8 THEN NULL ELSE COALESCE($3::text, failure_class) END,
                      outcome       = CASE WHEN $8 THEN NULL ELSE COALESCE($4::text, outcome) END,
                      reason        = CASE WHEN $8 AND $5::text IS NULL THEN NULL ELSE COALESCE($5::text, reason) END,
                      started_at    = CASE WHEN $6 THEN COALESCE(started_at, now()) ELSE started_at END,
                      ended_at      = CASE WHEN $7 THEN now() ELSE NULL END,
                      wall_s        = CASE
                                        WHEN $7 AND started_at IS NOT NULL
                                          THEN GREATEST(wall_s, EXTRACT(EPOCH FROM (now() - started_at))::int)
                                        ELSE wall_s END,
                      lease_expires = CASE WHEN $7 THEN NULL ELSE lease_expires END
                    WHERE id = $1
                    -- REVIEW: no state guard. The partial unique index on
                    -- `branch` stops two *different* attempts holding one
                    -- branch, but it cannot stop a second claim on the *same*
                    -- row: this UPDATE happily overwrites `node` and extends a
                    -- lease another live node is renewing. The in-process
                    -- `_tasks` check is the only thing preventing a double
                    -- start, and it does not survive a restart where the old
                    -- process lingers, or two daemons pointed at one database.
                    -- Wanted: `AND (lease_expires IS NULL OR lease_expires <
                    -- now() OR node = $2)`, raising when it matches no row.
                    RETURNING {ATTEMPT_COLS}
                    """,
                    attempt_id,
                    str(st),
                    str(failure_class) if failure_class is not None else None,
                    str(outcome) if outcome is not None else None,
                    _truncate(reason),
                    st is State.RUNNING,
                    terminal,
                    clear_failure,
                )
            except asyncpg.UniqueViolationError as exc:
                raise BranchConflict(
                    f"branch {prev['branch']!r} already has an active attempt (cannot move {attempt_id} to {st})"
                ) from exc
            payload = {
                "attempt": attempt_id,
                "run": prev["run_id"],
                "state": str(st),
                "prev": str(prev["state"]),
            }
            if failure_class is not None:
                payload["failure_class"] = str(failure_class)
            if outcome is not None:
                payload["outcome"] = str(outcome)
            if reason is not None:
                payload["reason"] = _truncate(reason)
            # Also retire legacy unreleased claims when a finished attempt is
            # retried, so making it live cannot resurrect its previous scope.
            if str(st) in FINISHED_STATES or str(prev["state"]) in FINISHED_STATES:
                await self.release_claims(attempt_id)
                finished = str(st) if str(st) in FINISHED_STATES else str(prev["state"])
                await self.archive_questions(attempt_id, f"attempt {finished}")
            await self.add_event(attempt_id, self._kind_for_state(st, failure_class), payload)
            await self._mirror_run_state(prev["run_id"], st)
        return self._attempt(row)

    @staticmethod
    def _kind_for_state(state: State, failure_class: FailureClass | str | None) -> EventKind:
        """Map a transition onto the closed event vocabulary (§2.1).

        The payload always carries `state` and `prev`, so a reader never has to
        infer the transition from the kind alone.
        """
        if failure_class is not None:
            return EventKind.FAILURE
        return {
            State.PUSHED: EventKind.PUSH,
            State.CI_WAIT: EventKind.CI,
            State.MERGED: EventKind.MERGE,
            State.DONE: EventKind.ATTEMPT_END,
            State.PARKED: EventKind.ATTEMPT_END,
            State.DECLINED: EventKind.ATTEMPT_END,
            State.ESCALATED: EventKind.ATTEMPT_END,
        }.get(state, EventKind.ATTEMPT_START)

    async def _mirror_run_state(self, run_id: str, state: State) -> None:
        """`runs.state` mirrors the latest attempt; terminal states close the run."""
        await self._write_run_state(run_id, state, None)

    async def _write_run_state(self, run_id: str, state: State, close: bool | None) -> Run | None:
        should_close = (state in TERMINAL_STATES) if close is None else close
        async with self._conn() as conn:
            was_closed = await conn.fetchval("SELECT closed_at IS NOT NULL FROM fleet.runs WHERE id = $1", run_id)
            if was_closed is None:
                return None
            row = await conn.fetchrow(
                f"UPDATE fleet.runs SET state = $2, closed_at = CASE "
                f"  WHEN $3 THEN COALESCE(closed_at, now()) "
                f"  WHEN $4 THEN NULL ELSE closed_at END "
                f"WHERE id = $1 RETURNING {RUN_COLS}",
                run_id,
                str(state),
                should_close,
                close is False,
            )
            if should_close and not was_closed:
                await self.add_event(None, EventKind.RUN_END, {"run": run_id, "state": str(state)})
        return self._run(row)

    @staticmethod
    def _attempt(row: asyncpg.Record) -> Attempt:
        return Attempt(
            id=row["id"],
            run_id=row["run_id"],
            n=row["n"],
            state=_state(row["state"]),
            failure_class=row["failure_class"],
            outcome=row["outcome"],
            reason=row["reason"],
            node=row["node"],
            branch=row["branch"],
            harness=row["harness"],
            model_name=row["model_name"],
            model_endpoint=row["model_endpoint"],
            ctx_reserve=row["ctx_reserve"],
            prompt_version=row["prompt_version"],
            effort=row["effort"],
            area=row["area"],
            session_log=row["session_log"],
            lease_expires=row["lease_expires"],
            policy=Policy.model_validate(_loads(row["policy"]) or {}),
            tokens_in=row["tokens_in"],
            tokens_out=row["tokens_out"],
            tokens_cache=row["tokens_cache"],
            wall_s=row["wall_s"],
            started_at=row["started_at"],
            ended_at=row["ended_at"],
        )

    # ------------------------------------------------------------------ leases

    async def set_lease(
        self,
        attempt_id: str,
        node: str,
        ttl_s: int,
        *,
        model: ModelRef | None = None,
        ctx_reserve: int | None = None,
        state: State | str | None = State.RUNNING,
    ) -> Attempt:
        """Claim an attempt for `node`. Used by `lease.acquire`; not called directly elsewhere."""
        st = _state(state) if state is not None else None
        async with self.transaction() as conn:
            try:
                row = await conn.fetchrow(
                    f"""
                    UPDATE fleet.attempts SET
                      node           = $2,
                      lease_expires  = now() + make_interval(secs => $3::double precision),
                      model_name     = COALESCE($4, model_name),
                      model_endpoint = COALESCE($5, model_endpoint),
                      ctx_reserve    = COALESCE($6, ctx_reserve),
                      state          = COALESCE($7, state),
                      started_at     = CASE WHEN $8 THEN COALESCE(started_at, now()) ELSE started_at END
                    WHERE id = $1
                    RETURNING {ATTEMPT_COLS}
                    """,
                    attempt_id,
                    node,
                    float(ttl_s),
                    model.name if model else None,
                    model.endpoint if model else None,
                    ctx_reserve,
                    str(st) if st else None,
                    st is State.RUNNING,
                )
            except asyncpg.UniqueViolationError as exc:
                raise BranchConflict(f"another attempt is already active on the branch of {attempt_id}") from exc
            if row is None:
                raise StoreError(f"no such attempt: {attempt_id}")
            await self.add_event(
                attempt_id,
                EventKind.LEASE,
                {
                    "attempt": attempt_id,
                    "action": "acquire",
                    "node": node,
                    "ttl_s": ttl_s,
                    "model": model.name if model else row["model_name"],
                    "ctx_reserve": row["ctx_reserve"],
                },
            )
            if st is not None:
                await self._mirror_run_state(row["run_id"], st)
        return self._attempt(row)

    async def extend_lease(self, attempt_id: str, ttl_s: int, *, event: bool = False) -> datetime | None:
        """Heartbeat. Returns the new expiry, or None when the attempt no longer holds a lease."""
        async with self._conn() as conn:
            expires = await conn.fetchval(
                "UPDATE fleet.attempts "
                "SET lease_expires = now() + make_interval(secs => $2::double precision) "
                "WHERE id = $1 AND lease_expires IS NOT NULL RETURNING lease_expires",
                attempt_id,
                float(ttl_s),
            )
        if expires is not None and event:
            await self.add_event(attempt_id, EventKind.LEASE, {"attempt": attempt_id, "action": "heartbeat"})
        return expires

    async def clear_lease(self, attempt_id: str, *, reason: str = "release") -> Attempt | None:
        async with self.transaction() as conn:
            row = await conn.fetchrow(
                f"UPDATE fleet.attempts SET lease_expires = NULL WHERE id = $1 RETURNING {ATTEMPT_COLS}",
                attempt_id,
            )
            if row is None:
                return None
            await self.add_event(
                attempt_id, EventKind.LEASE, {"attempt": attempt_id, "action": "release", "reason": reason}
            )
        return self._attempt(row)

    async def count_lease_expiries(self, attempt_id: str) -> int:
        """Lease expiries for `attempt_id` since it last made any progress.

        "Progress" is any event that means the pod got somewhere — a tool call,
        a push, an evidence row, a verdict, a merge, a CI reading. A pod that
        does one of those and *then* loses its lease has earned another go; one
        whose lease keeps expiring with nothing in between is not retrying, it
        is looping, and the count is what lets the loop notice (fleet#152).
        """
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "SELECT count(*) AS n FROM fleet.events "
                "WHERE attempt_id = $1 AND kind = $2 AND payload->>'action' = 'expired' "
                "AND ts > COALESCE("
                "  (SELECT max(ts) FROM fleet.events WHERE attempt_id = $1 AND kind = ANY($3::text[])),"
                "  '-infinity'::timestamptz)",
                attempt_id,
                str(EventKind.LEASE),
                [str(k) for k in PROGRESS_EVENT_KINDS],
            )
        return int(row["n"]) if row else 0

    async def list_expired_leases(self) -> list[Attempt]:
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"SELECT {ATTEMPT_COLS} FROM fleet.attempts "
                f"WHERE lease_expires IS NOT NULL AND lease_expires < now() ORDER BY run_id, n"
            )
        return [self._attempt(r) for r in rows]

    async def leased_attempts(self) -> list[Attempt]:
        """Attempts holding a live lease — the KV reservation set."""
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"SELECT {ATTEMPT_COLS} FROM fleet.attempts "
                f"WHERE lease_expires IS NOT NULL AND lease_expires >= now() ORDER BY run_id, n"
            )
        return [self._attempt(r) for r in rows]

    async def kv_reserved(self, model_name: str | None = None) -> dict[str, int]:
        """Sum of `ctx_reserve` over live-leased attempts, keyed by model name."""
        async with self._conn() as conn:
            rows = await conn.fetch(
                "SELECT COALESCE(model_name, '?') AS model, COALESCE(sum(ctx_reserve), 0)::bigint AS reserved "
                "FROM fleet.attempts WHERE lease_expires IS NOT NULL AND lease_expires >= now() "
                "AND ($1::text IS NULL OR model_name = $1) GROUP BY 1",
                model_name,
            )
        return {r["model"]: int(r["reserved"]) for r in rows}

    # ------------------------------------------------------------------ policy

    async def set_policy(
        self, attempt_id: str, policy: Policy | Mapping[str, Any], *, by: str | None = None
    ) -> Policy:
        """Replace an attempt's policy. The sentinel re-reads it before every tool call."""
        pol = policy if isinstance(policy, Policy) else Policy.model_validate(dict(policy))
        async with self.transaction() as conn:
            updated = await conn.fetchval(
                "UPDATE fleet.attempts SET policy = $2::jsonb WHERE id = $1 RETURNING id",
                attempt_id,
                _dumps(pol.model_dump(mode="json")),
            )
            if updated is None:
                raise StoreError(f"no such attempt: {attempt_id}")
            await self.add_event(
                attempt_id,
                EventKind.POLICY,
                {"attempt": attempt_id, "policy": pol.model_dump(mode="json"), "by": by},
            )
        return pol

    async def get_policy(self, attempt_id: str) -> Policy:
        async with self._conn() as conn:
            raw = await conn.fetchval("SELECT policy FROM fleet.attempts WHERE id = $1", attempt_id)
        if raw is None:
            raise StoreError(f"no such attempt: {attempt_id}")
        return Policy.model_validate(_loads(raw) or {})

    # ------------------------------------------------------------------ tokens

    async def add_tokens(
        self,
        attempt_id: str,
        tokens_in: int = 0,
        tokens_out: int = 0,
        tokens_cache: int = 0,
        input_weight: float = 1.0,
    ) -> Attempt:
        """Accumulate token spend and record the delta as a `budget` event.

        `in`/`out`/`cache` are the raw numbers the harness reported; `total` is
        what the daily budget gate bills — `charged_tokens(...)`, new input
        plus output, never `in + out + cache` (#105): the cached part of the
        re-sent prompt is capacity the KV reservation already gates, and while
        dsh's `cached_tokens` are off the wire a local fleet weights `in` down
        with `budgets.input_weight`.

        The event is what the tokens/min graph and `budget_today` read, so spend
        is attributable to a minute and a tier even after an attempt is closed.
        """
        async with self.transaction() as conn:
            row = await conn.fetchrow(
                f"""
                UPDATE fleet.attempts SET
                  tokens_in    = tokens_in + $2,
                  tokens_out   = tokens_out + $3,
                  tokens_cache = tokens_cache + $4
                WHERE id = $1 RETURNING {ATTEMPT_COLS}
                """,
                attempt_id,
                int(tokens_in),
                int(tokens_out),
                int(tokens_cache),
            )
            if row is None:
                raise StoreError(f"no such attempt: {attempt_id}")
            tier = await conn.fetchval("SELECT tier FROM fleet.models WHERE name = $1", row["model_name"]) or "ic"
            # Paid adapters report uncached input separately from cache usage.
            # Keep all paid tokens charged; local capacity weighting must not
            # discount the review budget or subtract cache from uncached input.
            total = (
                int(tokens_in) + int(tokens_out) + int(tokens_cache)
                if tier == "review" or row["harness"] == "claude-code"
                else charged_tokens(tokens_in, tokens_out, tokens_cache, input_weight)
            )
            await self.add_event(
                attempt_id,
                EventKind.BUDGET,
                {
                    "attempt": attempt_id,
                    "tier": tier,
                    "model": row["model_name"],
                    "in": int(tokens_in),
                    "out": int(tokens_out),
                    "cache": int(tokens_cache),
                    "total": total,
                },
            )
        return self._attempt(row)

    async def record_session_log(self, attempt_id: str, session_log: str) -> Attempt | None:
        """Persist the harness transcript path so `fleet watch`'s `t` can tail it.

        A later attempt of the same `n` overwrites the path; a `None` log is the
        harness's way of saying "no transcript" and is left to the column's NULL.
        """
        async with self.transaction() as conn:
            row = await conn.fetchrow(
                f"UPDATE fleet.attempts SET session_log = $2 WHERE id = $1 RETURNING {ATTEMPT_COLS}",
                attempt_id,
                session_log,
            )
        return self._attempt(row) if row else None

    async def budget_today(self, tier: str = "ic") -> int:
        """Tokens spent by `tier` since local midnight, from `budget` events."""
        async with self._conn() as conn:
            total = await conn.fetchval(
                "SELECT COALESCE(sum((payload->>'total')::bigint), 0) FROM fleet.events "
                "WHERE kind = 'budget' AND payload->>'tier' = $1 AND ts >= date_trunc('day', now())",
                str(tier),
            )
        return int(total or 0)

    async def budget_by_tier(self, since: datetime, until: datetime | None = None) -> list[dict[str, Any]]:
        """Token spend per tier inside `[since, until)`, from `budget` events.

        `budget_today` answers the daily-ceiling question and is pinned to local
        midnight; a recap's window is not a calendar day, so it needs its own.
        `cost_usd` is summed only if some writer records it — nothing does
        today, and printing a fabricated `$0.00` would be worse than printing
        nothing.
        """
        args: list[Any] = [since]
        clause = "WHERE kind = 'budget' AND ts >= $1"
        if until is not None:
            args.append(until)
            clause += " AND ts < $2"
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"""
                SELECT COALESCE(payload->>'tier', 'unknown')            AS tier,
                       COALESCE(sum((payload->>'in')::bigint), 0)       AS tokens_in,
                       COALESCE(sum((payload->>'out')::bigint), 0)      AS tokens_out,
                       COALESCE(sum((payload->>'cache')::bigint), 0)    AS tokens_cache,
                       COALESCE(sum((payload->>'total')::bigint), 0)    AS total,
                       sum((payload->>'cost_usd')::numeric)             AS cost_usd
                FROM fleet.events {clause}
                GROUP BY 1 ORDER BY 1
                """,
                *args,
            )
        return [
            {
                "tier": r["tier"],
                "in": int(r["tokens_in"]),
                "out": int(r["tokens_out"]),
                "cache": int(r["tokens_cache"]),
                "total": int(r["total"]),
                "cost_usd": float(r["cost_usd"]) if r["cost_usd"] is not None else None,
            }
            for r in rows
        ]

    # ------------------------------------------------------------------ merit

    async def merit(self, area: str | None = None, model_name: str | None = None) -> list[dict[str, Any]]:
        """Merit score per (model_name, prompt_version, effort, area) (spec 13b).

        Reads the `fleet.merit` view, which scores the signals already written
        today (merged clean, evidence pass, first-push CI green, review holds);
        see `db/schema.sql` for the exact weights and `docs/FLEET_ALGORITHM.md`
        for the documentation of every one of them. Rows with no model lease
        are absent; `area`/`model_name` filter the rows, not the score.

        `n_rejected` rides alongside the score rather than inside it: a REJECT
        (docs/AUTOMATIONS.md §4) never moves the score in either direction, so
        the reject *rate* is the thing to read — a configuration rejecting most
        of what it is handed is mis-routed, not untrustworthy.
        """
        clauses: list[str] = []
        params: list[Any] = []
        if area is not None:
            params.append(area)
            clauses.append(f"area = ${len(params)}")
        if model_name is not None:
            params.append(model_name)
            clauses.append(f"model_name = ${len(params)}")
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"SELECT model_name, prompt_version, effort, area, "
                f"score::int AS score, n_attempts::int AS n_attempts, n_rejected::int AS n_rejected "
                f"FROM fleet.merit{where} "
                f"ORDER BY score DESC, n_attempts DESC, model_name, prompt_version, effort, area",
                *params,
            )
        return [dict(row) for row in rows]

    # ------------------------------------------------------------------ credits

    async def credits(self, area: str | None = None, model_name: str | None = None) -> list[dict[str, Any]]:
        """Credit balance per (model_name, prompt_version, area) (spec 13b).

        Reads the `fleet.credits` view: `balance = mint + earned − spent −
        burned`, where the mint is the daily token-budget share per namespace
        (kv `credits_mint_rate`, per the model's tier), earned is the
        `fleet.merit` score, and spent/burned are the debit `budget` events the
        reconcile hooks write; see `db/schema.sql` for the exact accounting.
        `area`/`model_name` filter the rows, not the balance.
        """
        clauses: list[str] = []
        params: list[Any] = []
        if area is not None:
            params.append(area)
            clauses.append(f"area = ${len(params)}")
        if model_name is not None:
            params.append(model_name)
            clauses.append(f"model_name = ${len(params)}")
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        async with self._conn() as conn:
            rows = await conn.fetch(
                "SELECT model_name, prompt_version, area, "
                "mint::int AS mint, earned::int AS earned, spent::int AS spent, "
                "burned::int AS burned, balance::int AS balance "
                f"FROM fleet.credits{where} "
                "ORDER BY balance DESC, model_name, prompt_version NULLS LAST, area NULLS LAST",
                *params,
            )
        return [dict(row) for row in rows]

    async def credit_balance(
        self,
        *,
        model_name: str | None,
        prompt_version: str | None = None,
        area: str | None = None,
    ) -> int:
        """The current balance of one credit key; 0 when the key has no row.

        A key without a model has no configuration to hold credits — that is
        the 0, not a balance.
        """
        if not model_name:
            return 0
        async with self._conn() as conn:
            value = await conn.fetchval(
                "SELECT balance FROM fleet.credits "
                "WHERE model_name = $1 "
                "AND prompt_version IS NOT DISTINCT FROM $2 "
                "AND area IS NOT DISTINCT FROM $3",
                model_name,
                prompt_version,
                area,
            )
        return int(value) if value is not None else 0

    # ------------------------------------------------------------------ routes

    async def upsert_route(self, route: Route | Mapping[str, Any]) -> Route:
        """Write the routing decision for (repo, issue). A human correction UPDATEs it."""
        r = route if isinstance(route, Route) else Route.model_validate(dict(route))
        async with self.transaction() as conn:
            row = await conn.fetchrow(
                f"""
                INSERT INTO fleet.routes
                  (repo, issue, labels_seen, workflow, change_class, risk, owner, required_evidence, decided_by)
                VALUES ($1,$2,$3::jsonb,$4,$5,$6,$7,$8,$9)
                ON CONFLICT (repo, issue) DO UPDATE SET
                  labels_seen = EXCLUDED.labels_seen,
                  workflow = EXCLUDED.workflow,
                  change_class = EXCLUDED.change_class,
                  risk = EXCLUDED.risk,
                  owner = EXCLUDED.owner,
                  required_evidence = EXCLUDED.required_evidence,
                  decided_by = EXCLUDED.decided_by
                RETURNING {ROUTE_COLS}
                """,
                r.repo,
                r.issue,
                _dumps(r.labels_seen),
                r.workflow,
                r.change_class,
                list(r.risk),
                r.owner,
                list(r.required_evidence),
                r.decided_by,
            )
            await self.add_event(
                None,
                EventKind.ROUTE,
                {
                    "repo": r.repo,
                    "issue": r.issue,
                    "workflow": r.workflow,
                    "change_class": r.change_class,
                    "owner": r.owner,
                    "risk": list(r.risk),
                    "decided_by": r.decided_by,
                },
            )
        return self._route(row)

    async def get_route(self, repo: str, issue: int) -> Route | None:
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"SELECT {ROUTE_COLS} FROM fleet.routes WHERE repo = $1 AND issue = $2", repo, issue
            )
        return self._route(row) if row else None

    async def list_routes(self, repo: str | None = None) -> list[Route]:
        clause = "WHERE repo = $1 " if repo else ""
        args = [repo] if repo else []
        async with self._conn() as conn:
            rows = await conn.fetch(f"SELECT {ROUTE_COLS} FROM fleet.routes {clause}ORDER BY repo, issue", *args)
        return [self._route(r) for r in rows]

    @staticmethod
    def _route(row: asyncpg.Record) -> Route:
        return Route(
            id=row["id"],
            repo=row["repo"],
            issue=row["issue"],
            labels_seen=_loads(row["labels_seen"]),
            workflow=row["workflow"],
            change_class=row["change_class"],
            risk=list(row["risk"] or []),
            owner=row["owner"],
            required_evidence=list(row["required_evidence"] or []),
            decided_by=row["decided_by"],
            created_at=row["created_at"],
        )

    # ------------------------------------------------------------------ models

    async def upsert_model(self, model: ModelRef | Mapping[str, Any]) -> ModelRef:
        m = model if isinstance(model, ModelRef) else ModelRef.model_validate(dict(model))
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"""
                INSERT INTO fleet.models (name, group_name, endpoint, tier, ctx_tokens, caps, probe_ok, probed_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                ON CONFLICT (name) DO UPDATE SET
                  group_name = EXCLUDED.group_name, endpoint = EXCLUDED.endpoint, tier = EXCLUDED.tier,
                  ctx_tokens = EXCLUDED.ctx_tokens, caps = EXCLUDED.caps
                RETURNING {MODEL_COLS}
                """,
                m.name,
                m.group_name,
                m.endpoint,
                str(m.tier),
                m.ctx_tokens,
                list(m.caps),
                m.probe_ok,
                m.probed_at,
            )
        return self._model(row)

    async def get_model(self, name: str) -> ModelRef | None:
        async with self._conn() as conn:
            row = await conn.fetchrow(f"SELECT {MODEL_COLS} FROM fleet.models WHERE name = $1", name)
        return self._model(row) if row else None

    async def list_models(self, tier: str | None = None) -> list[ModelRef]:
        clause = "WHERE tier = $1 " if tier else ""
        args = [str(tier)] if tier else []
        async with self._conn() as conn:
            rows = await conn.fetch(f"SELECT {MODEL_COLS} FROM fleet.models {clause}ORDER BY name", *args)
        return [self._model(r) for r in rows]

    async def record_probe(self, name: str, ok: bool, at: datetime | None = None) -> ModelRef | None:
        """Cache a probe result on the model row (`admit` reads `probed_at` for the interval)."""
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"UPDATE fleet.models SET probe_ok = $2, probed_at = COALESCE($3, now()) "
                f"WHERE name = $1 RETURNING {MODEL_COLS}",
                name,
                ok,
                at,
            )
        return self._model(row) if row else None

    @staticmethod
    def _model(row: asyncpg.Record) -> ModelRef:
        return ModelRef(
            name=row["name"],
            group_name=row["group_name"],
            endpoint=row["endpoint"],
            tier=row["tier"],
            ctx_tokens=row["ctx_tokens"],
            caps=list(row["caps"] or []),
            probe_ok=row["probe_ok"],
            probed_at=row["probed_at"],
        )

    # --------------------------------------------------------------- questions

    async def open_question(self, attempt_id: str | None, payload: Mapping[str, Any]) -> str:
        """Record a question event and return its qid (generated when absent)."""
        data = {**payload, **question_metadata(payload)}
        qid = str(data.get("qid") or f"q{random.randrange(0x1000000):06x}")
        data.update({"qid": qid, "answered": False})
        data.setdefault("ttl_s", 14400)
        async with self.transaction() as conn:
            if attempt_id:
                reason, _ = await self._question_owner_status(conn, attempt_id)
                if reason:
                    raise QuestionArchived(qid, reason)
            await self.add_event(attempt_id, EventKind.QUESTION, data)
        return qid

    async def _question_owner_status(self, conn: asyncpg.Connection, attempt_id: str) -> tuple[str, str | None]:
        """Lock the owner before touching questions, serializing with completion and replacement."""
        owner = await conn.fetchrow(
            "SELECT state, run_id, n FROM fleet.attempts WHERE id = $1 FOR UPDATE", attempt_id
        )
        if owner is None:
            raise StoreError(f"no such attempt: {attempt_id}")
        replacement = await conn.fetchval(
            "SELECT id FROM fleet.attempts WHERE run_id = $1 AND n > $2 ORDER BY n LIMIT 1",
            owner["run_id"], owner["n"],
        )
        if replacement:
            return f"superseded by {replacement}", replacement
        if owner["state"] in FINISHED_STATES:
            return f"attempt {owner['state']}", None
        return "", None

    async def archive_questions(
        self, attempt_id: str, reason: str, *, superseded_by: str | None = None
    ) -> int:
        """Retain unanswered question events with archive metadata; never write an answer."""
        async with self.transaction() as conn:
            await conn.fetchval("SELECT id FROM fleet.attempts WHERE id = $1 FOR UPDATE", attempt_id)
            metadata: dict[str, Any] = {"archived": True, "archive_reason": reason, "archived_by": "fleet:lifecycle"}
            if superseded_by:
                metadata["superseded_by"] = superseded_by
            rows = await conn.fetch(
                """
                UPDATE fleet.events q SET payload = q.payload || $2::jsonb || jsonb_build_object(
                    'archived_at', COALESCE(q.payload->>'archived_at', now()::text))
                WHERE q.kind = 'question' AND q.attempt_id = $1
                  AND COALESCE((q.payload->>'answered')::boolean, false) = false
                  AND (COALESCE((q.payload->>'archived')::boolean, false) = false
                       OR ($3::text IS NOT NULL AND q.payload->>'superseded_by' IS NULL))
                  AND NOT EXISTS (
                    SELECT 1 FROM fleet.events a
                    WHERE a.kind = 'answer' AND a.payload->>'qid' = q.payload->>'qid'
                  )
                RETURNING q.id
                """,
                attempt_id, _dumps(metadata), superseded_by,
            )
        return len(rows)

    async def archive_stale_questions(self) -> int:
        """Backfill old finished/superseded owners; idempotent and safe to run each tick."""
        async with self._conn() as conn:
            owners = await conn.fetch(
                """
                SELECT DISTINCT q.attempt_id FROM fleet.events q
                JOIN fleet.attempts a ON a.id = q.attempt_id
                WHERE q.kind = 'question'
                  AND COALESCE((q.payload->>'answered')::boolean, false) = false
                  AND COALESCE((q.payload->>'archived')::boolean, false) = false
                  AND (a.state = ANY($1::text[]) OR EXISTS (
                    SELECT 1 FROM fleet.attempts newer WHERE newer.run_id = a.run_id AND newer.n > a.n
                  ))
                  AND NOT EXISTS (
                    SELECT 1 FROM fleet.events answer
                    WHERE answer.kind = 'answer' AND answer.payload->>'qid' = q.payload->>'qid'
                  )
                ORDER BY q.attempt_id
                """, list(FINISHED_STATES),
            )
        archived = 0
        for owner in owners:
            async with self.transaction() as conn:
                reason, replacement = await self._question_owner_status(conn, owner["attempt_id"])
                if reason:
                    archived += await self.archive_questions(owner["attempt_id"], reason, superseded_by=replacement)
        return archived

    async def answer_question(self, qid: str, answer: str, by: str = "unknown") -> bool:
        """Answer an open question. False when the qid is unknown.

        Raises :class:`AlreadyAnswered` when it already has one.
        """
        async with self.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT id, attempt_id FROM fleet.events "
                "WHERE kind = 'question' AND payload->>'qid' = $1 ORDER BY id DESC LIMIT 1",
                qid,
            )
            if row is None:
                return False
            owner_reason = ""
            if row["attempt_id"]:
                owner_reason, _ = await self._question_owner_status(conn, row["attempt_id"])
            payload = _loads(await conn.fetchval(
                "SELECT payload FROM fleet.events WHERE id = $1 FOR UPDATE", row["id"]
            )) or {}
            if payload.get("archived"):
                raise QuestionArchived(qid, str(payload.get("archive_reason") or "attempt ended"))
            # A question is answered once. Accepting a second answer wrote a
            # duplicate `answer` event and reported success, so whichever event
            # a reader happened to see became the decision — the pod had
            # already acted on the first (cornerstone/fleet#69). There is no
            # unique index behind this check on purpose: the ledger of a fleet
            # that ran with the bug may already hold duplicates, and a
            # migration that cannot apply to prod is worse than a guard that
            # loses a simultaneous double-answer.
            existing = await conn.fetch(
                "SELECT ts, payload FROM fleet.events "
                "WHERE kind = 'answer' AND payload->>'qid' = $1 ORDER BY id ASC",
                qid,
            )
            # A TTL expiry is not a decision: a human who answers after one is
            # not the second answer, they are the first. So the answer that
            # *stands* is the oldest non-expiry one — and only an expiry is
            # barred from landing on top of anything at all.
            answers = [(row["ts"], _loads(row["payload"]) or {}) for row in existing]
            standing = next((a for a in answers if str(a[1].get("by", "")) != TTL_ANSWER_BY), None)
            if by == TTL_ANSWER_BY and answers:
                standing = standing or answers[0]
            if standing is not None:
                ts, p = standing
                raise AlreadyAnswered(qid, str(p.get("answer", "")), str(p.get("by", "unknown")), ts)
            if owner_reason:
                raise QuestionArchived(qid, owner_reason)
            await conn.execute(
                "UPDATE fleet.events SET payload = payload || '{\"answered\": true}'::jsonb WHERE id = $1", row["id"]
            )
            await self.add_event(row["attempt_id"], EventKind.ANSWER, {"qid": qid, "answer": answer, "by": by})
        return True

    async def list_open_questions(self) -> list[Question]:
        """Actionable, unarchived questions of current live attempts, newest first."""
        async with self._conn() as conn:
            rows = await conn.fetch(
                """
                SELECT q.id, q.attempt_id, q.ts, q.payload,
                       r.repo, r.issue, r.name AS run_name, att.state AS attempt_state
                FROM fleet.events q
                LEFT JOIN fleet.attempts att ON att.id = q.attempt_id
                LEFT JOIN fleet.runs r ON r.id = att.run_id
                LEFT JOIN fleet.attempts owner ON owner.id = q.attempt_id
                WHERE q.kind = 'question'
                  AND COALESCE((q.payload->>'answered')::boolean, false) = false
                  AND COALESCE((q.payload->>'archived')::boolean, false) = false
                  AND (q.attempt_id IS NULL OR (
                    owner.state <> ALL($1::text[]) AND NOT EXISTS (
                      SELECT 1 FROM fleet.attempts newer WHERE newer.run_id = owner.run_id AND newer.n > owner.n
                    )
                  ))
                  AND NOT EXISTS (
                    SELECT 1 FROM fleet.events ans
                    WHERE ans.kind = 'answer' AND ans.payload->>'qid' = q.payload->>'qid'
                  )
                ORDER BY q.id DESC
                """, list(FINISHED_STATES),
            )
        out: list[Question] = []
        for r in rows:
            p = _loads(r["payload"]) or {}
            out.append(
                Question(
                    qid=str(p.get("qid", "")),
                    attempt_id=r["attempt_id"],
                    ts=r["ts"],
                    summary=str(p.get("summary", "")),
                    q_class=str(p.get("class", p.get("q_class", ""))),
                    **question_metadata(p),
                    options=list(p.get("options", []) or []),
                    ttl_s=int(p.get("ttl_s", 14400)),
                    answered=False,
                    repo=r["repo"],
                    issue=r["issue"],
                    run_name=r["run_name"],
                    attempt_state=r["attempt_state"],
                )
            )
        return out

    # ----------------------------------------------------------------- messages

    #: kv key holding the last `message` event id delivered to an attempt.
    MSG_CURSOR = "msgcur:{attempt_id}"

    async def add_message(self, attempt_id: str, text: str, by: str) -> int:
        """Queue one human message for a running pod (`fleet say`).

        A message is an event, not a table of its own: it belongs in the same
        ordered ledger as the tool calls it lands between, and the only extra
        state it needs is one delivery cursor per attempt.
        """
        return await self.add_event(attempt_id, EventKind.MESSAGE, {"text": text, "by": by})

    async def pending_messages(self, attempt_id: str, limit: int = 20) -> list[Event]:
        """Undelivered messages for an attempt, oldest first."""
        cursor = int(await self.kv_get(self.MSG_CURSOR.format(attempt_id=attempt_id), 0) or 0)
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"SELECT {EVENT_COLS} FROM fleet.events "
                "WHERE attempt_id = $1 AND kind = $2 AND id > $3 ORDER BY id LIMIT $4",
                attempt_id, str(EventKind.MESSAGE), cursor, limit,
            )
        return [self._event(row) for row in rows]

    async def ack_messages(self, attempt_id: str, last_id: int) -> None:
        """Move the delivery cursor past `last_id`; never backwards."""
        key = self.MSG_CURSOR.format(attempt_id=attempt_id)
        current = int(await self.kv_get(key, 0) or 0)
        if last_id > current:
            await self.kv_set(key, last_id)

    # ---------------------------------------------------------------------- kv

    async def kv_get(self, key: str, default: Any = None) -> Any:
        async with self._conn() as conn:
            raw = await conn.fetchval("SELECT value FROM fleet.kv WHERE key = $1", key)
        return default if raw is None else _loads(raw)

    async def kv_set(self, key: str, value: Any) -> None:
        async with self._conn() as conn:
            await conn.execute(
                "INSERT INTO fleet.kv (key, value, updated_at) VALUES ($1, $2::jsonb, now()) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
                key,
                _dumps(value),
            )

    # ------------------------------------------------------- automations (§2.2)

    async def get_schedule(self, name: str) -> Schedule | None:
        """One `automations[].name`'s clock row, or None before its first tick."""
        async with self._conn() as conn:
            row = await conn.fetchrow(f"SELECT {SCHEDULE_COLS} FROM fleet.schedules WHERE name = $1", name)
        return self._schedule(row) if row else None

    async def list_schedules(self) -> list[Schedule]:
        """Every clock row, by name. Automations that have never ticked are absent."""
        async with self._conn() as conn:
            rows = await conn.fetch(f"SELECT {SCHEDULE_COLS} FROM fleet.schedules ORDER BY name")
        return [self._schedule(r) for r in rows]

    async def set_next_fire(self, name: str, next_fire_at: datetime | None) -> Schedule:
        """Persist the next occurrence without recording a firing.

        Written when a cron automation is first seen, so a restart between two
        firings neither fires on boot nor skips: the occurrence was already
        decided, in the configured zone, by whatever last touched this row.
        """
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "INSERT INTO fleet.schedules (name, next_fire_at) VALUES ($1, $2) "
                "ON CONFLICT (name) DO UPDATE SET next_fire_at = EXCLUDED.next_fire_at "
                f"RETURNING {SCHEDULE_COLS}",
                name,
                next_fire_at,
            )
        return self._schedule(row)

    async def record_firing(
        self,
        name: str,
        *,
        fired_at: datetime,
        next_fire_at: datetime | None,
        status: str,
        detail: str = "",
    ) -> Schedule:
        """Record one firing: `last_fired_at`, the next occurrence, and the verdict.

        `fired_count` counts firings, not filed issues — a firing that proposed
        nothing still happened, and an automation whose count stops moving is
        the symptom an operator looks for.
        """
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "INSERT INTO fleet.schedules AS s (name, last_fired_at, next_fire_at, last_status, last_detail, "
                "fired_count) VALUES ($1, $2, $3, $4, $5, 1) "
                "ON CONFLICT (name) DO UPDATE SET last_fired_at = EXCLUDED.last_fired_at, "
                "next_fire_at = EXCLUDED.next_fire_at, last_status = EXCLUDED.last_status, "
                "last_detail = EXCLUDED.last_detail, fired_count = s.fired_count + 1 "
                f"RETURNING {SCHEDULE_COLS}",
                name,
                fired_at,
                next_fire_at,
                str(status),
                _truncate(detail, 500),
            )
        return self._schedule(row)

    @staticmethod
    def _schedule(row: asyncpg.Record) -> Schedule:
        return Schedule(
            name=row["name"],
            last_fired_at=row["last_fired_at"],
            next_fire_at=row["next_fire_at"],
            last_status=row["last_status"],
            last_detail=row["last_detail"],
            fired_count=row["fired_count"],
        )

    async def get_origin(self, originator: str, key: str) -> Origin | None:
        """The issue an originator already filed under `key`, or None."""
        async with self._conn() as conn:
            row = await conn.fetchrow(
                f"SELECT {ORIGIN_COLS} FROM fleet.origins WHERE originator = $1 AND key = $2", originator, key
            )
        return self._origin(row) if row else None

    async def record_origin(self, originator: str, key: str, repo: str, issue: int) -> Origin:
        """Remember that `originator` filed `repo#issue` for `key`.

        Idempotent on the key: a second call for a key that already exists bumps
        it rather than repointing it at a new issue, because the first issue is
        the one a human has been reading.
        """
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "INSERT INTO fleet.origins AS o (originator, key, repo, issue) VALUES ($1, $2, $3, $4) "
                "ON CONFLICT (originator, key) DO UPDATE SET last_seen_at = now(), "
                "seen_count = o.seen_count + 1 "
                f"RETURNING {ORIGIN_COLS}",
                originator,
                key,
                repo,
                int(issue),
            )
        return self._origin(row)

    async def bump_origin(self, originator: str, key: str) -> Origin | None:
        """`seen_count += 1`, `last_seen_at = now()`. None when the key is unknown."""
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "UPDATE fleet.origins SET seen_count = seen_count + 1, last_seen_at = now() "
                f"WHERE originator = $1 AND key = $2 RETURNING {ORIGIN_COLS}",
                originator,
                key,
            )
        return self._origin(row) if row else None

    async def list_origins(self, originator: str | None = None, limit: int = 200) -> list[Origin]:
        """Newest first, optionally for one originator."""
        args: list[Any] = []
        clause = ""
        if originator is not None:
            args.append(originator)
            clause = "WHERE originator = $1"
        args.append(limit)
        async with self._conn() as conn:
            rows = await conn.fetch(
                f"SELECT {ORIGIN_COLS} FROM fleet.origins {clause} ORDER BY last_seen_at DESC LIMIT ${len(args)}", *args
            )
        return [self._origin(r) for r in rows]

    async def origin_keys(
        self,
        originator: str,
        *,
        prefix: str | None = None,
        newer_than: datetime | None = None,
    ) -> dict[str, int]:
        """`key -> issue number` for one originator, by key prefix and age.

        `list_origins` answers "what has this originator filed lately"; this
        answers "does a live row exist for *these* keys", which is what an
        originator asks on every firing and must not pay a 200-row scan for.
        `newer_than` is what makes such a key *self-healing*: a marker recorded
        for work that then never happened stops suppressing that work once it
        ages out, instead of hiding an issue forever.
        """
        sql = "SELECT key, issue FROM fleet.origins WHERE originator = $1"
        args: list[Any] = [originator]
        if prefix is not None:
            args.append(prefix)
            sql += f" AND key LIKE ${len(args)} || '%'"
        if newer_than is not None:
            args.append(newer_than)
            sql += f" AND created_at >= ${len(args)}"
        async with self._conn() as conn:
            rows = await conn.fetch(sql, *args)
        return {r["key"]: int(r["issue"]) for r in rows}

    @staticmethod
    def _origin(row: asyncpg.Record) -> Origin:
        return Origin(
            originator=row["originator"],
            key=row["key"],
            repo=row["repo"],
            issue=row["issue"],
            created_at=row["created_at"],
            last_seen_at=row["last_seen_at"],
            seen_count=row["seen_count"],
        )

    async def kv_delete(self, key: str) -> None:
        """Drop one kv row. Deleting a key that is not there is not an error."""
        async with self._conn() as conn:
            await conn.execute("DELETE FROM fleet.kv WHERE key = $1", key)

    async def kv_prefix(self, prefix: str) -> dict[str, Any]:
        """Every kv row whose key starts with `prefix`, by key.

        The kv table is the ledger's small-state drawer (`paused`, `draining`,
        cursors); a *set* of rows under one prefix is how the base-branch gate
        (#200) keeps one record per repo/branch without a table of its own.
        `prefix` is escaped for LIKE, so a repo name with an underscore in it
        cannot widen the match.
        """
        pattern = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        async with self._conn() as conn:
            rows = await conn.fetch(
                "SELECT key, value FROM fleet.kv WHERE key LIKE $1 ESCAPE '\\' ORDER BY key", pattern
            )
        return {r["key"]: _loads(r["value"]) for r in rows}

    # ------------------------------------------------------------------- watch

    async def stats_for_watch(self, *, minutes: int = 120, events: int = 10) -> dict[str, Any]:
        """Everything `fleet watch` / `fleet status` draws, in one round trip.

        Shapes are stable: counts are dicts keyed by state/class, time series are
        lists ordered oldest → newest with a fixed length (`minutes`, and 24 for
        the heat strips), and every timestamp is an ISO string. `contested` maps
        an attempt id to the other pods its active claim overlaps (spec §6a);
        each `active` row carries the same fact as a `contested` flag.
        """
        now = datetime.now(UTC)
        async with self._conn() as conn:
            run_counts = await conn.fetch("SELECT state, count(*) AS n FROM fleet.runs GROUP BY state")
            attempt_counts = await conn.fetch("SELECT state, count(*) AS n FROM fleet.attempts GROUP BY state")
            funnel = await conn.fetchrow(
                """
                SELECT
                  (SELECT count(*) FROM fleet.runs WHERE created_at >= date_trunc('day', now()))         AS queued,
                  (SELECT count(DISTINCT attempt_id) FROM fleet.events
                     WHERE kind = 'push' AND ts >= date_trunc('day', now()))                             AS pr,
                  (SELECT count(*) FROM fleet.events
                     WHERE kind = 'verdict' AND payload->>'verdict' = 'approved'
                       AND ts >= date_trunc('day', now()))                                               AS approved,
                  (SELECT count(*) FROM fleet.events
                     WHERE kind = 'merge' AND ts >= date_trunc('day', now()))                            AS merged
                """
            )
            token_rows = await conn.fetch(
                "SELECT ts, COALESCE((payload->>'total')::bigint, 0) AS total FROM fleet.events "
                "WHERE kind = 'budget' AND ts >= $1",
                now - timedelta(minutes=minutes),
            )
            failure_rows = await conn.fetch(
                "SELECT COALESCE(payload->>'failure_class', 'unknown') AS fc, count(*) AS n "
                "FROM fleet.events WHERE kind = 'failure' AND ts >= date_trunc('day', now()) GROUP BY 1"
            )
            heat_rows = await conn.fetch(
                "SELECT kind, COALESCE(payload->>'failure_class', '') AS fc, ts FROM fleet.events "
                "WHERE ts >= $1 AND (kind = 'merge' OR kind = 'failure')",
                now - timedelta(hours=24),
            )
            reserved = await conn.fetch(
                "SELECT COALESCE(model_name, '?') AS model, COALESCE(sum(ctx_reserve), 0)::bigint AS reserved, "
                "count(*) AS seqs FROM fleet.attempts "
                "WHERE lease_expires IS NOT NULL AND lease_expires >= now() GROUP BY 1"
            )
            held_rows = await conn.fetch(
                """
                SELECT DISTINCT ON (e.attempt_id)
                       e.attempt_id, e.ts, e.payload, a.run_id, r.repo, r.issue, r.subject, r.name AS run_name,
                       rt.labels_seen
                FROM fleet.events e
                JOIN fleet.attempts a ON a.id = e.attempt_id
                JOIN fleet.runs r ON r.id = a.run_id
                LEFT JOIN fleet.routes rt ON rt.repo = r.repo AND rt.issue = r.issue
                WHERE e.kind = 'verdict'
                  AND e.payload->>'verdict' IN ('held', 'advisory')
                ORDER BY e.attempt_id, e.id DESC
                """
            )
            # A parked run is *landable* when it pushed a PR that never merged
            # (both are ledger facts), which is what the panel's amber tier is
            # for; the `pushed`/`merged` flags are computed here so no consumer
            # has to.
            parked_rows = await conn.fetch(
                f"""
                SELECT {', '.join('a.' + c.strip() for c in ATTEMPT_COLS.split(','))},
                       r.repo, r.issue, r.subject, rt.labels_seen,
                       EXISTS (SELECT 1 FROM fleet.events e
                               WHERE e.attempt_id = a.id AND e.kind = 'push')  AS pushed,
                       EXISTS (SELECT 1 FROM fleet.events e
                               WHERE e.attempt_id = a.id AND e.kind = 'merge') AS merged
                FROM fleet.attempts a
                JOIN fleet.runs r ON r.id = a.run_id
                LEFT JOIN fleet.routes rt ON rt.repo = r.repo AND rt.issue = r.issue
                WHERE a.state IN ('parked','escalated')
                  AND NOT (a.state = 'escalated' AND a.outcome = 'rejected')
                ORDER BY COALESCE(a.ended_at, a.started_at) DESC NULLS LAST
                LIMIT 50
                """
            )
            # Rejections are their own column (docs/AUTOMATIONS.md §4): a pod
            # that correctly said "not mine" is not a park and not a failure,
            # and reading it as either hides both numbers.
            rejected_rows = await conn.fetch(
                f"SELECT {ATTEMPT_COLS} FROM fleet.attempts WHERE outcome = 'rejected' "
                f"ORDER BY COALESCE(ended_at, started_at) DESC NULLS LAST LIMIT 50"
            )
            # The display lists include history and are capped. Count current
            # blockers separately: only the latest attempt of a still-blocked
            # run, with no sibling still moving. A held park is one action, not
            # both a held review and a parked attempt. Age alone resolves nothing.
            waiting_rows = await conn.fetch(
                """
                WITH latest AS (
                    SELECT DISTINCT ON (run_id) id, run_id, state
                    FROM fleet.attempts
                    WHERE state IN ('parked','escalated')
                    ORDER BY run_id, n DESC
                )
                SELECT a.id, (
                    SELECT e.payload->>'verdict' FROM fleet.events e
                    WHERE e.attempt_id = a.id AND e.kind = 'verdict'
                    ORDER BY e.id DESC LIMIT 1
                ) AS verdict
                FROM latest a JOIN fleet.runs r ON r.id = a.run_id
                WHERE a.state IN ('parked','escalated')
                  AND r.state IN ('parked','escalated')
                  AND NOT EXISTS (
                      SELECT 1 FROM fleet.runs newer
                      WHERE newer.repo = r.repo AND newer.issue = r.issue
                        AND (newer.created_at, newer.id) > (r.created_at, r.id)
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM fleet.attempts sibling
                      WHERE sibling.run_id = a.run_id
                        AND sibling.state NOT IN ('done','parked','declined','escalated','merged')
                  )
                  -- A parked advice job whose requesting run has ended can
                  -- never be acted on: advice is read-only and answers only
                  -- its requester. It is history, not a blocker.
                  AND NOT (
                      r.workflow = '__advisor__' AND r.parent_run_id IS NOT NULL
                      AND EXISTS (SELECT 1 FROM fleet.runs parent
                                  WHERE parent.id = r.parent_run_id AND parent.closed_at IS NOT NULL)
                  )
                """
            )
            active_rows = await conn.fetch(
                f"""
                SELECT {', '.join('a.' + c.strip() for c in ATTEMPT_COLS.split(','))},
                       r.repo, r.issue, r.subject, r.workflow, r.name AS run_name
                FROM fleet.attempts a JOIN fleet.runs r ON r.id = a.run_id
                WHERE a.state NOT IN ('done','parked','declined','escalated','merged')
                  AND r.state <> 'done'
                ORDER BY a.run_id, a.n
                """
            )
            active_ids = [r["id"] for r in active_rows]
            parked_ids = [r["id"] for r in parked_rows]
            # Newest parked-event / last-event / activity / sandbox per *visible*
            # attempt. Unscoped DISTINCT ON (attempt_id) over fleet.events was a
            # full log scan on every `fleet watch` refresh.
            parked_event_rows = await conn.fetch(
                "SELECT DISTINCT ON (attempt_id) attempt_id, payload FROM fleet.events "
                "WHERE attempt_id = ANY($1::text[]) AND kind = 'parked' "
                "ORDER BY attempt_id, id DESC",
                parked_ids,
            )
            # The WIP commit a budget-killed predecessor left on an active
            # attempt's branch (cornerstone/fleet#410): the row that says "this
            # pod continues an hour of work, not a fresh start". One per active
            # attempt — the newest `wip.carried` event from an earlier attempt
            # of the same run — or absent when there is nothing carried.
            wip_rows = await conn.fetch(
                """
                SELECT DISTINCT ON (act.id) act.id AS attempt_id, e.payload->>'sha' AS sha
                FROM fleet.attempts act
                JOIN fleet.attempts prev ON prev.run_id = act.run_id AND prev.n < act.n
                JOIN fleet.events e ON e.attempt_id = prev.id AND e.kind = 'wip.carried'
                WHERE act.id = ANY($1::text[])
                ORDER BY act.id, prev.n DESC, e.id DESC
                """,
                active_ids,
            )
            last_event_rows = await conn.fetch(
                "SELECT DISTINCT ON (attempt_id) attempt_id, id, ts, kind, payload FROM fleet.events "
                "WHERE attempt_id = ANY($1::text[]) ORDER BY attempt_id, id DESC",
                active_ids,
            )
            activity_rows = await conn.fetch(
                "SELECT DISTINCT ON (attempt_id) attempt_id, id, ts, kind, payload FROM fleet.events "
                "WHERE attempt_id = ANY($1::text[]) AND kind IN ('tool.call', 'evidence', 'question') "
                "ORDER BY attempt_id, id DESC",
                active_ids,
            )
            # Which container a pod is in (#51). Written once per attempt by
            # `Sentinel.start_sandbox`; `DISTINCT ON` takes the newest, so a
            # resumed attempt reports the sandbox it is in *now*, not the one it
            # had before the restart.
            sandbox_rows = await conn.fetch(
                "SELECT DISTINCT ON (attempt_id) attempt_id, payload FROM fleet.events "
                "WHERE attempt_id = ANY($1::text[]) AND kind = 'attempt.start' "
                "AND payload->>'stage' = 'sandbox' ORDER BY attempt_id, id DESC",
                active_ids,
            )
            recent = await conn.fetch(
                f"SELECT {EVENT_COLS} FROM fleet.events ORDER BY id DESC LIMIT $1", events
            )
            budgets = await conn.fetch(
                "SELECT payload->>'tier' AS tier, COALESCE(sum((payload->>'total')::bigint), 0) AS total "
                "FROM fleet.events WHERE kind = 'budget' AND ts >= date_trunc('day', now()) GROUP BY 1"
            )
            credits_rows = await conn.fetch(
                "SELECT model_name, prompt_version, area, "
                "mint::int AS mint, earned::int AS earned, spent::int AS spent, "
                "burned::int AS burned, balance::int AS balance "
                "FROM fleet.credits ORDER BY balance DESC LIMIT 50"
            )
            # Evidence recorded with a blank provenance (no binding, or a blank
            # head_sha) can never bind, so its merge is withheld — and before
            # cornerstone/fleet#243 that sat invisible for days. Count the last
            # 24h so `fleet status` says the merge is being held by unbound
            # evidence, not by an unknown missing kind.
            unbound_rows = await conn.fetch(
                """
                SELECT count(*) AS n FROM fleet.events
                WHERE kind = 'evidence' AND ts >= now() - interval '24 hours'
                  AND jsonb_typeof(payload->'provenance') = 'object'
                  AND COALESCE(payload->'provenance'->>'head_sha', '') = ''
                """
            )
            # The `validate` stage's artifact events whose gates passed *with a
            # warning* (#304): the gate ran but could not check what it exists
            # to check, and before this nothing counted it — a render
            # regression that stops writing page text degrades the
            # hallucination gate to a no-op and the fleet looks green.
            gate_warning_rows = await conn.fetch(
                """
                SELECT e.attempt_id, e.ts, e.payload, a.run_id, r.name AS run_name, r.issue, r.subject
                FROM fleet.events e
                JOIN fleet.attempts a ON a.id = e.attempt_id
                JOIN fleet.runs r ON r.id = a.run_id
                WHERE e.kind = 'artifact'
                  AND e.ts >= now() - interval '24 hours'
                  AND EXISTS (
                      SELECT 1 FROM jsonb_array_elements(COALESCE(e.payload->'gates', '[]'::jsonb)) AS g
                      WHERE g->>'warned' = 'true'
                  )
                ORDER BY e.id DESC
                LIMIT 5
                """
            )
            models = await conn.fetch(f"SELECT {MODEL_COLS} FROM fleet.models ORDER BY name")

        contested = await self.contested_claims()

        tokens_per_min = [0] * minutes
        for r in token_rows:
            idx = minutes - 1 - int((now - r["ts"]).total_seconds() // 60)
            if 0 <= idx < minutes:
                tokens_per_min[idx] += int(r["total"])

        heat: dict[str, list[int]] = {"merged": [0] * 24, "infra": [0] * 24}
        for r in heat_rows:
            idx = 23 - int((now - r["ts"]).total_seconds() // 3600)
            if not 0 <= idx < 24:
                continue
            if r["kind"] == "merge":
                heat["merged"][idx] += 1
            elif r["fc"] == "infra":
                heat["infra"][idx] += 1

        last_by_attempt = {
            r["attempt_id"]: {"ts": _iso(r["ts"]), "kind": r["kind"], "payload": _loads(r["payload"]) or {}}
            for r in last_event_rows
        }
        # `labelled=false` is the park whose Gitea label did not land — `fleet held`
        # must show it, because the issue is sitting with no human signal.
        parked_event_by_attempt = {r["attempt_id"]: (_loads(r["payload"]) or {}) for r in parked_event_rows}
        # The pods row reads what the pod is *doing*, so it prefers the last tool
        # call / evidence / question; with none yet, it falls back to any event.
        activity_by_attempt = {
            r["attempt_id"]: activity_phrase(r["kind"], _loads(r["payload"]) or {}) for r in activity_rows
        }
        sandbox_by_attempt = {
            r["attempt_id"]: (_loads(r["payload"]) or {}).get("sandbox") or None for r in sandbox_rows
        }
        wip_carried_by_attempt = {r["attempt_id"]: r["sha"] for r in wip_rows}
        waiting_held = {r["id"] for r in waiting_rows if r["verdict"] == "held"}
        waiting_parked = {r["id"] for r in waiting_rows if r["verdict"] != "held"}
        questions = [q.model_dump(mode="json") for q in await self.list_open_questions()]
        paused = bool(await self.kv_get("paused", False))
        running_count = sum(r["state"] == "running" for r in active_rows)
        queued_rows = [r for r in active_rows if r["state"] in ("queued", "admitted")]
        paused_count = sum(paused or bool((_loads(r["policy"]) or {}).get("paused")) for r in queued_rows)
        queued_count = len(queued_rows) - paused_count
        other_count = len(active_rows) - running_count - len(queued_rows)
        work_state = (
            "running" if running_count else
            "queued" if queued_count else
            "waiting" if other_count else
            "paused" if paused_count else "idle"
        )

        held = []
        for r in held_rows:
            p = _loads(r["payload"]) or {}
            if p.get("verdict") not in ("held", "advisory"):
                continue
            # A held verdict is the human being the blocker; an advisory is
            # news the run leaves behind, not a demand.
            tier = "blocking" if p.get("verdict") == "held" else "informational"
            held.append(
                {
                    "attempt": r["attempt_id"],
                    "run": r["run_id"],
                    "name": r["run_name"],
                    "repo": r["repo"],
                    "issue": r["issue"],
                    "ref": run_ref(r["issue"], _loads(r["subject"])),
                    "verdict": p.get("verdict"),
                    "reason": p.get("reason", ""),
                    "ts": _iso(r["ts"]),
                    "age_s": int((now - r["ts"]).total_seconds()),
                    "waiting": r["attempt_id"] in waiting_held,

                    "tier": tier,
                    # `labels_seen` is jsonb: asyncpg hands it back as the raw
                    # JSON string, so decode it the way `_route` does.
                    "priority": waiting_priority(tier, _loads(r["labels_seen"])),
                }
            )
        # Highest priority first; on a tie the longest-waiting row, so a
        # burning TTL floats up inside its tier.
        held.sort(key=lambda row: (-row["priority"], -row["age_s"]))

        parked = []
        for r in parked_rows:
            anchor = r["ended_at"] or r["started_at"]
            # A withheld merge always has an open PR behind it, so it counts
            # as landable even when the ledger has no `push` event for it.
            landable = (bool(r["pushed"]) and not r["merged"]) or str(r["reason"] or "").startswith("merge withheld")
            tier = "landable" if landable else "informational"
            parked.append(
                {
                    "attempt": r["id"],
                    "run": r["run_id"],
                    "n": r["n"],
                    "state": r["state"],
                    "failure_class": r["failure_class"],
                    "reason": r["reason"],
                    "ended_at": _iso(r["ended_at"]),
                    "repo": r["repo"],
                    "issue": r["issue"],
                    "subject": _loads(r["subject"]),
                    "waiting": r["id"] in waiting_parked,
                    "label": (parked_event_by_attempt.get(r["id"]) or {}).get("label"),
                    "labelled": (parked_event_by_attempt.get(r["id"]) or {}).get("labelled"),
                    "age_s": int((now - anchor).total_seconds()) if anchor else None,
                    "tier": tier,
                    "priority": waiting_priority(tier, _loads(r["labels_seen"])),
                }
            )
        parked.sort(key=lambda row: (-row["priority"], -(row["age_s"] or 0)))

        return {
            "now": now.isoformat(),
            "paused": paused,
            "automations": list(await self.kv_get(AUTOMATIONS_KEY, []) or []),
            "draining": bool(await self.kv_get("draining", False)),
            # The last tick's admission verdict (#176): why nothing is admitted,
            # in one row. `None` until the first tick has written it.
            "admission": await self.kv_get(ADMISSION_KEY, None),
            "base_red": list((await self.kv_prefix(BASE_RED_PREFIX)).values()),
            "counts": {r["state"]: int(r["n"]) for r in run_counts},
            "attempt_counts": {r["state"]: int(r["n"]) for r in attempt_counts},
            "work": {
                "state": work_state,
                "running": running_count,
                "queued": queued_count,
                "paused": paused_count,
                "waiting": other_count,
            },
            "waiting": {
                "questions": len(questions),
                "held": len(waiting_held),
                "parked": len(waiting_parked),
                "total": len(questions) + len(waiting_held) + len(waiting_parked),
            },
            "funnel": {k: int(funnel[k] or 0) for k in ("queued", "pr", "approved", "merged")},
            "tokens_per_min": tokens_per_min,
            "failures_today": {r["fc"]: int(r["n"]) for r in failure_rows},
            "evidence_unbound_24h": int(unbound_rows[0]["n"]),
            # #304: artifacts with a gate that passed without doing its whole
            # job in the last 24h — newest first, capped, so `fleet status` can
            # name the degraded checks without a second query.
            "gate_warnings": [
                {
                    "attempt": r["attempt_id"],
                    "run": r["run_id"],
                    "ref": run_ref(r["issue"], _loads(r["subject"])),
                    "name": r["run_name"],
                    "gates": [
                        str(g.get("name"))
                        for g in (_loads(r["payload"]) or {}).get("gates", [])
                        if isinstance(g, dict) and g.get("warned")
                    ],
                    "ts": _iso(r["ts"]),
                }
                for r in gate_warning_rows
            ],
            "heat_24h": heat,
            "kv_reserved": {r["model"]: int(r["reserved"]) for r in reserved},
            "seqs": {r["model"]: int(r["seqs"]) for r in reserved},
            "budget_today": {str(r["tier"]): int(r["total"]) for r in budgets if r["tier"]},
            "credits": [dict(r) for r in credits_rows],
            "models": [self._model(r).model_dump(mode="json") for r in models],
            "questions": questions,
            "held": held,
            "contested": contested,
            "parked": parked,
            "rejected": [
                {
                    "attempt": r["id"],
                    "run": r["run_id"],
                    "n": r["n"],
                    "state": r["state"],
                    "reason": r["reason"],
                    "ended_at": _iso(r["ended_at"]),
                    # True when the loop bought a tier for this rejection; False
                    # when it parked instead (cap spent, or already escalated).
                    "escalated": r["state"] == str(State.ESCALATED),
                }
                for r in rejected_rows
            ],
            "events": [self._event(r).model_dump(mode="json") for r in recent],
            "active": [
                {
                    **self._attempt(r).model_dump(mode="json"),
                    "repo": r["repo"],
                    "issue": r["issue"],
                    "ref": run_ref(r["issue"], _loads(r["subject"])),
                    "name": r["run_name"],
                    "run_workflow": r["workflow"],
                    "last_event": last_by_attempt.get(r["id"]),
                    # `None` means "on the node", which is what `sandbox.mode:
                    # none` is — not "unknown".
                    "sandbox": sandbox_by_attempt.get(r["id"]),
                    # The WIP commit this attempt continues, or `None` (a fresh
                    # start) — cornerstone/fleet#410.
                    "wip_carried": wip_carried_by_attempt.get(r["id"]),
                    # §6a: an active claim overlaps another pod's active claim.
                    "contested": r["id"] in contested,
                    "activity": activity_by_attempt.get(r["id"])
                    or activity_phrase(
                        (last_by_attempt.get(r["id"]) or {}).get("kind"),
                        (last_by_attempt.get(r["id"]) or {}).get("payload"),
                    ),
                }
                for r in active_rows
            ],
        }

    # ================================================================= WP2 additions
    # Appended by the sentinel/loop package (WP2). Everything above this line is
    # WP1's frozen surface; these are additive and used by `reconcile.py` and the
    # HTTP API.

    async def acceptance_plan(self, run_id: str) -> dict[str, Any] | None:
        """Latest saved plan, across retries; unrelated event volume cannot hide it."""
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "SELECT e.payload FROM fleet.events e "
                "JOIN fleet.attempts a ON a.id = e.attempt_id "
                "WHERE a.run_id = $1 AND e.kind = 'evidence' "
                "AND e.payload->>'type' = 'acceptance-plan' "
                "AND e.payload->'ok' = 'true'::jsonb ORDER BY e.id DESC LIMIT 1",
                run_id,
            )
        return dict(_loads(row["payload"])["plan"]) if row else None

    async def list_run_events(
        self,
        run_id: str,
        kind: EventKind | str | Sequence[str] | None = None,
        *,
        limit: int = 200,
    ) -> list[Event]:
        """Events for every attempt of one run, newest first.

        The loop needs a run-wide view for the fingerprint rule ("the same
        failure twice parks the run"), which spans attempts by definition.
        """
        args: list[Any] = [run_id]
        clause = ""
        if kind is not None:
            kinds = [str(kind)] if isinstance(kind, str | EventKind) else [str(k) for k in kind]
            args.append(kinds)
            clause = f"AND e.kind = ANY(${len(args)}) "
        args.append(limit)
        sql = (
            f"SELECT {', '.join('e.' + c.strip() for c in EVENT_COLS.split(','))} "
            f"FROM fleet.events e JOIN fleet.attempts a ON a.id = e.attempt_id "
            f"WHERE a.run_id = $1 {clause}ORDER BY e.id DESC LIMIT ${len(args)}"
        )
        async with self._conn() as conn:
            rows = await conn.fetch(sql, *args)
        return [self._event(r) for r in rows]

    # =========================================================================
    # WP3 addition — pod-to-pod claims (spec §6a, 2026-09-03)
    #
    # Claims are advisory: overlap is visible but never blocks a file write.
    # update_attempt_state releases them transactionally on completion. Reads
    # also exclude finished owners, covering historical unreleased claim rows.
    # =========================================================================

    async def add_claim(
        self,
        attempt_id: str,
        repo: str,
        path_glob: str,
        *,
        note: str | None = None,
        contested: bool = False,
    ) -> Claim:
        """Register a live attempt's claim. Re-claiming the same glob refreshes it."""
        async with self.transaction() as conn:
            # Serialize with finalization's attempt UPDATE: a late tool call
            # cannot insert a claim after the terminal transition released it.
            state = await conn.fetchval("SELECT state FROM fleet.attempts WHERE id = $1 FOR UPDATE", attempt_id)
            if state is None:
                raise StoreError(f"no such attempt: {attempt_id}")
            if state in FINISHED_STATES:
                raise StoreError(f"cannot claim paths for finished attempt: {attempt_id}")
            await conn.execute(
                "UPDATE fleet.claims SET released_at = now() "
                "WHERE attempt_id = $1 AND path_glob = $2 AND released_at IS NULL",
                attempt_id,
                path_glob,
            )
            row = await conn.fetchrow(
                f"INSERT INTO fleet.claims (attempt_id, repo, path_glob, note, contested) "
                f"VALUES ($1, $2, $3, $4, $5) RETURNING {CLAIM_FIELDS}",
                attempt_id,
                repo,
                path_glob,
                _truncate(note),
                contested,
            )
        return self._claim(row)

    async def active_claims(
        self,
        repo: str | None = None,
        *,
        exclude_attempt: str | None = None,
        contested_only: bool = False,
        since: datetime | None = None,
    ) -> list[Claim]:
        """Unreleased claims of live attempts, oldest first, with the run's name.

        The state predicate hides legacy claims without rewriting their audit
        timestamps. New terminal transitions release claims transactionally.
        """
        where = ["c.released_at IS NULL", "a.state <> ALL($1::text[])"]
        args: list[Any] = [list(FINISHED_STATES)]
        if repo is not None:
            args.append(repo)
            where.append(f"c.repo = ${len(args)}")
        if exclude_attempt is not None:
            args.append(exclude_attempt)
            where.append(f"c.attempt_id <> ${len(args)}")
        if contested_only:
            where.append("c.contested")
        if since is not None:
            args.append(since)
            where.append(f"c.created_at > ${len(args)}")
        sql = (
            f"SELECT {CLAIM_COLS}, a.run_id AS run_id, r.name AS run_name "
            f"FROM fleet.claims c "
            f"JOIN fleet.attempts a ON a.id = c.attempt_id "
            f"JOIN fleet.runs r ON r.id = a.run_id "
            f"WHERE {' AND '.join(where)} ORDER BY c.id"
        )
        async with self._conn() as conn:
            rows = await conn.fetch(sql, *args)
        return [self._claim(r) for r in rows]

    async def contested_claims(self) -> dict[str, list[dict[str, Any]]]:
        """attempt_id -> the other pods whose active claim overlaps one of its own (spec §6a).

        This is the data behind the panel's `⚑ contested` flag. An attempt is
        contested when one of its active claims `globs_overlap`s an active claim
        of a different attempt in the same repo — the same over-eager rule the
        `claim` tool applies at write time, so the panel and the tool never
        disagree about what counts as contested.
        """
        # Imported here, not at module top: `coord_ops` imports `Claim` from
        # this module, and the WP1 section above must not drag in the tool layer.
        from fleet.mcp_tools.coord_ops import globs_overlap

        by_attempt: dict[str, list[dict[str, Any]]] = {}
        claims = await self.active_claims()
        for i, a in enumerate(claims):
            for b in claims[i + 1 :]:
                if a.attempt_id == b.attempt_id or a.repo != b.repo:
                    continue
                if not globs_overlap(a.path_glob, b.path_glob):
                    continue
                by_attempt.setdefault(a.attempt_id, []).append(
                    {
                        "attempt": b.attempt_id,
                        "run": b.run_id,
                        "name": b.run_name,
                        "path_glob": b.path_glob,
                        "note": b.note,
                    }
                )
                by_attempt.setdefault(b.attempt_id, []).append(
                    {
                        "attempt": a.attempt_id,
                        "run": a.run_id,
                        "name": a.run_name,
                        "path_glob": a.path_glob,
                        "note": a.note,
                    }
                )
        # One entry per *pod*, not per overlapping glob pair: several globs can
        # put the same partner on screen twice, and the panel lists pods.
        return {
            attempt_id: [p for j, p in enumerate(partners) if p["attempt"] not in {q["attempt"] for q in partners[:j]}]
            for attempt_id, partners in by_attempt.items()
        }

    async def release_claims(self, attempt_id: str, path_globs: Sequence[str] | None = None) -> int:
        """Release an attempt's claims (all of them, or just the named globs)."""
        sql = "UPDATE fleet.claims SET released_at = now() WHERE attempt_id = $1 AND released_at IS NULL"
        args: list[Any] = [attempt_id]
        if path_globs is not None:
            args.append([str(g) for g in path_globs])
            sql += " AND path_glob = ANY($2)"
        async with self._conn() as conn:
            tag = await conn.execute(sql, *args)
        return int(str(tag).rsplit(" ", 1)[-1] or 0)

    async def run_document(self, ref: str) -> dict[str, Any] | None:
        """One job, whole: the run, its route, every attempt, the events that
        moved it, its PRs, question history and child issues — what
        `fleet graph <job>` draws as a flow.

        ``ref`` is a run id (`7b86`), an issue (`#1572`, `1572`) or
        `owner/repo#1572`. An issue resolves to its newest run.
        """
        ref = ref.strip()
        async with self._conn() as conn:
            run_row = None
            m = re.fullmatch(r"(?:(?P<repo>[^#\s]+/[^#\s]+))?#?(?P<issue>\d+)", ref)
            if m and (m.group("repo") or not re.fullmatch(r"[0-9a-f]{4}", ref)):
                where, args = ["issue = $1"], [int(m.group("issue"))]
                if m.group("repo"):
                    args.append(m.group("repo"))
                    where.append("repo = $2")
                run_row = await conn.fetchrow(
                    f"SELECT {RUN_COLS} FROM fleet.runs WHERE {' AND '.join(where)} "
                    "ORDER BY (closed_at IS NULL) DESC, id DESC LIMIT 1",
                    *args,
                )
            if run_row is None:
                run_row = await conn.fetchrow(f"SELECT {RUN_COLS} FROM fleet.runs WHERE id = $1", ref)
            if run_row is None:
                return None
            run = self._run(run_row)
            # A subject-keyed run has no issue and therefore no route row; the
            # query would match every route whose issue is NULL, which is none,
            # but asking Postgres to prove that on every read is pointless.
            route_row = (
                await conn.fetchrow(
                    f"SELECT {ROUTE_COLS} FROM fleet.routes WHERE repo = $1 AND issue = $2 ORDER BY id DESC LIMIT 1",
                    run.repo,
                    run.issue,
                )
                if run.issue is not None
                else None
            )
            attempt_rows = await conn.fetch(
                f"SELECT {ATTEMPT_COLS} FROM fleet.attempts WHERE run_id = $1 ORDER BY n", run.id
            )
            ids = [r["id"] for r in attempt_rows]
            event_rows = await conn.fetch(
                "SELECT id, attempt_id, ts, kind, payload FROM fleet.events "
                "WHERE attempt_id = ANY($1) AND kind NOT IN ('budget', 'lease') ORDER BY id",
                ids,
            )
        events = [self._event(r).model_dump(mode="json") for r in event_rows]
        pr_rows = [r for r in event_rows if r["kind"] in ("push", "ci", "merge")]
        children = [
            {
                "attempt_id": r["attempt_id"],
                "run": run.id,
                "parent_issue": run.issue,
                "issue": (_loads(r["payload"]) or {}).get("issue"),
            }
            for r in event_rows
            if r["kind"] == "tool.call"
            and (_loads(r["payload"]) or {}).get("tool") == "gitea.issue.create"
            and (_loads(r["payload"]) or {}).get("issue") is not None
        ]
        # The delivered artifact of an `extract` run (#222): the newest
        # `artifact` event on the run, which is what a submitter polls for.
        artifact = next(
            (dict(_loads(r["payload"]) or {}) for r in reversed(event_rows) if r["kind"] == EventKind.ARTIFACT),
            None,
        )
        return {
            "now": datetime.now(UTC).isoformat(),
            "run": run.model_dump(mode="json"),
            "ref": run.ref,
            "artifact": artifact,
            "route": self._route(route_row).model_dump(mode="json") if route_row else None,
            "attempts": [self._attempt(r).model_dump(mode="json") for r in attempt_rows],
            "events": events,
            "prs": [p for _, p in sorted(prs_from_rows(pr_rows).items())],
            "questions": [
                {**e["payload"], **question_metadata(e["payload"]), "attempt_id": e["attempt_id"], "ts": e["ts"],
                 "q_class": e["payload"].get("class", e["payload"].get("q_class", ""))}
                for e in events if e["kind"] == "question"
            ],
            "child_issues": children,
        }

    async def graph_snapshot(
        self, repo: str | None = None, *, include_ended_since: datetime | None = None
    ) -> dict[str, Any]:
        """Everything `fleet graph` draws: pods and what they are attached to.

        The shape is a set of flat, JSON-able lists that the renderer joins on
        ids — nodes, models, attempts, claims, PRs, questions and child issues.
        Nesting it here would bake one view's tree into the ledger; the tree
        (and the DOT graph) is a rendering decision, made in `cli/graph.py`.

        Non-terminal attempts always appear. `include_ended_since` additionally
        keeps attempts that *finished* after that moment, which is what
        `fleet graph --all` asks for so a run that merged an hour ago is still
        on the picture. An attempt that still has an open question is kept even
        when it has finished: hiding it is how a declined pod with three
        Corner questions vanished from `fleet graph --fleet`.
        """
        now = datetime.now(UTC)
        questions = await self.list_open_questions()
        live = "a.state <> ALL($1::text[])"
        where = [f"({live} OR a.ended_at > $2)" if include_ended_since is not None else live]
        args: list[Any] = [list(FINISHED_STATES)]
        if include_ended_since is not None:
            args.append(include_ended_since)
        if repo is not None:
            args.append(repo)
            where.append(f"r.repo = ${len(args)}")
        attempt_select = (
            f"SELECT {', '.join('a.' + c.strip() for c in ATTEMPT_COLS.split(','))}, "
            "r.repo, r.issue, r.workflow, r.name AS run_name "
            "FROM fleet.attempts a JOIN fleet.runs r ON r.id = a.run_id"
        )
        async with self._conn() as conn:
            attempt_rows = await conn.fetch(
                f"""
                SELECT {", ".join("a." + c.strip() for c in ATTEMPT_COLS.split(","))},
                       r.repo, r.issue, r.subject, r.workflow, r.name AS run_name
                FROM fleet.attempts a JOIN fleet.runs r ON r.id = a.run_id
                WHERE {" AND ".join(where)}
                ORDER BY a.run_id, a.n
                """,
                *args,
            )
            ids = [r["id"] for r in attempt_rows]
            wanted = {q.attempt_id for q in questions if q.attempt_id and (repo is None or q.repo == repo)}
            missing = [aid for aid in wanted if aid not in ids]
            if missing:
                extra = await conn.fetch(f"{attempt_select} WHERE a.id = ANY($1) ORDER BY a.run_id, a.n", missing)
                attempt_rows = list(attempt_rows) + list(extra)
                ids = [r["id"] for r in attempt_rows]
            models = await conn.fetch(f"SELECT {MODEL_COLS} FROM fleet.models ORDER BY name")
            # One query per table, keyed on the attempts we already have: the
            # renderer never goes back to the ledger for a pod's detail.
            claim_rows = await conn.fetch(
                "SELECT attempt_id, repo, path_glob, contested FROM fleet.claims "
                "WHERE released_at IS NULL AND attempt_id = ANY($1) ORDER BY id",
                ids,
            )
            pr_rows = await conn.fetch(
                "SELECT attempt_id, id, kind, payload FROM fleet.events "
                "WHERE attempt_id = ANY($1) AND kind IN ('push', 'ci', 'merge') ORDER BY id",
                ids,
            )
            child_rows = await conn.fetch(
                "SELECT attempt_id, payload FROM fleet.events "
                "WHERE attempt_id = ANY($1) AND kind = 'tool.call' "
                "AND payload->>'tool' = 'gitea.issue.create' AND payload ? 'issue' ORDER BY id",
                ids,
            )

        attempts = [
            {
                **self._attempt(r).model_dump(mode="json"),
                "repo": r["repo"],
                "issue": r["issue"],
                "ref": run_ref(r["issue"], _loads(r["subject"])),
                "name": r["run_name"],
                "run_workflow": r["workflow"],
            }
            for r in attempt_rows
        ]
        run_of = {r["id"]: r["run_id"] for r in attempt_rows}
        issue_of = {r["id"]: r["issue"] for r in attempt_rows}

        prs = prs_from_rows(pr_rows)

        return {
            "now": now.isoformat(),
            "nodes": [{"node": n} for n in sorted({str(r["node"]) for r in attempt_rows if r["node"]})],
            "models": [self._model(r).model_dump(mode="json") for r in models],
            "attempts": attempts,
            "claims": [
                {
                    "attempt_id": r["attempt_id"],
                    "repo": r["repo"],
                    "path_glob": r["path_glob"],
                    "contested": bool(r["contested"]),
                }
                for r in claim_rows
            ],
            "prs": [prs[key] for key in sorted(prs)],
            "questions": [q.model_dump(mode="json") for q in questions if q.attempt_id in ids],
            "child_issues": [
                {
                    "attempt_id": r["attempt_id"],
                    "run": run_of.get(r["attempt_id"]),
                    "parent_issue": issue_of.get(r["attempt_id"]),
                    "issue": (_loads(r["payload"]) or {}).get("issue"),
                }
                for r in child_rows
            ],
        }

    @staticmethod
    def _claim(row: asyncpg.Record) -> Claim:
        keys = row.keys()
        return Claim(
            id=row["id"],
            attempt_id=row["attempt_id"],
            repo=row["repo"],
            path_glob=row["path_glob"],
            note=row["note"],
            contested=row["contested"],
            created_at=row["created_at"],
            released_at=row["released_at"],
            run_id=row["run_id"] if "run_id" in keys else None,
            run_name=row["run_name"] if "run_name" in keys else None,
        )


    async def crew_root(self, run_id: str) -> str:
        """Stable scope for all tasks/advisors, including nested child runs."""
        seen: set[str] = set()
        current = run_id
        while current not in seen:
            seen.add(current)
            run = await self.get_run(current)
            if run is None:
                raise StoreError(f"unknown run {current}")
            if run.parent_run_id is None:
                return current
            current = run.parent_run_id
        raise StoreError("cyclic crew parent relationship")

    @contextlib.asynccontextmanager
    async def crew_lock(self, run_id: str):
        """Serialize graph dispatch and operator transitions across daemons."""
        async with self.transaction() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", f"crew:{run_id}")
            yield

    async def initialize_crew(self, run_id: str, tasks: list[dict]) -> None:
        async with self.transaction() as conn:
            for task in tasks:
                await conn.execute(
                    "INSERT INTO fleet.crew_tasks(parent_run_id, task_id, spec) "
                    "VALUES ($1, $2, $3::jsonb) ON CONFLICT DO NOTHING",
                    run_id, task["id"], _dumps(task),
                )

    async def list_crew_tasks(self, parent_run_id: str) -> list[dict]:
        async with self._conn() as conn:
            rows = await conn.fetch(
                "SELECT * FROM fleet.crew_tasks WHERE parent_run_id = $1 ORDER BY task_id", parent_run_id
            )
        return [{**dict(row), "spec": _loads(row["spec"]), "inputs": _loads(row["inputs"])} for row in rows]

    async def update_crew_task(self, parent_run_id: str, task_id: str, *, state: str,
                               child_run_id: str | None = None, accepted_sha: str | None = None,
                               inputs: dict | None = None, reason: str | None = None) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                "UPDATE fleet.crew_tasks SET state=$3, child_run_id=COALESCE($4,child_run_id), "
                "accepted_sha=COALESCE($5,accepted_sha), inputs=COALESCE($6::jsonb,inputs), reason=$7, "
                "updated_at=now() WHERE parent_run_id=$1 AND task_id=$2",
                parent_run_id, task_id, state, child_run_id, accepted_sha,
                _dumps(inputs) if inputs is not None else None, clean_nul(reason),
            )
            await self.add_event(None, "crew.task", {"run": parent_run_id, "task": task_id,
                                                     "state": state, "reason": reason, "sha": accepted_sha})

    async def invalidate_crew_task(self, parent_run_id: str, task_id: str, reason: str) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                "UPDATE fleet.crew_tasks SET state='invalidated',accepted_sha=NULL,reason=$3,updated_at=now() "
                "WHERE parent_run_id=$1 AND task_id=$2", parent_run_id, task_id, clean_nul(reason),
            )
            await self.add_event(None, "crew.invalidate", {"run": parent_run_id, "task": task_id, "reason": reason})

    async def crew_usage(self, run_id: str) -> dict[str, int]:
        async with self._conn() as conn:
            row = await conn.fetchrow(
                "WITH RECURSIVE members AS (SELECT id FROM fleet.runs WHERE id=$1 UNION ALL "
                "SELECT r.id FROM fleet.runs r JOIN members m ON r.parent_run_id=m.id) "
                "SELECT COALESCE(sum(tokens_in+tokens_out+tokens_cache),0)::bigint AS tokens, "
                "COALESCE(sum(CASE WHEN started_at IS NOT NULL AND ended_at IS NULL "
                "THEN GREATEST(wall_s, EXTRACT(EPOCH FROM (now()-started_at))) "
                "ELSE wall_s END),0)::bigint AS wall_s FROM fleet.attempts "
                "WHERE run_id IN (SELECT id FROM members)", run_id,
            )
        return dict(row)

    async def crew_snapshot(self, run_id: str) -> dict[str, Any]:
        root = await self.crew_root(run_id)
        run = await self.get_run(root)
        tasks = await self.list_crew_tasks(root)
        for task in tasks:
            attempts = await self.list_attempts(run_id=task["child_run_id"]) if task["child_run_id"] else []
            task["attempts"] = [a.model_dump(mode="json") for a in attempts]
            task["updated_at"] = _iso(task["updated_at"])
        return {"crew": root, "run": run.model_dump(mode="json"), "tasks": tasks,
                "usage": await self.crew_usage(root), "control": await self.kv_get(f"crew.control:{root}", {})}


class Claim(BaseModel):
    """One row of `fleet.claims` (spec §6a), with its run's panel name when joined."""

    id: int | None = None
    attempt_id: str
    repo: str
    path_glob: str
    note: str | None = None
    contested: bool = False
    created_at: datetime | None = None
    released_at: datetime | None = None
    run_id: str | None = None
    run_name: str | None = None


__all__ = [
    "BASE_RED_PREFIX",
    "BASE_WATCH_PREFIX",
    "BranchConflict",
    "Claim",
    "Origin",
    "Schedule",
    "ConflictError",
    "PRIORITY_FALLBACK_RANK",
    "PRIORITY_LABEL_RANK",
    "RunConflict",
    "Store",
    "StoreError",
    "AUTOMATIONS_KEY",
    "TICK_KEY",
    "TICK_REPORT_KEY",
    "ADMISSION_KEY",

    "WORKDIR_USAGE_KEY",
    "TICK_ERROR_KEY",
    "TICK_ERROR_STALE_S",
    "fresh_tick_error",

    "prs_from_rows",

    "TIER_RANK",
    "priority_label_rank",
    "waiting_priority",

    "base_red_key",
    "base_watch_key",
]
