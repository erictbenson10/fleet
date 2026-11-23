"""Durable crew messages: task identity survives replacement pod attempts.

Delivery records a tool boundary; only an explicit acknowledgment consumes a
message. A replacement attempt receives every still-unacknowledged message.
"""

from __future__ import annotations

import json
from typing import Any

from fleet.db import clean_nul


def _view(row: Any) -> dict[str, Any]:
    result = dict(row)
    if isinstance(result.get("payload"), str):
        result["payload"] = json.loads(result["payload"])
    for name in ("created_at", "delivered_at", "acknowledged_at"):
        if result.get(name) is not None:
            result[name] = result[name].isoformat()
    return result


class CrewMessageStore:
    """Store mixin; all authorization derives from persisted run membership."""

    async def crew_identity(self, run_id: str) -> tuple[str, str]:
        run = await self.get_run(run_id)
        if run is None:
            raise ValueError("unknown sender run")
        parts = []
        seen = set()
        while run.parent_run_id:
            if run.id in seen:
                raise ValueError("cycle in crew membership")
            seen.add(run.id)
            parts.append(run.task_id or run.id)
            run = await self.get_run(run.parent_run_id)
            if run is None:
                raise ValueError("missing crew parent")
        return run.id, "/".join(reversed(parts)) or "coordinator"

    async def crew_members(self, crew_id: str) -> list[dict[str, Any]]:
        async with self._conn() as conn:
            rows = await conn.fetch(
                """WITH RECURSIVE members AS (
                    SELECT id, parent_run_id, ''::text AS path, state FROM fleet.runs WHERE id=$1
                    UNION ALL
                    SELECT r.id,r.parent_run_id,
                           CASE WHEN m.path='' THEN coalesce(r.task_id,r.id)
                                ELSE m.path || '/' || coalesce(r.task_id,r.id) END,r.state
                    FROM fleet.runs r JOIN members m ON r.parent_run_id=m.id
                ), roster AS (
                    SELECT id AS run_id, CASE WHEN path='' THEN 'coordinator' ELSE path END AS task_id,
                           state FROM members
                    UNION ALL
                    SELECT t.child_run_id,
                           CASE WHEN m.path='' THEN t.task_id ELSE m.path || '/' || t.task_id END,
                           t.state
                    FROM fleet.crew_tasks t JOIN members m ON t.parent_run_id=m.id
                    WHERE t.child_run_id IS NULL AND NOT EXISTS (
                        SELECT 1 FROM fleet.runs r WHERE r.parent_run_id=t.parent_run_id AND r.task_id=t.task_id
                    )
                ) SELECT * FROM roster ORDER BY task_id""",
                crew_id,
            )
        return [dict(r) for r in rows]

    async def send_crew_message(
        self,
        attempt_id: str,
        text: str,
        *,
        recipient: str | None = None,
        kind: str = "message",
        payload: dict[str, Any] | None = None,
        reply_to: int | None = None,
        client_key: str | None = None,
    ) -> dict[str, Any]:
        # NULs in pod text cannot reach the text column (or the jsonb payload):
        # strip them at the boundary, and let the client_key idempotency check
        # compare the same sanitized text it will store.
        text, payload = clean_nul(text), clean_nul(payload)
        attempt = await self.get_attempt(attempt_id)
        if attempt is None:
            raise ValueError("unknown sender attempt")
        crew_id, sender_task = await self.crew_identity(attempt.run_id)
        members = await self.crew_members(crew_id)
        recipient_task = None
        if recipient is not None:
            matched = [m for m in members if recipient in (m["task_id"], m["run_id"])]
            if not matched:
                target = await self.get_attempt(recipient)
                matched = [m for m in members if target is not None and target.run_id == m["run_id"]]
            if len(matched) != 1:
                raise ValueError("recipient must identify one task in your current crew")
            recipient_task = matched[0]["task_id"]
        recipients = (
            [recipient_task] if recipient_task else [m["task_id"] for m in members if m["task_id"] != sender_task]
        )
        async with self.transaction() as conn:
            # One crew lock keeps id order equal to commit order; a paginated
            # inbox cannot advance past a message that has not committed yet.
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", f"crew-messages:{crew_id}")
            thread_id = None
            if reply_to is not None:
                parent = await conn.fetchrow(
                    """SELECT m.* FROM fleet.crew_messages m
                       WHERE m.id=$1 AND m.crew_id=$2 AND (m.sender_task_id=$3 OR EXISTS (
                           SELECT 1 FROM fleet.crew_receipts r
                           WHERE r.message_id=m.id AND r.recipient_task_id=$3))""",
                    reply_to,
                    crew_id,
                    sender_task,
                )
                if parent is None:
                    raise ValueError("reply target is not a message available to this task")
                thread_id = parent["thread_id"] or parent["id"]
            if client_key:
                existing = await conn.fetchrow(
                    "SELECT * FROM fleet.crew_messages WHERE crew_id=$1 AND sender_task_id=$2 AND client_key=$3",
                    crew_id,
                    sender_task,
                    client_key,
                )
                if existing:
                    prior = _view(existing)
                    expected = (text, recipient_task, kind, payload or {}, reply_to)
                    actual = (
                        prior["text"],
                        prior["recipient_task_id"],
                        prior["kind"],
                        prior["payload"],
                        prior["reply_to"],
                    )
                    if actual != expected:
                        raise ValueError("client_key already belongs to a different message")
                    return prior
            row = await conn.fetchrow(
                """INSERT INTO fleet.crew_messages
                   (crew_id,sender_run_id,sender_task_id,sender_attempt_id,scope,recipient_task_id,
                    kind,text,payload,reply_to,thread_id,client_key)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12) RETURNING *""",
                crew_id,
                attempt.run_id,
                sender_task,
                attempt_id,
                "task" if recipient_task else "crew",
                recipient_task,
                kind,
                text,
                json.dumps(payload or {}),
                reply_to,
                thread_id,
                client_key,
            )
            await conn.execute(
                "UPDATE fleet.crew_messages SET thread_id=id WHERE id=$1 AND thread_id IS NULL", row["id"]
            )
            for task_id in recipients:
                await conn.execute(
                    "INSERT INTO fleet.crew_receipts(message_id,recipient_task_id) VALUES ($1,$2)",
                    row["id"],
                    task_id,
                )
            result = _view(row)
            result["thread_id"] = thread_id or row["id"]
            return result

    async def crew_inbox(
        self,
        attempt_id: str,
        *,
        after: int = 0,
        limit: int = 20,
        undelivered_only: bool = False,
        include_acknowledged: bool = False,
    ) -> dict[str, Any]:
        if not 1 <= limit <= 100 or after < 0:
            raise ValueError("limit must be 1..100 and cursor must be nonnegative")
        attempt = await self.get_attempt(attempt_id)
        if attempt is None:
            raise ValueError("unknown recipient attempt")
        crew_id, task_id = await self.crew_identity(attempt.run_id)
        async with self.transaction() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", f"crew-messages:{crew_id}")
            rows = await conn.fetch(
                """SELECT m.*,r.delivered_at,r.delivered_attempt_id,r.acknowledged_at,r.disposition,r.reason
                   FROM fleet.crew_messages m JOIN fleet.crew_receipts r ON r.message_id=m.id
                   WHERE m.crew_id=$1 AND r.recipient_task_id=$2 AND m.id>$3
                     AND ($4 OR r.acknowledged_at IS NULL)
                     AND (NOT $5 OR r.delivered_attempt_id IS DISTINCT FROM $6)
                   ORDER BY m.id LIMIT $7""",
                crew_id,
                task_id,
                after,
                include_acknowledged,
                undelivered_only,
                attempt_id,
                limit + 1,
            )
            page = rows[:limit]
            messages = []
            for row in page:
                receipt = await conn.fetchrow(
                    """UPDATE fleet.crew_receipts SET delivered_at=now(),delivered_attempt_id=$3
                       WHERE message_id=$1 AND recipient_task_id=$2
                       RETURNING delivered_at,delivered_attempt_id""",
                    row["id"],
                    task_id,
                    attempt_id,
                )
                messages.append({**_view(row), **_view(receipt)})
        return {
            "crew_id": crew_id,
            "task_id": task_id,
            "messages": messages,
            "cursor": page[-1]["id"] if page else after,
            "has_more": len(rows) > limit,
        }

    async def acknowledge_crew_message(
        self,
        attempt_id: str,
        message_id: int,
        *,
        disposition: str = "acknowledged",
        reason: str = "",
    ) -> dict[str, Any]:
        # The receipt's `reason` is a text column: sanitize like the message body.
        reason = clean_nul(reason)
        attempt = await self.get_attempt(attempt_id)
        if attempt is None:
            raise ValueError("unknown recipient attempt")
        crew_id, task_id = await self.crew_identity(attempt.run_id)
        async with self.transaction() as conn:
            row = await conn.fetchrow(
                """SELECT m.kind,r.* FROM fleet.crew_messages m JOIN fleet.crew_receipts r ON r.message_id=m.id
                   WHERE m.id=$1 AND m.crew_id=$2 AND r.recipient_task_id=$3 FOR UPDATE OF r""",
                message_id,
                crew_id,
                task_id,
            )
            if row is None:
                raise ValueError("message is not addressed to this task")
            if disposition not in ("acknowledged", "accepted", "rejected"):
                raise ValueError("invalid acknowledgment disposition")
            if row["kind"] == "handoff" and disposition == "acknowledged":
                raise ValueError("handoffs need explicit acceptance or rejection using crew.respond")
            if row["kind"] != "handoff" and disposition != "acknowledged":
                raise ValueError("ordinary messages cannot accept or reject work")
            if disposition != "acknowledged" and not reason.strip():
                raise ValueError("handoff response requires a reason")
            if row["acknowledged_at"] is not None:
                if row["disposition"] != disposition or row["reason"] != reason:
                    raise ValueError("message already acknowledged with a different decision")
                return _view(row)
            if row["delivered_attempt_id"] != attempt_id:
                raise ValueError("read this message in crew.inbox before acknowledging it")
            receipt = await conn.fetchrow(
                """UPDATE fleet.crew_receipts SET acknowledged_at=now(),disposition=$3,reason=$4
                   WHERE message_id=$1 AND recipient_task_id=$2 RETURNING *""",
                message_id,
                task_id,
                disposition,
                reason,
            )
        return _view(receipt)

    async def crew_message_status(self, run_id: str, message_id: int) -> dict[str, Any]:
        crew_id, task_id = await self.crew_identity(run_id)
        async with self._conn() as conn:
            row = await conn.fetchrow(
                """SELECT m.* FROM fleet.crew_messages m WHERE m.id=$1 AND m.crew_id=$2
                   AND (m.sender_task_id=$3 OR EXISTS (SELECT 1 FROM fleet.crew_receipts r
                       WHERE r.message_id=m.id AND r.recipient_task_id=$3))""",
                message_id,
                crew_id,
                task_id,
            )
            if row is None:
                raise ValueError("message is not available to this task")
            receipts = await conn.fetch(
                "SELECT * FROM fleet.crew_receipts WHERE message_id=$1 ORDER BY recipient_task_id",
                message_id,
            )
        return {"message": _view(row), "receipts": [_view(r) for r in receipts]}

    async def pending_input_handoffs(self, run_id: str) -> list[dict[str, Any]]:
        """Missing/unaccepted downstream handoffs for the exact dependency revisions."""
        run = await self.get_run(run_id)
        if run is None:
            return [{"reason": "missing receiving run"}]
        inputs = run.overrides.get("crew_inputs", {})
        if not inputs:
            return []
        crew_id, task_id = await self.crew_identity(run_id)
        prefix = task_id.rsplit("/", 1)[0] + "/" if "/" in task_id else ""
        pending = []
        async with self._conn() as conn:
            for dependency, sha in inputs.items():
                row = await conn.fetchrow(
                    """SELECT m.id,r.disposition,r.reason FROM fleet.crew_messages m
                       JOIN fleet.crew_receipts r ON r.message_id=m.id
                       WHERE m.crew_id=$1 AND m.sender_task_id=$2 AND r.recipient_task_id=$3
                         AND m.kind='handoff' AND m.payload->>'sha'=$4
                       ORDER BY m.id DESC LIMIT 1""",
                    crew_id,
                    prefix + dependency,
                    task_id,
                    sha,
                )
                if row is None or row["disposition"] != "accepted":
                    pending.append(
                        {
                            "task_id": dependency,
                            "sha": sha,
                            "message_id": row["id"] if row else None,
                            "reason": (row["reason"] or "handoff awaits explicit acceptance")
                            if row
                            else "missing pinned handoff",
                        }
                    )
        return pending
