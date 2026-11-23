"""Private application payloads; scheduling/leases/usage stay in Fleet's ledger."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime

from fleet.application_profiles import MAX_OUTPUT_TOKENS, TOOL, WORKFLOW, ApplicationRequest
from fleet.model import TERMINAL_STATES, EventKind, Outcome, Policy, State


def decoded(value):
    return json.loads(value) if isinstance(value, str) else value


class ApplicationConflict(ValueError):
    pass


class ExecutionLost(RuntimeError):
    pass


class ApplicationStore:
    def __init__(self, store):
        self.store = store

    async def submit(self, request: ApplicationRequest, cfg):
        body = request.model_dump(mode="json")
        digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        async with self.store.transaction() as conn:
            # Serializes idempotency and the bounded queue across API processes.
            await conn.execute("SELECT pg_advisory_xact_lock(8301, 1)")
            row = await conn.fetchrow(
                "SELECT run_id, digest FROM fleet.application_requests WHERE request_id=$1", request.request_id
            )
            if row:
                if row["digest"] != digest:
                    raise ApplicationConflict("request_id already names different input")
                return await self.store.get_run(row["run_id"]), False
            count = await conn.fetchval(
                "SELECT count(*) FROM fleet.application_requests p JOIN fleet.runs r ON r.id=p.run_id "
                "WHERE r.closed_at IS NULL"
            )
            if count >= cfg.applications.max_pending:
                raise ApplicationConflict("application queue is full")
            run = await self.store.create_run(
                cfg.applications.repo, None, WORKFLOW, name=request.profile,
                subject={"kind": "application", "ref": request.request_id},
                overrides={"model": cfg.applications.model, "by": "application:corner"},
            )
            await conn.execute(
                "INSERT INTO fleet.application_requests(run_id, request_id, digest, body) VALUES($1,$2,$3,$4::jsonb)",
                run.id, request.request_id, digest, json.dumps(body),
            )
            await self.new_attempt(run, request, cfg)
            return run, True

    async def new_attempt(self, run, request, cfg, *, policy=None):
        attempt = await self.store.create_attempt(
            run.id, harness="application", prompt_version=request.prompt_version,
            policy=policy or Policy(tools=list(cfg.applications.tools), wall_s=cfg.applications.wall_s),
        )
        async with self.store.transaction() as conn:
            await conn.execute("INSERT INTO fleet.application_executions(attempt_id) VALUES($1)", attempt.id)
            await self.event(attempt.id, "queued", {"attempt": attempt.id})
        return attempt

    async def retry(self, run_id, after_attempt, cfg):
        async with self.store.transaction() as conn:
            await conn.fetchrow("SELECT id FROM fleet.runs WHERE id=$1 FOR UPDATE", run_id)
            request = await self.request(run_id)
            run = await self.store.get_run(run_id)
            if request is None or run is None:
                raise ApplicationConflict("application run not found")
            attempts = await self.store.list_attempts(run_id=run_id)
            latest = max(attempts, key=lambda a: a.n)
            if after_attempt not in {a.id for a in attempts}:
                raise ApplicationConflict("after_attempt is not part of this run")
            if latest.id != after_attempt:
                return latest  # the same retry was already submitted
            if latest.state not in TERMINAL_STATES or latest.state is State.DONE:
                raise ApplicationConflict("only failed or interrupted attempts can be retried")
            if latest.policy.paused:
                raise ApplicationConflict("application attempt is deliberately paused")
            if latest.n >= min(cfg.applications.max_attempts, cfg.budgets.per_run.attempts):
                raise ApplicationConflict("application retry budget exhausted")
            # A retry cannot grant back a tool or budget withdrawn by policy.
            attempt = await self.new_attempt(run, request, cfg, policy=latest.policy)
            await self.store.set_run_state(run.id, State.QUEUED, close=False)
            await self.event(attempt.id, "retry", {"previous_attempt": latest.id})
            return attempt

    async def request(self, run_id):
        async with self.store.transaction() as conn:
            body = await conn.fetchval("SELECT body FROM fleet.application_requests WHERE run_id=$1", run_id)
        return ApplicationRequest.model_validate(decoded(body)) if body else None

    async def event(self, attempt_id, kind, body):
        async with self.store.transaction() as conn:
            return await conn.fetchval(
                "INSERT INTO fleet.application_events(attempt_id,kind,body) VALUES($1,$2,$3::jsonb) RETURNING id",
                attempt_id, kind, json.dumps(body),
            )

    async def begin(self, attempt):
        token = uuid.uuid4().hex
        async with self.store.transaction() as conn:
            row = await conn.fetchrow(
                "UPDATE fleet.application_executions x SET token=$2, generation=generation+1, "
                "started_at=now(), ended_at=NULL, result=NULL, error=NULL FROM fleet.attempts a "
                "WHERE x.attempt_id=$1 AND a.id=x.attempt_id AND a.state='running' AND a.lease_expires >= now() "
                "RETURNING x.generation", attempt.id, token,
            )
            if not row:
                raise ExecutionLost("application lease is no longer live")
            await self.event(attempt.id, "running", {
                "generation": row["generation"], "model_deployment": attempt.model_name, "tool": TOOL,
            })
        return token

    async def guard(self, attempt_id, token):
        # The caller holds a transaction until its corresponding payload/state
        # write completes. A stale worker cannot publish after a newer claim.
        async with self.store.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT x.token,a.state,a.lease_expires FROM fleet.application_executions x "
                "JOIN fleet.attempts a ON a.id=x.attempt_id WHERE a.id=$1 FOR UPDATE OF x,a", attempt_id,
            )
            if (not row or row["token"] != token or row["state"] != "running"
                    or row["lease_expires"] is None or row["lease_expires"] < datetime.now(UTC)):
                raise ExecutionLost("application execution or lease was superseded")

    async def append(self, attempt_id, token, kind, body):
        async with self.store.transaction():
            await self.guard(attempt_id, token)
            await self.event(attempt_id, kind, body)

    async def finish(self, attempt, token, *, result=None, error=None, tokens=(0, 0), input_weight=1.0):
        async with self.store.transaction() as conn:
            await self.guard(attempt.id, token)
            await conn.execute(
                "UPDATE fleet.application_executions SET result=$2::jsonb,error=$3::jsonb,ended_at=now() "
                "WHERE attempt_id=$1", attempt.id, json.dumps(result), json.dumps(error),
            )
            await self.store.add_tokens(attempt.id, *tokens, input_weight=input_weight)
            await self.event(attempt.id, "failed" if error else "completed", error or result)
            await self.store.add_event(attempt.id, EventKind.TOOL_CALL, {
                "tool": TOOL, "ok": error is None, "application": True,
                "error_code": error.get("code") if error else None,
            })
            await self.store.update_attempt_state(
                attempt.id, State.PARKED if error else State.DONE,
                outcome=Outcome.ERROR if error else Outcome.DONE,
                reason=error.get("message", "application failed") if error else None,
            )

    async def interrupt(self, attempt, reason, *, expired=False, input_weight=1.0):
        """Close a lost/cancelled generation once; retries get a new attempt id."""
        async with self.store.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT x.*,a.state,a.lease_expires FROM fleet.application_executions x "
                "JOIN fleet.attempts a ON a.id=x.attempt_id WHERE a.id=$1 FOR UPDATE OF x,a", attempt.id,
            )
            if row is None or row["state"] not in {"queued", "admitted", "running"}:
                return False
            if expired and (row["lease_expires"] is None or row["lease_expires"] >= datetime.now(UTC)):
                return False
            error = {"code": "interrupted", "message": reason, "usage_basis": "estimated_upper_bound"}
            if row["started_at"] is not None:
                request = await self.request(attempt.run_id)
                await self.store.add_tokens(
                    attempt.id, request.reservation() - 8192, MAX_OUTPUT_TOKENS, input_weight=input_weight
                )
            await conn.execute(
                "UPDATE fleet.application_executions SET error=$2::jsonb,ended_at=now() WHERE attempt_id=$1",
                attempt.id, json.dumps(error),
            )
            await self.event(attempt.id, "failed", error)
            await self.store.update_attempt_state(
                attempt.id, State.PARKED, outcome=Outcome.INTERRUPTED, reason=reason
            )
            return True

    async def expire_queue(self, attempt, queue_s):
        async with self.store.transaction() as conn:
            expired = await conn.fetchval(
                "SELECT x.queued_at < now()-make_interval(secs => $2::double precision) "
                "FROM fleet.application_executions x JOIN fleet.attempts a ON a.id=x.attempt_id "
                "WHERE a.id=$1 AND a.state='queued' FOR UPDATE OF a", attempt.id, queue_s,
            )
            if not expired:
                return False
            error = {"code": "queue_timeout", "message": "Fleet capacity was not admitted before the queue deadline"}
            await conn.execute(
                "UPDATE fleet.application_executions SET error=$2::jsonb,ended_at=now() WHERE attempt_id=$1",
                attempt.id, json.dumps(error),
            )
            await self.event(attempt.id, "failed", error)
            await self.store.update_attempt_state(
                attempt.id, State.PARKED, outcome=Outcome.ERROR, reason=error["message"]
            )
            return True

    async def events(self, run_id, after=0):
        async with self.store.transaction() as conn:
            rows = await conn.fetch(
                "SELECT e.* FROM fleet.application_events e JOIN fleet.attempts a ON a.id=e.attempt_id "
                "WHERE a.run_id=$1 AND e.id>$2 ORDER BY e.id LIMIT 256", run_id, after,
            )
        return [{**dict(r), "body": decoded(r["body"]), "ts": r["ts"].isoformat()} for r in rows]

    async def detail(self, run_id):
        request = await self.request(run_id)
        if request is None:
            return None
        run = await self.store.get_run(run_id)
        attempts = await self.store.list_attempts(run_id=run_id)
        async with self.store.transaction() as conn:
            rows = await conn.fetch(
                "SELECT x.* FROM fleet.application_executions x JOIN fleet.attempts a ON a.id=x.attempt_id "
                "WHERE a.run_id=$1 ORDER BY a.n", run_id,
            )
        executions = {
            r["attempt_id"]: {key: decoded(value) if key in {"result", "error"} else value
                              for key, value in dict(r).items() if key != "token"}
            for r in rows
        }
        return {"run": run.model_dump(mode="json"), "input": request.model_dump(), "attempts": [
            {**a.model_dump(mode="json"), "execution": executions.get(a.id)} for a in attempts
        ]}
