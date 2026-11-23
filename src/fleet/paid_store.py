"""Atomic paid-call reservations shared by a crew and its retries.

Tokens are budget units, never a claim about provider credits. Unknown usage
keeps its reservation charged, including after a controller crash.
"""

from __future__ import annotations

from datetime import UTC, datetime

from fleet.db import clean_nul


class PaidStore:
    async def reserve_paid_call(
        self,
        call_id: str,
        attempt_id: str,
        crew_id: str,
        tokens: int,
        day_limit: int,
        run_limit: int,
        reason: str,
        *,
        model: str = "",
        provider: str = "",
    ) -> bool:
        # The `reason` lands in a text column: a NUL byte would raise the write.
        reason = clean_nul(reason)
        if tokens <= 0 or not reason or day_limit <= 0 or run_limit <= 0:
            return False
        async with self.transaction() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(8300, 7)")
            # A reservation is permission for exactly one invocation. A retry
            # after an uncertain crash must not reuse it to buy a second call.
            if await conn.fetchval("SELECT 1 FROM fleet.paid_calls WHERE id=$1", call_id):
                return False
            day = datetime.now(UTC).date()
            daily = await conn.fetchval(
                "SELECT coalesce(sum(coalesce(used_tokens,reserved_tokens)),0) "
                "FROM fleet.paid_calls WHERE budget_day=$1",
                day,
            )
            crew = await conn.fetchval(
                "SELECT coalesce(sum(coalesce(used_tokens,reserved_tokens)),0) FROM fleet.paid_calls WHERE crew_id=$1",
                crew_id,
            )
            if daily + tokens > day_limit or crew + tokens > run_limit:
                return False
            await conn.execute(
                "INSERT INTO fleet.paid_calls "
                "(id,attempt_id,crew_id,budget_day,reserved_tokens,reason,model,provider) "
                "VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                call_id,
                attempt_id,
                crew_id,
                day,
                tokens,
                reason,
                model,
                provider,
            )
            return True

    async def finish_paid_call(
        self, call_id: str, used_tokens: int | None, *,
        tokens_in: int | None = None, tokens_out: int | None = None, tokens_cache: int | None = None,
    ) -> None:
        # A call with no telemetry is not free. Keep its reservation until an
        # operator reconciles provider usage; known overruns count in full.
        async with self._conn() as conn:
            await conn.execute(
                "UPDATE fleet.paid_calls SET used_tokens=$2,tokens_in=$3,tokens_out=$4,tokens_cache=$5, "
                "finished_at=now() WHERE id=$1 AND finished_at IS NULL",
                call_id,
                used_tokens if used_tokens is not None and used_tokens > 0 else None,
                tokens_in, tokens_out, tokens_cache,
            )

    async def paid_usage(self, crew_id: str | None = None) -> list[dict]:
        async with self._conn() as conn:
            rows = await conn.fetch(
                "SELECT * FROM fleet.paid_calls WHERE ($1::text IS NULL OR crew_id=$1) ORDER BY created_at DESC",
                crew_id,
            )
            return [dict(row) for row in rows]
