"""Leases (spec §3).

A lease is how one node claims an attempt for a bounded time. Three properties
carry the whole restart story:

* The **sentinel** heartbeats, not the harness — a wedged model call still lets
  the guard renew, and a dead daemon stops renewing.
* The partial unique index on `attempts.branch` (states running / needs_answer /
  verifying) makes two pods on one branch impossible; the second claim raises
  `LeaseConflict` instead of racing.
* An expired lease retries the attempt at the **same** `n`, keeping the
  branch and retaining the review stage for critics. Losing a daemon therefore
  costs wall time, never an attempt.
"""

from __future__ import annotations

import logging
from datetime import datetime

from fleet.model import TERMINAL_STATES, Attempt, EventKind, ModelRef, Outcome, State
from fleet.store import BranchConflict, ConflictError, Store

log = logging.getLogger("fleet.lease")

DEFAULT_TTL_S = 90


class LeaseConflict(ConflictError):
    """Another attempt already holds this branch."""


class Lease:
    """Lease operations for one node."""

    def __init__(self, store: Store, *, node: str = "fleet-1", ttl_s: int = DEFAULT_TTL_S) -> None:
        self.store = store
        self.node = node
        self.ttl_s = ttl_s

    @property
    def heartbeat_interval_s(self) -> float:
        """The sentinel renews three times per TTL, so one missed beat is survivable."""
        return max(1.0, self.ttl_s / 3)

    async def acquire(
        self,
        attempt: Attempt | str,
        node: str | None = None,
        ttl_s: int | None = None,
        *,
        model: ModelRef | None = None,
        ctx_reserve: int | None = None,
        state: State | str | None = State.RUNNING,
    ) -> Attempt:
        """Claim `attempt` for `node`, stamping the model and KV reservation from the lease.

        The pod is handed `{endpoint, model}` from here and never reads a model
        name out of config. Raises `LeaseConflict` if the branch is already held.
        """
        attempt_id = attempt.id if isinstance(attempt, Attempt) else str(attempt)
        reserve = ctx_reserve
        if reserve is None and isinstance(attempt, Attempt):
            reserve = attempt.ctx_reserve
        try:
            leased = await self.store.set_lease(
                attempt_id,
                node or self.node,
                ttl_s or self.ttl_s,
                model=model,
                ctx_reserve=reserve,
                state=state,
            )
        except BranchConflict as exc:
            raise LeaseConflict(str(exc)) from exc
        log.info("lease acquired attempt=%s node=%s model=%s", attempt_id, leased.node, leased.model_name)
        return leased

    async def heartbeat(self, attempt: Attempt | str, ttl_s: int | None = None) -> datetime | None:
        """Extend the lease. `None` means the lease is gone — the caller must stop."""
        attempt_id = attempt.id if isinstance(attempt, Attempt) else str(attempt)
        return await self.store.extend_lease(attempt_id, ttl_s or self.ttl_s)

    async def release(self, attempt: Attempt | str, *, reason: str = "release") -> Attempt | None:
        attempt_id = attempt.id if isinstance(attempt, Attempt) else str(attempt)
        return await self.store.clear_lease(attempt_id, reason=reason)

    async def _superseded_by(self, att: Attempt) -> Attempt | None:
        """The newest non-terminal attempt of `att`'s run that is newer than it, if any.

        The restart of 2026-09-04 re-adopted a *consumed* attempt that already
        had a successor, and the two flapped on the branch's unique index until
        a human parked one (cornerstone/fleet#109). An expired lease on an
        attempt the run has already moved past is not a kill to resume — it is
        the ghost to interrupt.
        """
        newest: Attempt | None = None
        for other in await self.store.list_attempts(run_id=att.run_id):
            if other.n > att.n and other.state not in TERMINAL_STATES:
                if newest is None or other.n > newest.n:
                    newest = other
        return newest

    async def expire_stale(self) -> list[Attempt]:
        """Retry every attempt whose lease has run out, at the same `n`, same branch.

        Called once per reconcile tick. Terminal attempts just drop their lease.
        An expired attempt whose run already has a newer non-terminal attempt is
        the exception: it is interrupted, not re-adopted — re-queueing it is
        what puts a second pod on the branch and starts the flap (#109).
        """
        requeued: list[Attempt] = []
        for att in await self.store.list_expired_leases():
            if att.state in TERMINAL_STATES:
                await self.store.clear_lease(att.id, reason="terminal")
                continue
            if att.harness == "application":
                # An app request is bounded, not a resumable checkout. Preserve
                # the failed execution and require an explicitly linked retry.
                from fleet.application_store import ApplicationStore

                await ApplicationStore(self.store).interrupt(
                    att, "application worker lease expired; retry this run", expired=True
                )
                continue
            superseded = await self._superseded_by(att)
            if superseded is not None:
                async with self.store.transaction():
                    await self.store.clear_lease(att.id, reason="superseded")
                    await self.store.update_attempt_state(
                        att.id,
                        State.PARKED,
                        outcome=Outcome.INTERRUPTED,
                        reason=f"lease expired on {att.node or 'unknown node'}; "
                        f"superseded by attempt {superseded.n}; interrupted, not re-queued",
                    )
                # `_mirror_run_state` closed the run with the parked row; work
                # continues, so it is open again — the same repair `_consume_attempt`
                # makes when it parks an attempt in favour of its successor.
                await self.store.set_run_state(att.run_id, State.QUEUED, close=False)
                log.warning("expired lease attempt=%s superseded by attempt %s → interrupted", att.id, superseded.n)
                continue
            async with self.store.transaction():
                await self.store.clear_lease(att.id, reason="expired")
                updated = await self.store.update_attempt_state(
                    att.id,
                    State.REVIEW if att.state is State.REVIEW else State.QUEUED,
                    reason=(
                        f"review lease expired on {att.node or 'unknown node'}; retrying review"
                        if att.state is State.REVIEW
                        else f"lease expired on {att.node or 'unknown node'}; re-queued at attempt {att.n}"
                    ),
                    clear_failure=True,
                )
                # `clear_lease` writes a generic `release`; this is the one the
                # loop counts. A re-queue is free — it does not consume an `n` —
                # so without a countable record of it an attempt whose pod never
                # comes back cycles queued → running → expired for ever, well
                # past `budgets.per_run.attempts` (cornerstone/fleet#152:
                # `0fb3.1` took 59 leases at n=1 against a budget of 3).
                await self.store.add_event(
                    att.id,
                    EventKind.LEASE,
                    {"attempt": att.id, "action": "expired", "node": att.node, "n": att.n},
                )
            log.warning("lease expired attempt=%s node=%s → %s", att.id, att.node, updated.state)
            requeued.append(updated)
        return requeued


__all__ = ["DEFAULT_TTL_S", "Lease", "LeaseConflict"]
