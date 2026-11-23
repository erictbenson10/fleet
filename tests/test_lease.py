"""Lease tests. Acceptance §10.4 lives here too: the branch guard is what makes
a second pod on one branch impossible, and it is a lease-time failure."""

from __future__ import annotations

import asyncio

import pytest

from fleet.lease import Lease, LeaseConflict
from fleet.model import ModelRef, State, Tier
from fleet.store import Store

MODEL = ModelRef(name="Qwen3.8-27B-FP8", endpoint="http://vllm:8002/v1", tier=Tier.IC, ctx_tokens=262144)


async def _attempt(store: Store, issue: int, *, branch: str | None = None, n: int | None = None):
    run = await store.create_run("cornerstone/corner", issue, "bugfix")
    return await store.create_attempt(run.id, n, branch=branch)


async def test_acquire_stamps_node_model_and_reservation(store: Store):
    att = await _attempt(store, 1, branch="fix/issue-1")
    lease = Lease(store, node="fleet-1", ttl_s=90)

    leased = await lease.acquire(att, model=MODEL, ctx_reserve=262144)

    assert leased.node == "fleet-1"
    assert leased.model_name == MODEL.name
    assert leased.model_endpoint == MODEL.endpoint
    assert leased.ctx_reserve == 262144
    assert leased.lease_expires is not None
    assert leased.state is State.RUNNING
    assert leased.started_at is not None

    kinds = [e.kind for e in await store.list_events(attempt_id=att.id, kind="lease")]
    assert kinds == ["lease"]


async def test_heartbeat_extends_and_release_clears(store: Store):
    att = await _attempt(store, 2, branch="fix/issue-2")
    lease = Lease(store, node="fleet-1", ttl_s=90)
    leased = await lease.acquire(att, model=MODEL)

    await asyncio.sleep(0.01)
    extended = await lease.heartbeat(att.id)
    assert extended is not None and extended > leased.lease_expires

    released = await lease.release(att.id)
    assert released.lease_expires is None
    assert await lease.heartbeat(att.id) is None  # nothing left to renew


async def test_heartbeat_interval_is_a_third_of_the_ttl(store: Store):
    assert Lease(store, ttl_s=90).heartbeat_interval_s == 30


async def test_second_pod_on_one_branch_is_refused(store: Store):
    """§10.4 — the loser gets a clean LeaseConflict, not an asyncpg error."""
    first = await _attempt(store, 3, branch="fix/issue-3")
    second = await _attempt(store, 4, branch="fix/issue-3")
    lease = Lease(store, node="fleet-1")

    await lease.acquire(first, model=MODEL)
    with pytest.raises(LeaseConflict):
        await lease.acquire(second, model=MODEL)

    assert (await store.get_attempt(second.id)).state is State.QUEUED
    assert (await store.get_attempt(second.id)).lease_expires is None


async def test_expired_lease_requeues_the_same_attempt(store: Store):
    """A lost daemon costs wall time, never an attempt: same `n`, same branch."""
    att = await _attempt(store, 5, branch="fix/issue-5")
    lease = Lease(store, node="fleet-1", ttl_s=90)
    await lease.acquire(att, model=MODEL)
    await store.set_lease(att.id, "fleet-1", -1, state=None)  # pretend the daemon died 1s ago

    requeued = await lease.expire_stale()

    assert [a.id for a in requeued] == [att.id]
    again = await store.get_attempt(att.id)
    assert again.state is State.QUEUED
    assert again.n == att.n
    assert again.branch == "fix/issue-5"
    assert again.lease_expires is None
    assert "lease expired" in again.reason
    assert len(await store.list_attempts(run_id=att.run_id)) == 1


async def test_expired_lease_frees_the_branch_for_the_next_claim(store: Store):
    att = await _attempt(store, 6, branch="fix/issue-6")
    lease = Lease(store, node="fleet-1")
    await lease.acquire(att, model=MODEL)
    await store.set_lease(att.id, "fleet-1", -1, state=None)
    await lease.expire_stale()

    relaunched = await lease.acquire(att.id, model=MODEL)
    assert relaunched.state is State.RUNNING


async def test_expire_stale_only_drops_the_lease_on_terminal_attempts(store: Store):
    att = await _attempt(store, 7, branch="fix/issue-7")
    lease = Lease(store, node="fleet-1")
    await lease.acquire(att, model=MODEL)
    await store.update_attempt_state(att.id, State.RUNNING)
    await store.set_lease(att.id, "fleet-1", -1, state=State.PARKED)

    assert await lease.expire_stale() == []
    parked = await store.get_attempt(att.id)
    assert parked.state is State.PARKED and parked.lease_expires is None


async def test_leased_attempts_and_kv_reserved(store: Store):
    a = await _attempt(store, 8, branch="fix/issue-8")
    b = await _attempt(store, 9, branch="fix/issue-9")
    lease = Lease(store, node="fleet-1")
    await lease.acquire(a, model=MODEL, ctx_reserve=262144)
    await lease.acquire(b, model=MODEL, ctx_reserve=131072)

    assert {x.id for x in await store.leased_attempts()} == {a.id, b.id}
    assert await store.kv_reserved(MODEL.name) == {MODEL.name: 393216}
