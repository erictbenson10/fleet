"""Finished attempts cannot contest live work; historical rows remain auditable."""

from datetime import UTC, datetime, timedelta

import pytest

from fleet.model import State
from fleet.store import FINISHED_STATES, Store, StoreError

REPO = "cornerstone/corner"


async def claimed_attempt(store, issue, *, state=State.RUNNING):
    run = await store.create_run(REPO, issue, "bugfix")
    attempt = await store.create_attempt(run.id, state=state, branch=f"fix/claims-{issue}")
    claim = await store.add_claim(attempt.id, REPO, "src/**", note="audit evidence", contested=True)
    return attempt, claim


@pytest.mark.parametrize("state", FINISHED_STATES)
async def test_finished_transition_releases_claims_atomically_and_preserves_history(store: Store, state):
    attempt, claim = await claimed_attempt(store, 1)
    live, live_claim = await claimed_attempt(store, 2)
    await store.update_attempt_state(attempt.id, state)
    assert [c.id for c in await store.active_claims()] == [live_claim.id]
    async with store.pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM fleet.claims WHERE id=$1", claim.id)
    assert row["released_at"] is not None
    assert row["note"] == "audit evidence" and row["contested"]
    # A repeated finalization cannot alter the original release time.
    await store.update_attempt_state(attempt.id, state)
    async with store.pool.acquire() as conn:
        assert await conn.fetchval("SELECT released_at FROM fleet.claims WHERE id=$1", claim.id) == row["released_at"]
    assert (await store.get_attempt(live.id)).state is State.RUNNING


async def test_state_and_claim_release_roll_back_together(store: Store):
    attempt, claim = await claimed_attempt(store, 1)
    with pytest.raises(RuntimeError, match="abort"):
        async with store.transaction():
            await store.update_attempt_state(attempt.id, State.DONE)
            assert await store.active_claims() == []
            raise RuntimeError("abort")
    assert (await store.get_attempt(attempt.id)).state is State.RUNNING
    assert [c.id for c in await store.active_claims()] == [claim.id]
    async with store.pool.acquire() as conn:
        assert await conn.fetchval("SELECT released_at FROM fleet.claims WHERE id=$1", claim.id) is None


@pytest.mark.parametrize("state", FINISHED_STATES)
async def test_old_unreleased_finished_claims_are_hidden_without_deleting_audit(store: Store, state):
    attempt, claim = await claimed_attempt(store, 1)
    _, live_claim = await claimed_attempt(store, 2)
    # Simulate rows written by a pre-fix daemon, bypassing the corrected lifecycle.
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.attempts SET state=$2 WHERE id=$1", attempt.id, state)
    assert [c.id for c in await store.active_claims()] == [live_claim.id]
    assert [c.id for c in await store.active_claims(
        REPO, exclude_attempt=attempt.id, contested_only=True, since=datetime.now(UTC) - timedelta(days=1)
    )] == [live_claim.id]
    async with store.pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM fleet.claims WHERE id=$1", claim.id)
    assert row["released_at"] is None and row["note"] == "audit evidence"


@pytest.mark.parametrize("state", [s for s in State if s not in FINISHED_STATES])
async def test_nonfinished_states_keep_claims(store: Store, state):
    attempt, claim = await claimed_attempt(store, 1)
    await store.update_attempt_state(attempt.id, state)
    assert [c.id for c in await store.active_claims(REPO)] == [claim.id]


@pytest.mark.parametrize("state", FINISHED_STATES)
async def test_finished_attempt_cannot_register_late_claim(store: Store, state):
    attempt, claim = await claimed_attempt(store, 1)
    await store.update_attempt_state(attempt.id, state)
    with pytest.raises(StoreError, match="finished attempt"):
        await store.add_claim(attempt.id, REPO, "new/**")
    async with store.pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM fleet.claims WHERE attempt_id=$1", attempt.id) == 1
    assert await store.active_claims() == []


async def test_retry_of_legacy_finished_attempt_does_not_resurrect_old_claims(store: Store):
    attempt, claim = await claimed_attempt(store, 1)
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.attempts SET state='parked' WHERE id=$1", attempt.id)
    await store.update_attempt_state(attempt.id, State.QUEUED, clear_failure=True)
    assert await store.active_claims() == []
    async with store.pool.acquire() as conn:
        assert await conn.fetchval("SELECT released_at FROM fleet.claims WHERE id=$1", claim.id) is not None
    fresh = await store.add_claim(attempt.id, REPO, "new/**")
    assert [c.id for c in await store.active_claims()] == [fresh.id]
