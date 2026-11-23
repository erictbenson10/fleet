"""A released terminal lease is not permission to repeat completed work."""

import pytest
from wp2_support import REPO, make_attempt, make_config, make_reconcile

from fleet.gitea import FakeGitea
from fleet.model import FailureClass, Outcome, State
from fleet.queue import QueueError, queue_run
from fleet.sentinel import SentinelResult


@pytest.mark.parametrize("state", [State.QUEUED, State.RUNNING, State.NEEDS_ANSWER, State.VERIFYING])
async def test_active_attempt_on_closed_run_blocks_duplicate_queue(store, state):
    run, attempt = await make_attempt(store)
    await store.set_run_state(run.id, State.PARKED)
    await store.update_attempt_state(attempt.id, state)
    assert (await store.get_run(run.id)).closed_at is not None
    assert (await store.get_open_run(REPO, 1)).id == run.id
    with pytest.raises(QueueError, match="already open"):
        await queue_run(store, repo=REPO, issue=1)


async def test_explicitly_open_replacement_takes_precedence_over_stale_closed_run(store):
    run, attempt = await make_attempt(store)
    await store.set_run_state(run.id, State.PARKED)
    duplicate = await store.create_run(REPO, 1, "bugfix")
    assert (await store.get_open_run(REPO, 1)).id == duplicate.id
    await store.update_attempt_state(attempt.id, State.DECLINED)
    assert (await store.get_open_run(REPO, 1)).id == duplicate.id


@pytest.mark.parametrize("state", [State.DECLINED, State.DONE, State.PARKED, State.ESCALATED])
@pytest.mark.parametrize("interrupted", [False, True])
async def test_late_harness_failure_preserves_terminal_outcome(store, tmp_path, state, interrupted):
    run, attempt = await make_attempt(store, state=State.RUNNING)
    loop = make_reconcile(store, make_config(tmp_path), FakeGitea(), tmp_path)
    await store.update_attempt_state(attempt.id, state, reason="finished deliberately")
    before = await store.get_attempt(attempt.id)
    await loop.post_harness(
        run,
        attempt,
        SentinelResult(
            attempt_id=attempt.id,
            outcome=Outcome.ERROR,
            failure_class=FailureClass.INFRA,
            reason="lease lost after terminal tool",
            interrupted=interrupted,
        ),
    )
    after = await store.get_attempt(attempt.id)
    assert after.state == state
    assert after.reason == before.reason
    assert after.ended_at == before.ended_at
    assert not await store.list_events(attempt_id=attempt.id, kind="retry")
    assert not await store.list_events(attempt_id=attempt.id, kind="failure")
    assert await loop.admit_queued() == []
