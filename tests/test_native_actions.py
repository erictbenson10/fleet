"""Exercise native release admission and restart behavior without a model or host changes."""
import pytest
from wp2_support import REPO, make_config, make_origin, make_reconcile

from fleet.actions import ACTIONS
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State
from fleet.workflow import WorkflowSpec


@pytest.fixture
async def native(store, tmp_path, monkeypatch):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Check release")
    def no_pod(*args):
        raise AssertionError("a native action must not start a code-editing pod")
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=no_pod)
    called = []
    async def check(*args):
        called.append("check")
        return True, "healthy"
    async def rollback(*args):
        called.append("rollback")
        return True, "rolled back"
    monkeypatch.setitem(ACTIONS, "test.check", check)
    monkeypatch.setitem(ACTIONS, "test.rollback", rollback)
    loop.workflows["native-test"] = WorkflowSpec.model_validate({
        "name": "native-test", "executor": "actions", "stages": [
            {"id": "triage", "pod": {"harness": "rules"}},
            {"id": "check", "run": "test.check"},
            {"id": "recovery", "run": "test.rollback", "when": "previous_failed"},
        ]})
    queued = await loop.queue_run(REPO, 1, workflow="native-test")
    return loop, queued, called


async def test_native_actions_run_without_model_and_release_their_lease(store, native):
    loop, queued, called = native
    assert await store.list_models() == []
    admitted = await loop.admit_queued()
    assert len(admitted) == 1 and admitted[0].ctx_reserve == 0
    await loop.wait_idle()
    attempt = await store.get_attempt(queued["attempt"])
    assert called == ["check"]
    assert attempt.state == State.DONE and attempt.lease_expires is None
    assert attempt.tokens_in == attempt.tokens_out == 0


@pytest.mark.parametrize("key", ["paused", "draining"])
async def test_native_admission_obeys_operator_stop(store, native, key):
    loop, queued, called = native
    await store.kv_set(key, True)
    assert await loop.admit_queued() == []
    assert not called
    assert (await store.get_attempt(queued["attempt"])).state == State.QUEUED


async def test_unknown_native_action_parks_without_recovery(store, native):
    loop, queued, called = native
    loop.workflows["native-test"].stages[1].run = "missing.action"
    await loop.admit_queued()
    await loop.wait_idle()
    attempt = await store.get_attempt(queued["attempt"])
    assert attempt.state == State.PARKED and "unknown action" in attempt.reason
    assert not called


async def test_interrupted_action_is_not_replayed_or_rolled_back_blindly(store, native):
    loop, queued, called = native
    await store.add_event(queued["attempt"], "action.start", {"stage": "check", "action": "test.check"})
    await loop.admit_queued()
    await loop.wait_idle()
    attempt = await store.get_attempt(queued["attempt"])
    assert attempt.state == State.PARKED and "outcome of interrupted action" in attempt.reason
    assert not called


async def test_completed_native_stage_is_reused_on_restart(store, native):
    loop, queued, called = native
    await store.add_event(queued["attempt"], EventKind.EVIDENCE,
                          {"type": "check", "action": "test.check", "ok": True, "detail": "healthy"})
    await loop.admit_queued()
    await loop.wait_idle()
    assert (await store.get_attempt(queued["attempt"])).state == State.DONE
    assert not called
