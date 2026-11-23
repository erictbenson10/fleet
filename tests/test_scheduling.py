"""Priority and urgent capacity use the same live queue and lease machinery."""
import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError
from wp2_support import REPO, make_config, make_reconcile, seed_model, seed_route

from fleet.gitea import FakeGitea
from fleet.model import ModelRef, State
from fleet.queue import QueueError, queue_run, queue_subject_runs
from fleet.scheduling import aged_priority, priority_label_rank
from fleet.workflow import WorkflowSpec


def test_priority_scale_and_workflow_validation():
    assert priority_label_rank(["priority:CRITICAL", "priority:low"]) == 3
    assert priority_label_rank(None) == 1
    assert priority_label_rank([], "high") == 2
    assert priority_label_rank(["priority:low"], "high") == 0
    assert WorkflowSpec(name="maintenance", priority="low").priority == "low"
    with pytest.raises(ValidationError):
        WorkflowSpec(name="maintenance", priority="unlimited")


def test_aging_is_bounded_and_cannot_create_critical_work():
    now = datetime.now(UTC)
    kwargs = {"now": now, "interval_s": 3600, "max_steps": 1}
    assert aged_priority(0, now - timedelta(days=9), **kwargs) == 1
    assert aged_priority(1, now - timedelta(hours=1), **kwargs) == 2
    assert aged_priority(2, now - timedelta(days=9), **kwargs) == 2
    assert aged_priority(3, now - timedelta(days=9), **kwargs) == 3
    assert aged_priority(0, now + timedelta(hours=1), **kwargs) == 0
    assert aged_priority(0, now - timedelta(days=9), now=now, interval_s=0, max_steps=1) == 0


async def world(store, tmp_path, *, pool_jobs=2, max_seqs=10, headroom=1):
    cfg = make_config(tmp_path, scheduling={"urgent_headroom_jobs": headroom})
    cfg.model_plane.max_seqs = max_seqs
    cost = cfg.model_plane.reserve_for("fix") * (1 + cfg.model_plane.subagent_headroom)
    cfg.model_plane.kv_pool_tokens = {"test-ic": pool_jobs * cost}
    model = await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    return loop, model, cost


async def job(store, n, *, repo=REPO, labels=(), workflow="bugfix", overrides=None):
    await seed_route(store, repo=repo, issue=n, labels_seen=list(labels), workflow=workflow)
    run = await store.create_run(repo, n, workflow, run_id=f"{n:04x}", overrides=overrides)
    attempt = await store.create_attempt(run.id, 1, branch=f"fix/issue-{n}")
    return run, attempt


async def test_live_priority_uses_workflow_labels_operator_and_retry_age(store, tmp_path):
    loop, _, _ = await world(store, tmp_path)
    loop.workflows["fast"] = WorkflowSpec(name="fast", priority="high")
    low, low_attempt = await job(store, 1, labels=["priority:low"])
    fast, fast_attempt = await job(store, 2, workflow="fast")
    override, override_attempt = await job(store, 3, overrides={"priority": "critical", "by": "operator"})
    ordered = await loop._prioritized_attempts(State.QUEUED)
    assert [a.id for a, _ in ordered] == [override_attempt.id, fast_attempt.id, low_attempt.id]
    await store.update_attempt_state(fast_attempt.id, State.PARKED)
    retry = await store.create_attempt(fast.id, 2)
    await store.set_run_state(fast.id, State.QUEUED, close=False)
    ordered = await loop._prioritized_attempts(State.QUEUED)
    assert [a.id for a, _ in ordered] == [override_attempt.id, retry.id, low_attempt.id]
    assert (await store.get_run(fast.id)).created_at == fast.created_at
    assert await loop._run_priority(low) == 0
    assert await loop._run_priority(override) == 3


async def test_fifo_is_run_age_not_random_id_or_attempt_number(store, tmp_path):
    loop, _, _ = await world(store, tmp_path)
    _, older = await job(store, 99)
    newer_run, newer = await job(store, 1)
    assert [a.id for a, _ in await loop._prioritized_attempts(State.QUEUED)] == [older.id, newer.id]
    await store.update_attempt_state(older.id, State.PARKED)
    retry = await store.create_attempt(older.run_id, 2)
    await store.set_run_state(older.run_id, State.QUEUED, close=False)
    assert [a.id for a, _ in await loop._prioritized_attempts(State.QUEUED)] == [retry.id, newer.id]
    assert (await store.get_run(older.run_id)).created_at < newer_run.created_at


async def test_concurrent_background_admissions_leave_one_urgent_seat(store, tmp_path):
    loop, model, cost = await world(store, tmp_path)
    pairs = [await job(store, n) for n in (1, 2)]
    results = await asyncio.gather(*(loop._acquire_model_lease(a, r, model, cost) for r, a in pairs))
    assert sum(result is not None for result in results) == 1
    pending = [a for result, (_, a) in zip(results, pairs, strict=True) if result is None][0]
    assert (await store.get_attempt(pending.id)).state is State.QUEUED
    cods, attempt = await job(store, 3, repo="cornerstone/cods")
    assert await loop._acquire_model_lease(attempt, cods, model, cost) is not None
    assert len(await store.leased_attempts()) == 2
    _, another = await job(store, 4, repo="cornerstone/cods")
    assert await loop._acquire_model_lease(another, cods, model, cost) is None


async def test_headroom_spans_gpus_and_does_not_reserve_each_deployment(store, tmp_path):
    loop, model, cost = await world(store, tmp_path, max_seqs=30)
    await store.upsert_model(ModelRef(name="second", group_name="test-ic", endpoint="http://second/v1",
                                     tier="ic", ctx_tokens=262144, probe_ok=True, probed_at=datetime.now(UTC)))
    loop.cfg.model_plane.kv_pool_tokens["second"] = cost
    for n in (1, 2):
        run, attempt = await job(store, n)
        assert await loop._acquire_model_lease(attempt, run, model, cost) is not None
    run, attempt = await job(store, 3)
    second = await store.get_model("second")
    assert await loop._acquire_model_lease(attempt, run, second, cost) is None
    urgent, urgent_attempt = await job(store, 4, labels=["priority:critical"])
    assert await loop._acquire_model_lease(urgent_attempt, urgent, second, cost) is not None


async def test_unhealthy_or_reserved_deployment_cannot_supply_headroom(store, tmp_path, monkeypatch):
    loop, model, cost = await world(store, tmp_path, pool_jobs=1)
    await store.upsert_model(ModelRef(name="second", group_name="test-ic", endpoint="http://second/v1",
                                     tier="ic", ctx_tokens=262144, probe_ok=False))
    async def probe(candidate):
        return candidate.name != "second"
    monkeypatch.setattr(loop, "_probe_ok", probe)
    run, attempt = await job(store, 1)
    assert await loop._acquire_model_lease(attempt, run, model, cost) is None
    async def healthy(candidate):
        return True
    monkeypatch.setattr(loop, "_probe_ok", healthy)
    loop.cfg.model_plane.reserved_deployments = ["second"]
    assert await loop._acquire_model_lease(attempt, run, model, cost) is None


async def test_review_and_worker_share_the_urgent_reserve(store, tmp_path):
    loop, model, cost = await world(store, tmp_path)
    first, author = await job(store, 1)
    assert await loop._acquire_model_lease(author, first, model, cost) is not None
    run, critic = await job(store, 2)
    await store.update_attempt_state(critic.id, State.REVIEW)
    assert await loop._acquire_model_lease(critic, run, model, cost, state=None) is None
    urgent, attempt = await job(store, 3, labels=["priority:critical"])
    await store.update_attempt_state(attempt.id, State.REVIEW)
    assert await loop._acquire_model_lease(attempt, urgent, model, cost, state=None) is not None


@pytest.mark.parametrize("review_repo", [REPO, "cornerstone/cods"])
async def test_leased_review_does_not_reserve_its_capacity_twice(store, tmp_path, monkeypatch, review_repo):
    loop, model, cost = await world(store, tmp_path)
    review_cost = loop.reservation("review")
    loop.cfg.model_plane.kv_pool_tokens = {"test-ic": cost + review_cost}
    _, critic = await job(store, 1, repo=review_repo)
    await store.update_attempt_state(critic.id, State.REVIEW)
    await store.set_lease(critic.id, "other-node", 60, model=model, ctx_reserve=review_cost, state=None)
    _, urgent = await job(store, 2, overrides={"priority": "critical"})
    loop.gitea.seed_issue(REPO, 2, "Interactive validation", labels=["bug"])

    async def no_work(*args):
        pass

    monkeypatch.setattr(loop, "_drive", no_work)
    admitted = await loop.admit_queued()
    await asyncio.gather(*loop._tasks.values())
    assert [a.id for a in admitted] == [urgent.id]
    assert {a.id for a in await store.leased_attempts()} == {critic.id, urgent.id}


@pytest.mark.parametrize("expired", [False, True])
async def test_unleased_review_still_reserves_capacity(store, tmp_path, expired):
    loop, model, cost = await world(store, tmp_path)
    loop.cfg.model_plane.kv_pool_tokens = {"test-ic": cost}
    _, critic = await job(store, 1)
    await store.update_attempt_state(critic.id, State.REVIEW)
    if expired:
        await store.set_lease(
            critic.id, "other-node", -1, model=model, ctx_reserve=loop.reservation("review"), state=None
        )
    _, urgent = await job(store, 2, overrides={"priority": "critical"})
    loop.gitea.seed_issue(REPO, 2, "Interactive validation", labels=["bug"])
    assert await loop.admit_queued() == []
    assert (await store.get_attempt(urgent.id)).state is State.QUEUED


async def test_active_cods_review_does_not_block_other_pending_reviews(store, tmp_path, monkeypatch):
    loop, model, _ = await world(store, tmp_path)
    _, active = await job(store, 1, repo="cornerstone/cods")
    await store.update_attempt_state(active.id, State.REVIEW)
    await store.set_lease(
        active.id, "other-node", 60, model=model, ctx_reserve=loop.reservation("review"), state=None
    )
    _, pending = await job(store, 2)
    await store.update_attempt_state(pending.id, State.REVIEW)
    called = []

    async def critic(run, attempt):
        called.append(attempt.id)

    monkeypatch.setattr(loop, "_drive_critic", critic)
    assert await loop.review() == 1
    await asyncio.gather(*loop._tasks.values())
    assert called == [pending.id]


async def test_operator_priority_is_recorded_for_issue_and_document_runs(store):
    result = await queue_run(store, repo=REPO, issue=1, priority="high", by="operator")
    assert (await store.get_run(result["run"])).overrides == {"by": "operator", "priority": "high"}
    result = await queue_subject_runs(store, repo=REPO, workflow="plan-extract",
                                      subjects=[{"kind": "document", "ref": "sha256:" + "a" * 64}],
                                      priority="critical", by="operator")
    assert (await store.get_run(result["runs"][0]["run"])).overrides["priority"] == "critical"
    with pytest.raises(QueueError, match="priority must"):
        await queue_run(store, repo=REPO, issue=2, priority="unlimited")
    assert await store.get_route(REPO, 2) is None


async def test_disabled_headroom_preserves_full_utilization(store, tmp_path):
    loop, model, cost = await world(store, tmp_path, headroom=0)
    for n in (1, 2):
        run, attempt = await job(store, n)
        assert await loop._acquire_model_lease(attempt, run, model, cost) is not None
