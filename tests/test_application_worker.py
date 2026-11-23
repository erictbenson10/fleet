import asyncio
import json

import httpx
import pytest
from application_support import FEATURE, MODEL, good_stream, queue, world
from wp2_support import make_attempt, seed_route

from fleet.application_profiles import PROFILE, TOOL, response_format
from fleet.application_store import ApplicationConflict, ExecutionLost
from fleet.application_worker import stream_completion
from fleet.model import Policy, State


async def test_leased_stream_persists_result_tokens_progress_without_a_pod(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)

    async def stream(leased_model, messages, **_):
        assert leased_model.name == model.name
        assert "PRIVATE" in messages[1]["content"]
        assert (await store.kv_reserved())[model.name] > 0
        async for chunk in good_stream(leased_model, messages):
            yield chunk

    loop.application_stream = stream
    assert len(await loop.admit_queued()) == 1
    await asyncio.wait_for(loop.wait_idle(), 5)
    detail = await app.detail(run.id)
    saved = detail["attempts"][0]
    assert saved["state"] == "done", saved["execution"]
    assert saved["prompt_version"] == "corner-study-v1"
    assert saved["execution"]["result"]["output"] == {"angles": [FEATURE]}
    assert saved["execution"]["result"]["meta"]["served_model"] == MODEL
    assert (saved["tokens_in"], saved["tokens_out"]) == (130, 45)
    assert [e["kind"] for e in await app.events(run.id)] == ["queued", "running", "delta", "delta", "completed"]
    assert not await store.leased_attempts()
    assert not (tmp_path / "work").exists()


@pytest.mark.parametrize("block", ["pause", "drain", "attempt_pause", "budget", "reserved", "pool", "sequences"])
async def test_applications_obey_every_shared_admission_gate(store, tmp_path, block):
    cfg, model, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)
    if block in {"pause", "drain"}:
        await store.kv_set("paused" if block == "pause" else "draining", True)
    elif block == "attempt_pause":
        await store.set_policy(attempt.id, Policy(paused=True, tools=[TOOL]), by="test")
    elif block == "budget":
        old_run, old = await make_attempt(store, issue=90)
        await loop.lease.acquire(old, model=model)
        await store.add_tokens(old.id, cfg.budgets.day_tokens("ic") + 1)
        await store.update_attempt_state(old.id, State.DONE)
    elif block == "reserved":
        cfg.model_plane.reserved_deployments = [model.name]
    elif block == "pool":
        cfg.model_plane.kv_pool_tokens = {model.name: 10}
    elif block == "sequences":
        cfg.model_plane.max_seqs = 1
    assert not await loop.admit_queued()
    assert (await store.get_attempt(attempt.id)).state is State.QUEUED
    assert not await app.events(run.id, after=(await app.events(run.id))[-1]["id"])


async def test_concurrent_admission_cannot_overbook_the_shared_pool(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    first, _ = await queue(app, cfg, "request_first")
    second, _ = await queue(app, cfg, "request_second")
    cfg.model_plane.kv_pool_tokens = {model.name: 10_000}
    started = asyncio.Event()
    release = asyncio.Event()

    async def stream(model, messages, **_):
        started.set()
        await release.wait()
        async for chunk in good_stream(model, messages):
            yield chunk

    loop.application_stream = stream
    admissions = await asyncio.gather(loop.admit_queued(), loop.admit_queued(application_only=True))
    await asyncio.wait_for(started.wait(), 5)
    assert sum(map(len, admissions)) == 1
    assert len(await store.leased_attempts()) == 1
    assert (await store.get_run(second.id)).state is State.QUEUED
    release.set()
    await loop.wait_idle()
    assert (await store.get_run(first.id)).state is State.DONE


async def test_cods_workers_and_reviews_keep_priority_over_applications(store, tmp_path):
    cfg, _, loop, app = await world(store, tmp_path)
    app_run, _ = await queue(app, cfg)
    cods, cods_attempt = await make_attempt(store, repo="cornerstone/cods")
    await seed_route(store, repo=cods.repo)
    ordered = await loop._prioritized_attempts(State.QUEUED)
    assert [r.id for _, r in ordered] == [cods.id, app_run.id]
    await store.update_attempt_state(cods_attempt.id, State.REVIEW)
    assert not await loop.admit_queued(application_only=True)
    assert (await store.get_run(app_run.id)).state is State.QUEUED


@pytest.mark.parametrize("bad", ["malformed", "truncated", "wrong_model", "tool", "assurance"])
async def test_invalid_model_output_is_failed_not_delivered(store, tmp_path, bad):
    cfg, _, loop, app = await world(store, tmp_path)
    run, _ = await queue(app, cfg)

    async def stream(model, messages, **_):
        value = {"angles": [FEATURE]}
        if bad == "assurance":
            value["angles"][0] = {**FEATURE, "why": "guaranteed savings"}
        raw = "{'invalid':" if bad == "malformed" else json.dumps(value)
        yield {"model": "another-model" if bad == "wrong_model" else MODEL,
               "choices": [{"delta": {"tool_calls": [{"function": {"name": "exec"}}]} if bad == "tool"
                            else {"content": raw}, "finish_reason": "length" if bad == "truncated" else "stop"}]}

    loop.application_stream = stream
    await loop.admit_queued()
    await loop.wait_idle()
    saved = (await app.detail(run.id))["attempts"][0]
    assert saved["state"] == "parked"
    assert saved["execution"]["result"] is None
    assert saved["execution"]["error"]["code"] in {
        "invalid_output", "incomplete_output", "wrong_model", "tool_denied"
    }
    assert saved["tokens_in"] > 0  # broken streams are not unbilled inference
    assert not await store.leased_attempts()


async def test_expired_execution_is_persisted_and_requires_linked_retry(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)
    leased = await loop.lease.acquire(attempt, model=model, ctx_reserve=9000)
    token = await app.begin(leased)
    async with store.transaction() as conn:
        await conn.execute("UPDATE fleet.attempts SET lease_expires=now()-interval '1 second' WHERE id=$1", attempt.id)
    assert not await loop.lease.expire_stale()
    current = await store.get_attempt(attempt.id)
    assert current.state is State.PARKED
    assert current.tokens_total > 0
    with pytest.raises(ExecutionLost):
        await app.append(attempt.id, token, "delta", {"text": "stale"})
    retry = await app.retry(run.id, attempt.id, cfg)
    assert retry.n == 2
    assert (await app.detail(run.id))["attempts"][0]["execution"]["error"]["code"] == "interrupted"


async def test_policy_revocation_stops_inflight_request(store, tmp_path):
    cfg, _, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)
    started = asyncio.Event()

    async def stream(model, messages, **_):
        started.set()
        await asyncio.sleep(20)
        yield {}

    loop.application_stream = stream
    await loop.admit_queued()
    await asyncio.wait_for(started.wait(), 5)
    await store.set_policy(attempt.id, Policy(tools=[]), by="test")
    await asyncio.wait_for(loop.wait_idle(), 5)
    result = (await app.detail(run.id))["attempts"][0]
    assert result["execution"]["error"]["code"] == "policy_changed"
    assert not await store.leased_attempts()


async def test_http_worker_uses_the_leased_deployment_and_fixed_profile(store, tmp_path):
    _, model, _, _ = await world(store, tmp_path)
    calls = []

    async def respond(request):
        calls.append(request)
        return httpx.Response(200, content=b'data: {"model":"Qwen3.8-27B-FP8","choices":[]}\n\ndata: [DONE]\n\n')

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        messages = [{"role": "user", "content": "data"}]
        chunks = [chunk async for chunk in stream_completion(
            model, messages, profile=PROFILE, client=client)]
    assert len(chunks) == 1
    assert str(calls[0].url) == model.endpoint + "/chat/completions"
    sent = json.loads(calls[0].content)
    assert sent["model"] == MODEL
    assert sent["response_format"] == response_format()
    assert sent["chat_template_kwargs"] == {"enable_thinking": False}
    assert "tools" not in sent


async def test_application_wakeup_recovers_durable_queue_without_a_forge_tick(store, tmp_path):
    cfg, _, loop, app = await world(store, tmp_path)
    run, _ = await queue(app, cfg)
    loop.application_stream = good_stream
    loop.notify_application()
    admission = loop._application_admission_task
    loop.notify_application()
    assert loop._application_admission_task is admission
    await asyncio.wait_for(admission, 5)
    await loop.wait_idle()
    assert (await store.get_run(run.id)).state is State.DONE
    assert await store.kv_get("tick") is None


async def test_capacity_wait_expires_without_inference_and_retry_has_fresh_deadline(store, tmp_path):
    cfg, _, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)
    await store.kv_set("paused", True)
    async with store.transaction() as conn:
        await conn.execute(
            "UPDATE fleet.application_executions SET queued_at=now()-interval '1 hour' WHERE attempt_id=$1",
            attempt.id,
        )
    loop.notify_application()
    await asyncio.wait_for(loop._application_admission_task, 5)
    saved = (await app.detail(run.id))["attempts"][0]
    assert saved["execution"]["error"]["code"] == "queue_timeout"
    assert (saved["tokens_in"], saved["tokens_out"]) == (0, 0)
    retry = await app.retry(run.id, attempt.id, cfg)
    assert not await app.expire_queue(retry, cfg.applications.queue_s)
    assert not await store.leased_attempts()


async def test_attempt_token_budget_is_enforced_before_model_access(store, tmp_path):
    cfg, _, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)
    await store.set_policy(attempt.id, Policy(tools=[TOOL], tokens=10), by="test")

    async def forbidden(*args):
        raise AssertionError("a denied request must not reach the model")
        yield  # pragma: no cover

    loop.application_stream = forbidden
    await loop.admit_queued()
    await loop.wait_idle()
    saved = (await app.detail(run.id))["attempts"][0]
    assert saved["execution"]["error"]["code"] == "token_budget"
    assert (saved["tokens_in"], saved["tokens_out"]) == (0, 0)
    assert not await store.leased_attempts()


async def test_replacement_generation_fences_old_worker_payload_and_usage(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)
    leased = await loop.lease.acquire(attempt, model=model, ctx_reserve=9000)
    old = await app.begin(leased)
    current = await app.begin(leased)
    with pytest.raises(ExecutionLost):
        await app.finish(leased, old, result={"wrong": True}, tokens=(999, 999))
    await app.finish(leased, current, result={"output": {"angles": []}}, tokens=(10, 20))
    saved = (await app.detail(run.id))["attempts"][0]
    assert saved["tokens_in"] == 10
    assert saved["execution"]["result"] == {"output": {"angles": []}}


async def test_retry_preserves_tool_withdrawal_and_cannot_bypass_attempt_pause(store, tmp_path):
    cfg, _, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg)
    await store.set_policy(attempt.id, Policy(tools=[], tokens=100, paused=True), by="operator")
    await app.interrupt(attempt, "operator cancelled")
    with pytest.raises(ApplicationConflict, match="deliberately paused"):
        await app.retry(run.id, attempt.id, cfg)
    await store.set_policy(attempt.id, Policy(tools=[], tokens=100), by="operator")
    # The ordinary operator API must use the same linked application retry,
    # rather than create a code attempt lacking its private execution record.
    loop.notify_application = lambda: None
    retried = await loop.requeue_run(run.id)
    latest = await store.get_attempt(retried["attempt"])
    assert latest.harness == "application"
    assert latest.policy.tools == [] and latest.policy.tokens == 100
    saved = (await app.detail(run.id))["attempts"][-1]
    assert saved["execution"]["started_at"] is None
    assert (await app.events(run.id))[-1]["body"]["previous_attempt"] == attempt.id
