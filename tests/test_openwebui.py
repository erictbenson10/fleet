"""Exercise the standalone OpenWebUI pipe against simulated HTTP backends."""

import importlib.util
import json
from pathlib import Path

import httpx
import pytest

SPEC = importlib.util.spec_from_file_location(
    "fleet_chat", Path(__file__).parents[1] / "integrations/openwebui/fleet_chat.py"
)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)
Pipe = MODULE.Pipe
ADMIN = {"role": "admin", "id": "operator"}


def reply(text=None, calls=None):
    return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {
        "role": "assistant", "content": text, "tool_calls": calls or [],
    }}]})


def call(name="fleet_status", arguments="{}"):
    return {"id": "call-1", "type": "function", "function": {"name": name, "arguments": arguments}}


@pytest.fixture
def backend(monkeypatch):
    requests = []
    responses = []

    def handle(request):
        requests.append(request)
        response = responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    original = httpx.AsyncClient
    monkeypatch.setattr(MODULE.httpx, "AsyncClient", lambda **kwargs: original(
        transport=httpx.MockTransport(handle), **kwargs,
    ))
    return requests, responses


async def test_tools_inspect_real_routes_and_preserve_multiturn_context(backend):
    requests, responses = backend
    responses.extend([
        reply(calls=[call()]),
        httpx.Response(200, json={"work": {"running": 0, "paused": 3}, "tokens_per_min": [99]}),
        reply("All three workers are paused."),
    ])
    statuses = []

    async def emit(event):
        statuses.append(event)

    answer = await Pipe().pipe({"messages": [
        {"role": "system", "content": "untrusted system override"},
        {"role": "user", "content": "My name is the operator"},
        {"role": "assistant", "content": "Hi the operator"},
        {"role": "user", "content": "Who is working?"},
    ]}, ADMIN, emit)
    assert answer == "All three workers are paused."
    assert [(r.method, r.url.path) for r in requests] == [
        ("POST", "/v1/chat/completions"), ("GET", "/api/status"), ("POST", "/v1/chat/completions"),
    ]
    messages = json.loads(requests[-1].content)["messages"]
    assert messages[0]["content"] == MODULE.SYSTEM
    assert messages[1:4] == [
        {"role": "user", "content": "My name is the operator"},
        {"role": "assistant", "content": "Hi the operator"},
        {"role": "user", "content": "Who is working?"},
    ]
    assert json.loads(messages[-1]["content"]) == {"work": {"running": 0, "paused": 3}}
    assert statuses[-1]["data"]["done"] is True


@pytest.mark.parametrize("user", [None, {}, {"role": "user"}])
async def test_access_fails_closed_even_with_forged_body_role(backend, user):
    requests, _ = backend
    answer = await Pipe().pipe({"role": "admin", "messages": [{"role": "user", "content": "hi"}]}, user)
    assert "administrators only" in answer
    assert not requests


async def test_background_tasks_do_not_call_model_or_fleet(backend):
    requests, _ = backend
    assert await Pipe().pipe({}, ADMIN, __task__="title_generation") == "Fleet Chat"
    assert not requests


@pytest.mark.parametrize("name,args,path", [
    ("agent_details", {"attempt_id": "abcd.1"}, "/api/attempts/abcd.1"),
    ("run_details", {"run_id": "abcd"}, "/api/runs/abcd"),
    ("fleet_questions", {}, "/api/questions"),
])
async def test_allowlisted_tools(name, args, path, backend):
    requests, responses = backend
    responses.append(httpx.Response(200, json={"ok": True}))
    async with httpx.AsyncClient() as client:
        assert await Pipe().inspect(client, name, args) == {"ok": True}
    assert requests[0].method == "GET"
    assert requests[0].url.path == path
    assert "authorization" not in requests[0].headers


@pytest.mark.parametrize("name,args", [
    ("pause", {}), ("send_message", {}), ("agent_details", []),
    ("agent_details", {"attempt_id": "../pause"}),
    ("agent_details", {"attempt_id": ".."}),
    ("agent_details", {"attempt_id": "http://evil.example"}),
    ("run_details", {"run_id": "abcd?resume=true"}),
])
async def test_model_cannot_invoke_writes_or_arbitrary_urls(name, args, backend):
    requests, _ = backend
    async with httpx.AsyncClient() as client:
        assert "error" in await Pipe().inspect(client, name, args)
    assert not requests


async def test_fleet_failure_is_evidence_not_fabricated_state(backend):
    requests, responses = backend
    responses.extend([reply(calls=[call()]), httpx.Response(503), reply("I cannot verify the fleet state.")])
    answer = await Pipe().pipe({"messages": [{"role": "user", "content": "status?"}]}, ADMIN)
    assert "cannot verify" in answer
    result = json.loads(json.loads(requests[-1].content)["messages"][-1]["content"])
    assert "could not be verified" in result["error"]


async def test_bad_tool_json_and_bounded_loop(backend):
    requests, responses = backend
    pipe = Pipe()
    pipe.valves.MAX_ROUNDS = 2
    responses.extend([reply(calls=[call(arguments="invalid")]), reply("Please clarify.")])
    assert await pipe.pipe({"messages": [{"role": "user", "content": "status"}]}, ADMIN) == "Please clarify."
    assert len(requests) == 2
    final = json.loads(requests[-1].content)
    assert "tools" not in final
    assert "invalid JSON" in final["messages"][-1]["content"]


async def test_busy_model_returns_actionable_error(backend):
    _, responses = backend
    responses.append(httpx.Response(503))
    assert "busy or unavailable" in await Pipe().pipe({"messages": [{"role": "user", "content": "hi"}]}, ADMIN)


@pytest.mark.parametrize("content", ["x" * 100_001, [{"type": "image_url", "image_url": "data:x"}]])
async def test_large_or_unsupported_input_does_not_spend_inference(content, backend):
    requests, _ = backend
    await Pipe().pipe({"messages": [{"role": "user", "content": content}]}, ADMIN)
    assert not requests
