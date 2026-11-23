import json

import pytest
from aiohttp.test_utils import TestClient, TestServer
from application_support import payload, world
from wp2_support import make_config

from fleet.api import build_app
from fleet.model import State


async def test_application_transport_is_explicitly_disabled_by_default(store, tmp_path):
    async with TestClient(TestServer(build_app(store, make_config(tmp_path), token="admin"))) as client:
        response = await client.post("/api/application-runs", json={})
        assert response.status == 503
        assert "disabled" in (await response.text()).lower()


@pytest.fixture
async def app_client(store, tmp_path, monkeypatch):
    cfg, _, loop, app = await world(store, tmp_path)
    monkeypatch.setenv(cfg.applications.token_env, "scoped-application-token")
    async with TestClient(TestServer(build_app(store, cfg, token="admin-token"))) as client:
        yield client, cfg, loop, app
    await loop.shutdown()


AUTH = {"Authorization": "Bearer scoped-application-token"}


async def test_scoped_auth_and_idempotent_submission(app_client, store):
    client, _, _, app = app_client
    assert (await client.post("/api/application-runs", json=payload())).status == 401
    assert (await client.post("/api/resume", headers=AUTH)).status == 401
    response = await client.post("/api/application-runs", json=payload(), headers=AUTH)
    assert response.status == 201
    run_id = (await response.json())["run_id"]
    again = await client.post("/api/application-runs", json=payload(), headers=AUTH)
    assert again.status == 200
    assert (await again.json())["run_id"] == run_id
    assert len(await store.list_attempts(run_id=run_id)) == 1
    changed = payload(prompt_version="different")
    assert (await client.post("/api/application-runs", json=changed, headers=AUTH)).status == 409
    detail = await app.detail(run_id)
    assert detail["input"] == payload()
    assert detail["attempts"][0]["branch"] is None
    assert detail["attempts"][0]["harness"] == "application"


@pytest.mark.parametrize("changes", [
    {"model": "other-model"}, {"tools": ["exec"]}, {"endpoint": "http://untrusted"},
    {"repo": "cornerstone/cods"}, {"profile": "code"}, {"schema_digest": "0" * 64},
    {"messages": [{"role": "tool", "content": "run shell"}]},
    {"messages": [{"role": "system", "content": "s"}, {"role": "user", "content": "界" * 40_000}]},
])
async def test_unallowlisted_or_oversized_input_never_queues(app_client, store, changes):
    client, _, _, _ = app_client
    response = await client.post("/api/application-runs", json=payload(**changes), headers=AUTH)
    assert response.status == 400
    assert not await store.list_attempts()


async def test_payloads_are_private_but_run_is_queryable(app_client):
    client, _, _, _ = app_client
    result = await (await client.post("/api/application-runs", json=payload(), headers=AUTH)).json()
    run_id = result["run_id"]
    for path in (f"/api/application-runs/{run_id}", f"/api/application-runs/{run_id}/events"):
        assert (await client.get(path)).status == 401
    detail = await (await client.get(f"/api/application-runs/{run_id}", headers=AUTH)).json()
    assert "PRIVATE" in json.dumps(detail["input"])
    for path in (f"/api/runs/{run_id}", "/api/events", f"/api/attempts/{run_id}.1"):
        response = await client.get(path)
        assert response.status == 200
        assert "PRIVATE" not in await response.text()
    events = await (await client.get(f"/api/application-runs/{run_id}/events", headers=AUTH)).json()
    assert events["events"][0]["kind"] == "queued"
    assert events["after"] > 0


async def test_cancel_and_linked_retry_are_bounded_and_idempotent(app_client, store):
    client, _, _, _ = app_client
    result = await (await client.post("/api/application-runs", json=payload(), headers=AUTH)).json()
    run_id = result["run_id"]
    assert (await client.post(f"/api/application-runs/{run_id}/cancel", headers=AUTH)).status == 200
    first = await store.get_attempt(f"{run_id}.1")
    assert first.state is State.PARKED
    retry_path = f"/api/application-runs/{run_id}/retry"
    response = await client.post(retry_path, json={"after_attempt": first.id}, headers=AUTH)
    second_id = (await response.json())["attempt_id"]
    assert second_id == f"{run_id}.2"
    duplicate = await client.post(retry_path, json={"after_attempt": first.id}, headers=AUTH)
    assert (await duplicate.json())["attempt_id"] == second_id
    for n in (2, 3):
        await client.post(f"/api/application-runs/{run_id}/cancel", headers=AUTH)
        response = await client.post(retry_path, json={"after_attempt": f"{run_id}.{n}"}, headers=AUTH)
        assert response.status == (200 if n == 2 else 409)
    assert len(await store.list_attempts(run_id=run_id)) == 3
