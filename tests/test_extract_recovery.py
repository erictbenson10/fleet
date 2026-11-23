"""Consumer recovery uses the real API and ledger; it never waives gates."""

import pytest
import test_extract

from fleet.model import EventKind, State
from fleet.reconcile import HELD_LABEL

AUTH = test_extract.AUTH
_park_a_subject_run = test_extract._park_a_subject_run
parked_client = test_extract.parked_client

URI = "https://objects.example/plan.pdf?new-signature"


async def recover(client, run, attempt):
    return await client.post(f"/api/runs/{run}/recover", headers=AUTH, json={"attempt": attempt, "uri": URI})


async def test_recovery_preserves_reason_refreshes_uri_and_is_attempt_scoped(parked_client, store):
    client, loop = parked_client
    run_id, old_id = await _park_a_subject_run(loop, store)
    response = await recover(client, run_id, old_id)
    assert response.status == 202, await response.text()
    body = await response.json()
    assert body["attempt"] != old_id
    assert (await store.get_run(run_id)).subject["uri"] == URI
    assert (await store.get_attempt(old_id)).reason == "gate schema failed: no facts.json"
    new = await store.latest_attempt(run_id)
    assert new.state is State.QUEUED
    events = await store.list_run_events(run_id, kind="requeue")
    assert any(e.payload["source"] == "automatic" and "schema" in e.payload["findings"] for e in events)
    assert (await recover(client, run_id, old_id)).status == 409
    assert len(await store.list_attempts(run_id=run_id)) == 2
    assert (await store.run_document(run_id))["artifact"]["delivered"] is False


async def test_recovered_attempt_runs_validation_before_delivery(parked_client, store):
    client, loop = parked_client
    run_id, old_id = await _park_a_subject_run(loop, store)
    assert (await recover(client, run_id, old_id)).status == 202
    # The fixture entrypoints supply the document; avoid a real object request.
    await store.refresh_subject_uri(run_id, "s3://test/fixture")
    await loop.admit_queued()
    await loop.wait_idle()
    document = await store.run_document(run_id)
    assert document["artifact"]["delivered"] is True
    current = await store.latest_attempt(run_id)
    assert current.n == 2 and current.state is State.DONE
    events = await store.list_events(attempt_id=current.id, kind=EventKind.ARTIFACT, limit=10)
    assert any(e.payload.get("gates") and all(g["ok"] for g in e.payload["gates"]) for e in events)
    assert "schema failed" in (await store.get_attempt(old_id)).reason


async def test_recovery_stops_at_three_attempts(parked_client, store):
    client, loop = parked_client
    run_id, old_id = await _park_a_subject_run(loop, store)
    for expected in (2, 3):
        response = await recover(client, run_id, old_id)
        assert response.status == 202, await response.text()
        current = await store.latest_attempt(run_id)
        assert current.n == expected
        await loop._park(
            await store.get_run(run_id), current, "gate schema failed again", "gate:schema", label=HELD_LABEL
        )
        old_id = current.id
    response = await recover(client, run_id, old_id)
    assert response.status == 409
    assert "exhausted" in (await response.json())["error"]
    assert len(await store.list_attempts(run_id=run_id)) == 3


@pytest.mark.parametrize("paused", ["daemon", "attempt"])
async def test_recovery_respects_pauses(parked_client, store, paused):
    client, loop = parked_client
    run_id, attempt_id = await _park_a_subject_run(loop, store)
    if paused == "daemon":
        await store.kv_set("paused", True)
    else:
        policy = await store.get_policy(attempt_id)
        await store.set_policy(attempt_id, policy.model_copy(update={"paused": True}), by="test")
    assert (await recover(client, run_id, attempt_id)).status == 503
    assert len(await store.list_attempts(run_id=run_id)) == 1


@pytest.mark.parametrize("exists", [True, False])
async def test_only_missing_deliveries_can_be_regenerated(parked_client, store, tmp_path, exists):
    client, loop = parked_client
    run_id, attempt_id = await _park_a_subject_run(loop, store)
    root = tmp_path / "delivered"
    root.mkdir()
    if exists:
        (root / "facts.json").write_text('{"facts": []}')
    async with store._conn() as conn:
        await conn.execute("UPDATE fleet.attempts SET node=$2 WHERE id=$1", attempt_id, loop.node)
    await store.update_attempt_state(attempt_id, State.DONE)
    await store.add_event(attempt_id, EventKind.ARTIFACT, {"path": str(root), "delivered": True, "attempt": attempt_id})
    response = await recover(client, run_id, attempt_id)
    assert response.status == (409 if exists else 202), await response.text()
    if not exists:
        assert "missing" in (await response.json())["reason"]
        assert (await store.run_document(run_id))["artifact"]["delivered"] is False


async def test_recovery_requires_auth_and_valid_body(parked_client, store):
    client, loop = parked_client
    run_id, attempt_id = await _park_a_subject_run(loop, store)
    url = f"/api/runs/{run_id}/recover"
    assert (await client.post(url, json={"attempt": attempt_id, "uri": URI})).status == 401
    assert (await client.post(url, headers=AUTH, json={"attempt": attempt_id})).status == 400
    response = await client.post(url, headers=AUTH, json={"attempt": attempt_id, "uri": "file:///etc/passwd"})
    assert response.status == 409
    assert len(await store.list_attempts(run_id=run_id)) == 1


async def test_recovery_honors_a_lower_configured_budget(parked_client, store):
    client, loop = parked_client
    loop.cfg.budgets.per_run.attempts = 1
    run_id, attempt_id = await _park_a_subject_run(loop, store)
    response = await recover(client, run_id, attempt_id)
    assert response.status == 409
    assert "exhausted" in (await response.json())["error"]
    assert len(await store.list_attempts(run_id=run_id)) == 1


async def test_recovery_does_not_undo_an_operator_hold(parked_client, store):
    client, loop = parked_client
    run_id, attempt_id = await _park_a_subject_run(loop, store)
    await store.update_attempt_state(attempt_id, State.PARKED, reason="operator requested investigation")
    assert (await recover(client, run_id, attempt_id)).status == 409
    assert len(await store.list_attempts(run_id=run_id)) == 1


async def test_concurrent_recovery_requests_create_one_attempt(parked_client, store):
    import asyncio

    client, loop = parked_client
    run_id, attempt_id = await _park_a_subject_run(loop, store)
    responses = await asyncio.gather(recover(client, run_id, attempt_id), recover(client, run_id, attempt_id))
    assert sorted(r.status for r in responses) == [202, 409]
    assert len(await store.list_attempts(run_id=run_id)) == 2
