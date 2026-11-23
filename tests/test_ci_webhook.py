"""Only signed notifications wake Fleet; live owned PR status decides transitions."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiohttp.test_utils import TestClient, TestServer
from wp2_support import REPO, make_attempt, make_config, make_reconcile

from fleet.api import build_app
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State

SECRET = "unit-test-webhook-secret"


def signed(payload, *, secret=SECRET, signature=None):
    raw = json.dumps(payload).encode()
    digest = signature if signature is not None else hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    return {"data": raw, "headers": {"X-Gitea-Signature": digest, "X-Gitea-Delivery": "same-delivery-id"}}


@pytest.fixture
async def webhook(store, tmp_path, monkeypatch):
    cfg = make_config(tmp_path)
    monkeypatch.setenv(cfg.ci_webhook_secret_env, SECRET)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Fix failing test", labels=["bug"])
    run, attempt = await make_attempt(store, state=State.CI_WAIT)
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    await store.add_event(attempt.id, EventKind.PUSH, {"pr": pr.number})
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    async with TestClient(TestServer(build_app(store, cfg, token="different-admin-secret", reconcile=loop))) as client:
        yield SimpleNamespace(
            client=client, cfg=cfg, store=store, loop=loop, run=run, attempt=attempt, pr=pr, gitea=gitea
        )
    await loop.shutdown()


async def test_webhook_is_registered_and_uses_signature_instead_of_admin_token(webhook):
    w = webhook
    response = await w.client.post("/webhooks/gitea/ci", **signed({"repository": {"full_name": REPO}}))
    assert response.status == 202
    assert (await response.json()) == {"ok": True, "queued": True}
    await w.loop.wait_idle()
    assert w.gitea.calls["combined_status"] >= 1


@pytest.mark.parametrize("signature", ["", "wrong", "0" * 64, "é" * 64])
async def test_bad_signature_cannot_trigger_any_reconciliation(webhook, signature):
    w = webhook
    w.loop.poll_ci = AsyncMock()
    response = await w.client.post(
        "/webhooks/gitea/ci", **signed({"repository": {"full_name": REPO}}, signature=signature)
    )
    assert response.status == 401
    w.loop.poll_ci.assert_not_awaited()


async def test_unconfigured_webhook_refuses_even_valid_admin_credentials(webhook, monkeypatch):
    w = webhook
    monkeypatch.delenv(w.cfg.ci_webhook_secret_env)
    w.loop.poll_ci = AsyncMock()
    response = await w.client.post(
        "/webhooks/gitea/ci",
        json={"repository": {"full_name": REPO}},
        headers={"Authorization": "Bearer different-admin-secret"},
    )
    assert response.status == 401
    w.loop.poll_ci.assert_not_awaited()


async def test_foreign_repository_is_rejected_before_reconciliation(webhook):
    w = webhook
    w.loop.poll_ci = AsyncMock()
    response = await w.client.post("/webhooks/gitea/ci", **signed({"repository": {"full_name": "foreign/repo"}}))
    assert response.status == 403
    w.loop.poll_ci.assert_not_awaited()


async def test_forged_success_payload_cannot_turn_pending_ci_green(webhook):
    w = webhook
    w.gitea.set_ci(REPO, w.pr.head_sha, "pending", {"unit": "pending"})
    payload = {
        "repository": {"full_name": REPO},
        "state": "success",
        "sha": "unrelated-head",
        "commit_status": {"state": "success"},
        "pull_request": {"number": 99999},
    }
    assert (await w.client.post("/webhooks/gitea/ci", **signed(payload))).status == 202
    await w.loop.wait_idle()
    assert (await w.store.get_attempt(w.attempt.id)).state == State.CI_WAIT
    assert len(await w.store.list_attempts(run_id=w.run.id)) == 1
    assert (await w.store.list_events(w.attempt.id, kind=EventKind.CI))[0].payload["status"] == "pending"


async def test_duplicate_delivery_rereads_live_failure_but_queues_exactly_one_repair(webhook):
    w = webhook
    payload = {"repository": {"full_name": REPO}, "state": "success", "sha": "old-green-head"}
    w.gitea.set_ci(REPO, w.pr.head_sha, "pending", {"unit": "pending"})
    assert (await w.client.post("/webhooks/gitea/ci", **signed(payload))).status == 202
    await w.loop.wait_idle()
    w.gitea.set_ci(REPO, w.pr.head_sha, "failure", {"unit": "failure"})
    w.gitea.diagnostics = {}
    w.gitea.diagnostics[(REPO, w.pr.head_sha)] = {
        "sha": w.pr.head_sha,
        "jobs": [
            {
                "id": 44,
                "run_id": 22,
                "run_attempt": 1,
                "status": "failure",
                "log_excerpt": "FAILED tests/test_contract.py::test_compatibility",
            }
        ],
        "errors": [],
    }
    responses = await asyncio.gather(*[w.client.post("/webhooks/gitea/ci", **signed(payload)) for _ in range(3)])
    assert all(response.status == 202 for response in responses)
    await w.loop.wait_idle()
    attempts = await w.store.list_attempts(run_id=w.run.id)
    assert len(attempts) == 2
    assert attempts[1].state == State.QUEUED
    assert w.gitea.calls["combined_status"] >= 2
    assert len([r for r in await w.store.list_runs(open_only=False) if r.parent_run_id is None]) == 1


@pytest.mark.parametrize("payload", [[], {"repository": 42}, {"repository": "not-an-object"}])
async def test_malformed_signed_payload_returns_client_error(webhook, payload):
    w = webhook
    w.loop.poll_ci = AsyncMock()
    response = await w.client.post("/webhooks/gitea/ci", **signed(payload))
    assert response.status == 400
    w.loop.poll_ci.assert_not_awaited()


async def test_absent_controller_cannot_report_reconciled(store, tmp_path, monkeypatch):
    cfg = make_config(tmp_path)
    monkeypatch.setenv(cfg.ci_webhook_secret_env, SECRET)
    async with TestClient(TestServer(build_app(store, cfg, token="admin"))) as client:
        response = await client.post("/webhooks/gitea/ci", **signed({"repository": {"full_name": REPO}}))
        assert response.status == 503


async def test_notification_returns_promptly_and_coalesces_followup_during_slow_scan(webhook):
    w = webhook
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = []

    async def slow_poll():
        calls.append(1)
        entered.set()
        await release.wait()

    w.loop.poll_ci = slow_poll
    payload = {"repository": {"full_name": REPO}}
    response = await asyncio.wait_for(w.client.post("/webhooks/gitea/ci", **signed(payload)), timeout=1)
    assert response.status == 202
    await entered.wait()
    for _ in range(5):
        assert (await w.client.post("/webhooks/gitea/ci", **signed(payload))).status == 202
    assert len(calls) == 1
    release.set()
    await w.loop.wait_idle()
    assert len(calls) == 2
    assert w.loop._ci_notification_task is None


async def test_shutdown_cancels_slow_notification_and_refuses_new_work(webhook):
    w = webhook
    entered = asyncio.Event()
    cancelled = asyncio.Event()

    async def slow_poll():
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    w.loop.poll_ci = slow_poll
    assert w.loop.notify_ci()
    await entered.wait()
    await w.loop.shutdown()
    assert cancelled.is_set()
    assert w.loop._ci_notification_task is None
    assert not w.loop.notify_ci()
    response = await w.client.post("/webhooks/gitea/ci", **signed({"repository": {"full_name": REPO}}))
    assert response.status == 503
