"""Long passes must show real progress without keeping a stuck pass healthy (#296)."""

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta

import pytest
from aiohttp.test_utils import TestClient, TestServer
from wp2_support import make_attempt, make_config, make_reconcile

from fleet.api import build_app
from fleet.cli.client import PgClient
from fleet.gitea import FakeGitea
from fleet.model import State

PROGRESS_KEY = "tick-progress"


async def test_long_pass_is_up_but_a_stuck_provider_goes_stale(store, tmp_path, pg_url, monkeypatch):
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    old = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    await store.kv_set("tick", {"ts": old, "node": cfg.node.name})
    await store.kv_set("tick-report", {"ci_polled": 7})
    entered = asyncio.Event()
    unblock = asyncio.Event()

    async def slow_ci(report):
        entered.set()
        await unblock.wait()

    monkeypatch.setattr(loop, "poll_ci", slow_ci)
    task = asyncio.create_task(loop.tick())
    client = PgClient(pg_url)
    try:
        await asyncio.wait_for(entered.wait(), 5)
        health = client.healthz()
        assert health["ok"] is True
        assert health["tick_age_s"] >= 300, "progress must not fabricate a completed tick"
        assert health["progress"]["phase"] == "poll_ci"
        assert health["progress"]["state"] == "running"
        assert await store.kv_get("tick-report") == {"ci_polled": 7}
        async with TestClient(TestServer(build_app(store, cfg))) as api:
            healthy = await (await api.get("/healthz")).json()
            assert healthy["ok"] is True and healthy["progress"]["phase"] == "poll_ci"
            row = await store.kv_get(PROGRESS_KEY)
            row["ts"] = (datetime.now(UTC) - timedelta(seconds=61)).isoformat()
            await store.kv_set(PROGRESS_KEY, row)
            # The event loop and API remain responsive, but no operation advanced.
            assert client.healthz()["ok"] is False
            stalled = await (await api.get("/healthz")).json()
            assert stalled["ok"] is False
            assert stalled["daemon"] == "up", "the HTTP process is alive; its scheduler is stalled"
            assert stalled["progress"]["state"] == "stalled"
            assert "poll_ci" in stalled["reason"]
        unblock.set()
        await asyncio.wait_for(task, 5)
        assert client.healthz()["ok"] is True
        assert client.healthz()["tick_age_s"] < 5
        assert await store.kv_get("tick-report") != {"ci_polled": 7}
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        client.close()


async def test_ci_scan_records_each_attempt_and_not_background_callbacks(store, tmp_path, monkeypatch):
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    attempts = [
        (await make_attempt(store, issue=i, state=State.PARKED))[1]
        for i in (1, 2)
    ]
    expected = {a.branch: a.id for a in attempts}
    seen = []

    async def read_pr(repo, branch):
        row = await store.kv_get(PROGRESS_KEY)
        assert row["phase"] == "poll_ci" and row["item"] == expected[branch]
        seen.append(row["item"])
        return None

    monkeypatch.setattr(gitea, "get_pr_for_branch", read_pr)
    await loop.tick()
    assert set(seen) == {a.id for a in attempts}
    completed = await store.kv_get(PROGRESS_KEY)
    # A webhook/manual CI scan isn't progress by the main scheduler task.
    monkeypatch.setattr(gitea, "get_pr_for_branch", lambda *a: asyncio.sleep(0, result=None))
    await loop.poll_ci()
    assert await store.kv_get(PROGRESS_KEY) == completed


@pytest.mark.parametrize("state", ["running", "failed", "stopped"])
async def test_old_process_progress_cannot_override_a_newer_completed_tick(store, pg_url, state):
    now = datetime.now(UTC)
    await store.kv_set("tick", {"ts": now.isoformat(), "node": "test-node"})
    await store.kv_set(PROGRESS_KEY, {
        "started_at": (now - timedelta(minutes=3)).isoformat(),
        "ts": (now - timedelta(minutes=2)).isoformat(),
        "node": "test-node", "phase": "poll_ci", "state": state,
    })
    client = PgClient(pg_url)
    try:
        assert client.healthz()["ok"] is True
        assert "progress" not in client.healthz()
    finally:
        client.close()


@pytest.mark.parametrize("cancel", [False, True])
async def test_failed_or_cancelled_pass_cannot_look_healthy(store, tmp_path, pg_url, monkeypatch, cancel):
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    await store.kv_set("tick", {"ts": datetime.now(UTC).isoformat(), "node": cfg.node.name})
    entered = asyncio.Event()

    async def fail_or_wait(report):
        entered.set()
        if cancel:
            await asyncio.Event().wait()
        raise RuntimeError("provider failed")

    monkeypatch.setattr(loop, "poll_ci", fail_or_wait)
    task = asyncio.create_task(loop.tick())
    try:
        await asyncio.wait_for(entered.wait(), 5)
        if cancel:
            task.cancel()
        with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
            await task
        row = await store.kv_get(PROGRESS_KEY)
        assert row["state"] == ("stopped" if cancel else "failed")
        client = PgClient(pg_url)
        try:
            assert client.healthz()["ok"] is False, "even the previous tick is still fresh"
        finally:
            client.close()
        async with TestClient(TestServer(build_app(store, cfg))) as api:
            assert (await (await api.get("/healthz")).json())["ok"] is False
        # A later successful pass can take ownership and clear the old failure.
        monkeypatch.setattr(loop, "poll_ci", lambda report: asyncio.sleep(0))
        await loop.tick()
        assert (await store.kv_get(PROGRESS_KEY))["state"] == "idle"
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, RuntimeError):
            await task


async def test_background_work_cannot_refresh_a_blocked_tick(store, tmp_path, monkeypatch):
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def wait_for_provider(report):
        entered.set()
        await release.wait()

    monkeypatch.setattr(loop, "poll_ci", wait_for_provider)
    task = asyncio.create_task(loop.tick())
    try:
        await asyncio.wait_for(entered.wait(), 5)
        before = await store.kv_get(PROGRESS_KEY)
        await loop.progress.advance("background_worker", "unrelated")
        assert await store.kv_get(PROGRESS_KEY) == before
        release.set()
        await task
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def test_status_header_shows_progress_age_and_stalled_phase():
    from fleet.cli.tui import header_line

    health = {
        "daemon": "up", "tick_age_s": 300,
        "progress": {"phase": "poll_ci", "state": "running", "age_s": 3},
    }
    line = header_line({}, health, 500)
    assert "poll ci 3s" in line and "300s" not in line
    health["progress"].update(state="stalled", age_s=61)
    line = header_line({}, health, 500)
    assert "poll ci 61s" in line and "RECONCILE STALLED" in line
    assert "RECONCILE STALLED" in header_line({}, health, 100)


async def test_completing_during_health_read_does_not_report_a_false_stall(store, pg_url, monkeypatch):
    """The completion receipt must be read after the progress row."""
    now = datetime.now(UTC)
    old = (now - timedelta(minutes=5)).isoformat()
    await store.kv_set("tick", {"ts": old})
    client = PgClient(pg_url)
    # Intercept the synchronous client boundary, simulating the daemon
    # finishing exactly when health first reads its progress record.
    real_call = client._call
    reads = []

    class RacingStore:
        async def kv_get(self, key, *args):
            reads.append(key)
            if key == PROGRESS_KEY:
                return {"state": "idle"}
            if key == "tick":
                return {"ts": (now if PROGRESS_KEY in reads else now - timedelta(minutes=5)).isoformat()}
            return None

    def call(operation):
        async def run(_store):
            return await operation(RacingStore())
        return real_call(run)

    monkeypatch.setattr(client, "_call", call)
    try:
        assert client.healthz()["ok"] is True
    finally:
        monkeypatch.setattr(client, "_call", real_call)
        client.close()
