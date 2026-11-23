"""Normal restart lets live authors/critics finish; forced stop preserves retries."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from wp2_support import make_config, make_reconcile

from fleet.daemon import Shutdown, drain
from fleet.gitea import FakeGitea


@pytest.mark.parametrize("already_draining", [False, True])
async def test_first_signal_preserves_live_worker_results(store, tmp_path, already_draining):
    cfg = make_config(tmp_path, drain_timeout_s=2)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    loop.draining = already_draining
    sentinel = SimpleNamespace(shutting_down=False)
    loop._sentinels["critic"] = sentinel
    finish = asyncio.Event()
    completed = []

    async def worker():
        await finish.wait()
        completed.append(not sentinel.shutting_down)
        loop._tasks.pop("critic")

    worker_task = asyncio.create_task(worker())
    loop._tasks["critic"] = worker_task
    stop = asyncio.Event()
    shutdown = Shutdown(loop, store, cfg, stop)
    try:
        shutdown.request()
        assert loop.draining
        assert not loop._shutting_down
        await asyncio.sleep(0.05)
        assert not stop.is_set()
        assert not sentinel.shutting_down
        assert await store.kv_get("draining") is True
        finish.set()
        await asyncio.wait_for(shutdown.task, 3)
        assert completed == [True]
        assert stop.is_set()
        assert not loop._shutting_down
    finally:
        finish.set()
        await worker_task
        await shutdown.close()


async def test_second_signal_marks_interruptions_and_cancels_drain(store, tmp_path):
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    sentinel = SimpleNamespace(shutting_down=False)
    loop._sentinels["author"] = sentinel
    loop._tasks["author"] = asyncio.create_task(asyncio.sleep(600))
    shutdown = Shutdown(loop, store, cfg, asyncio.Event())
    try:
        shutdown.request()
        shutdown.request()
        assert shutdown.stop.is_set()
        assert sentinel.shutting_down
        await shutdown.close()
        assert shutdown.task.cancelled()
    finally:
        await loop.shutdown()


@pytest.mark.parametrize("timeout", [0, 1])
async def test_ledger_failure_does_not_strand_shutdown(store, tmp_path, timeout):
    cfg = make_config(tmp_path, drain_timeout_s=timeout)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    sentinel = SimpleNamespace(shutting_down=False)
    loop._sentinels["author"] = sentinel
    loop._tasks["author"] = asyncio.create_task(asyncio.sleep(600))
    stop = asyncio.Event()
    try:
        await asyncio.wait_for(drain(loop, SimpleNamespace(kv_set=AsyncMock(side_effect=OSError)), cfg, stop), 2)
        assert stop.is_set()
        assert sentinel.shutting_down
    finally:
        await loop.shutdown()
