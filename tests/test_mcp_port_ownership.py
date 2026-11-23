"""Real tool-server startup must never hand a pod another attempt's listener."""

import asyncio
from types import SimpleNamespace

import httpx
from wp2_support import make_attempt, make_config

from fleet import sentinel as sentinel_module
from fleet.sentinel import Sentinel, Workspace


async def test_colliding_attempts_get_distinct_authenticated_servers(store, pg_url, tmp_path, monkeypatch):
    # The production allocator hashes into only 400 ports. Force the collision
    # seen on b3f1.1/b4f2.1 and aef3.1/be9f.3, including concurrent startup.
    monkeypatch.setattr(sentinel_module, "hash", lambda _: 0, raising=False)
    monkeypatch.setattr(sentinel_module, "gateway_of", lambda _: "127.0.0.1")
    cfg = make_config(tmp_path, pg_url=pg_url)
    sentinels = []
    starts = []
    for issue in (1, 2):
        run, attempt = await make_attempt(store, issue=issue)
        ws = Workspace(path=tmp_path, branch=f"fix/{issue}", base="master", dsh_home=tmp_path)
        guard = Sentinel(store, cfg)
        guard._attempt_id = attempt.id
        sentinels.append(guard)
        starts.append(guard.start_mcp_server(attempt, ws, run, SimpleNamespace(id=f"pod-{issue}")))
    try:
        servers = await asyncio.gather(*starts)
        assert len({server.url for server in servers}) == 2
        async with httpx.AsyncClient(timeout=5) as client:
            for own, other in (servers, reversed(servers)):
                request = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "port-regression", "version": "1"},
                    },
                }
                headers = {"Accept": "application/json, text/event-stream", "Authorization": f"Bearer {own.token}"}
                response = await client.post(own.url, headers=headers, json=request)
                assert response.status_code == 200, response.text
                headers["Authorization"] = f"Bearer {other.token}"
                response = await client.post(own.url, headers=headers, json=request)
                assert response.status_code == 401
    finally:
        await asyncio.gather(*(guard.stop_mcp_server() for guard in sentinels))
