"""#269: a tool the policy grants but the surface does not serve.

The dispatcher gates `git.commit`, `git.push` and `gitea.pr.open` on `task.plan`,
so a pod that cannot call a tool its policy grants can be uncommittable — the
#257 pod met the plan gate at commit time and had no way to record a plan,
because the pod's own MCP sync (dsh-mcp-client) had dropped `task.plan` from
its exposed tool list.

The pod's half of the sync is outside fleet's reach — it runs inside dsh. So
fleet does the two things it can, and both are tested here:

* its own ground is verified before the handover: `start_mcp_server` asks the
  server it just started, over a real MCP session, for the list it will hand
  the pod, and refuses a list that is short of the policy's allowlist;
* the unobservable half is answered at the gate: the plan-gate refusal tells
  a pod missing `task.plan` how to record a plan against the same server.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from mcp.client import Client
from wp2_support import make_attempt, make_config, origin_for

from fleet.acceptance import PLAN_TOOL
from fleet.gitea import FakeGitea
from fleet.lease import Lease
from fleet.mcp_server import HTTP_PATH, bearer_middleware, build_server, serve_http
from fleet.mcp_tools import HANDLERS, TOOL_NAMES
from fleet.mcp_tools.context import ToolContext
from fleet.model import EventKind
from fleet.sentinel import (
    MCP_PORT_BASE,
    MCP_PORT_SPAN,
    Sentinel,
    SentinelError,
    Workspace,
)
from fleet.store import Store

#: A fleet-mcp stand-in that serves a *subset* of the tool table — the server
#: shape of the #269 drop: a healthy port, a real MCP handshake, and a list
#: that is missing a tool the policy grants.
SUBSET_SERVER = """
import os
import sys

import uvicorn
from mcp.server.mcpserver import MCPServer

from fleet.mcp_server import HTTP_PATH, bearer_middleware

server = MCPServer(name="fleet")


@server.tool(name="git.status", description="status")
async def git_status() -> dict:
    return {"clean": True}


app = server.streamable_http_app(streamable_http_path=HTTP_PATH)
app.add_middleware(bearer_middleware(os.environ["FLEET_MCP_TOKEN"]))
host, _, port = sys.argv[sys.argv.index("--http") + 1].rpartition(":")
fd = int(sys.argv[sys.argv.index("--listen-fd") + 1])
uvicorn.run(app, fd=fd, log_level="error")
"""


# --------------------------------------------------------------------- helpers


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def _wait_port(host: str, port: int, *, timeout_s: float = 20.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        try:
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            await asyncio.sleep(0.05)
            continue
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        return
    raise TimeoutError(f"nothing accepted on {host}:{port} within {timeout_s}s")


async def _port_closed(host: str, port: int, *, tries: int = 60) -> bool:
    """The refused server must actually be down, not merely unused."""
    for _ in range(tries):
        try:
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            return True
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        await asyncio.sleep(0.1)
    return False


async def call_err(client: Client, tool: str, args: dict[str, Any] | None = None) -> str:
    result = await client.call_tool(tool, args or {})
    assert result.is_error, f"expected {tool} to fail, got {result.structured_content}"
    return result.content[0].text


def _head(workdir: Path) -> str:
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=workdir, check=True, capture_output=True, text=True
    ).stdout


# -------------------------------------------------------------------- fixtures


@pytest.fixture
async def pair(store: Store):
    """A run plus its first attempt, straight off the ledger."""
    return await make_attempt(store)


@pytest.fixture
def workdir(tmp_path: Path) -> Path:
    work = tmp_path / "work"
    work.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "master"], cwd=work, check=True)
    subprocess.run(["git", "config", "user.email", "fleet@example.invalid"], cwd=work, check=True)
    subprocess.run(["git", "config", "user.name", "fleet test"], cwd=work, check=True)
    (work / "README.md").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=work, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=work, check=True)
    return work


@pytest.fixture
async def ctx(store: Store, pair, workdir: Path) -> ToolContext:
    run, attempt = pair
    return ToolContext(
        store=store,
        attempt_id=attempt.id,
        workdir=workdir,
        repo=run.repo,
        branch=attempt.branch or "fix/issue-1",
        base="master",
        issue=run.issue,
        fences=[".env*"],
        gitea=FakeGitea(),
        handlers=HANDLERS,
        answer_poll_s=0.02,
        question_ttl_s=10,
        cmd_timeout_s=60,
    )


@pytest.fixture
async def client(ctx: ToolContext):
    """A connected in-memory client (session task-bound, as in test_mcp)."""
    ready: asyncio.Future[Client] = asyncio.get_running_loop().create_future()
    finished = asyncio.Event()

    async def session() -> None:
        try:
            async with Client(build_server(ctx)) as connected:
                ready.set_result(connected)
                await finished.wait()
        except BaseException as exc:  # surface a failed handshake as a fixture error
            if not ready.done():
                ready.set_exception(exc)
            raise

    task = asyncio.create_task(session())
    try:
        yield await ready
    finally:
        finished.set()
        await task


@pytest.fixture
async def sentinel_env(store, tmp_path, pg_url):
    """A sentinel wired to the test store, on a config that points at test PG."""
    cfg = make_config(tmp_path, pg_url=pg_url)
    sentinel = Sentinel(
        store, cfg, lease=Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s),
        gitea=FakeGitea(), node="test-node", origin_for=origin_for(tmp_path),
    )
    return {"cfg": cfg, "store": store, "sentinel": sentinel}


def _write_subset_server(tmp_path: Path) -> Path:
    script = tmp_path / "subset_mcp.py"
    script.write_text(SUBSET_SERVER, encoding="utf-8")
    return script


def _workspace(tmp_path: Path) -> Workspace:
    return Workspace(
        path=tmp_path / "work", branch="fix/issue-1-x", base="master",
        dsh_home=tmp_path / "home", continued=False,
    )


_BOX = SimpleNamespace(id="test-sandbox", container="container-1", read_only=False)


# ------------------------------------------------- the server, as a client sees it


async def test_served_tools_lists_every_tool_the_server_actually_serves(
    store: Store, pair, tmp_path: Path, pg_url: str, monkeypatch
) -> None:
    """A real fleet-mcp over streamable-http, listed by a real MCP client."""
    from fleet.mcp_server import served_tools  # noqa: PLC0415 - the function under test is new here

    run, attempt = pair
    workdir = tmp_path / "work"
    workdir.mkdir()
    monkeypatch.setenv("FLEET_PG_URL", pg_url)
    monkeypatch.setenv("FLEET_ATTEMPT_ID", attempt.id)
    monkeypatch.setenv("FLEET_WORKDIR", str(workdir))

    port = _free_port()
    token = "tok-test"
    task = asyncio.create_task(serve_http("127.0.0.1", port, token=token))
    try:
        await _wait_port("127.0.0.1", port)
        names = await served_tools(f"http://127.0.0.1:{port}{HTTP_PATH}", token)
    finally:
        task.cancel()
        with contextlib.suppress(BaseException):
            await task

    assert sorted(names) == sorted(TOOL_NAMES)


async def test_served_tools_sees_a_server_missing_a_tool(caplog) -> None:
    """The server shape of the #269 drop: handshake fine, list short by one tool."""
    import uvicorn  # noqa: PLC0415 - only this test drives uvicorn directly
    from mcp.server.mcpserver import MCPServer  # noqa: PLC0415

    from fleet.mcp_server import served_tools  # noqa: PLC0415 - the function under test is new here

    caplog.set_level("DEBUG", logger="mcp.client.streamable_http")
    port = _free_port()
    token = "tok-subset"
    server = MCPServer(name="fleet")

    @server.tool(name="git.status", description="status")
    async def git_status() -> dict[str, Any]:
        return {"clean": True}

    app = server.streamable_http_app(streamable_http_path=HTTP_PATH)
    app.add_middleware(bearer_middleware(token))
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    task = asyncio.create_task(uvicorn.Server(config).serve())
    try:
        await _wait_port("127.0.0.1", port)
        names = await served_tools(f"http://127.0.0.1:{port}{HTTP_PATH}", token)
    finally:
        task.cancel()
        with contextlib.suppress(BaseException):
            await task

    # The listing is exactly what the server registered — and `task.plan` is
    # not among it, which is what the guard below must refuse to hand over.
    assert names == ["git.status"]
    assert PLAN_TOOL not in names
    # A successful POST listing must not conceal a broken background SSE GET.
    assert not [r for r in caplog.records if r.name == "mcp.client.streamable_http" and r.exc_info]


# ---------------------------------------------------- the handover, verified or refused


async def test_start_mcp_server_refuses_when_the_server_is_missing_a_policy_tool(
    sentinel_env, pair, tmp_path: Path, monkeypatch
) -> None:
    """The red shape of #269 at the runner's boundary: the server's list is
    short of the policy's allowlist, so the attempt fails at the fleet-mcp
    stage — loudly, before the pod exists — instead of being handed over
    uncommittable."""
    import fleet.sentinel as sentinel_mod  # noqa: PLC0415

    store, sentinel = sentinel_env["store"], sentinel_env["sentinel"]
    run, attempt = pair
    await store.set_policy(attempt.id, {"tools": [PLAN_TOOL, "git.commit"]})
    sentinel._reset(attempt)

    script = _write_subset_server(tmp_path)
    monkeypatch.setattr(sentinel_mod, "gateway_of", lambda subnet: "127.0.0.1")
    monkeypatch.setattr(sentinel_mod, "mcp_command", lambda: [sys.executable, str(script)])

    with pytest.raises(SentinelError) as excinfo:
        await sentinel.start_mcp_server(attempt, _workspace(tmp_path), run, _BOX)

    message = str(excinfo.value)
    assert PLAN_TOOL in message
    assert "policy" in message
    # The refused server is stopped, not leaked: its port is closed.
    port = MCP_PORT_BASE + (abs(hash(attempt.id)) % MCP_PORT_SPAN)
    assert await _port_closed("127.0.0.1", port), "the refused server is still listening"
    assert sentinel._mcp is None


async def test_start_mcp_server_passes_when_the_server_serves_the_policy(
    sentinel_env, pair, tmp_path: Path, monkeypatch
) -> None:
    """The control: a real fleet-mcp that serves the whole table passes, and
    the check that passed is the real round trip, not a skip."""
    import fleet.sentinel as sentinel_mod  # noqa: PLC0415
    from fleet.mcp_server import served_tools  # noqa: PLC0415 - the function under test is new here

    store, sentinel = sentinel_env["store"], sentinel_env["sentinel"]
    run, attempt = pair
    await store.set_policy(attempt.id, {"tools": [PLAN_TOOL, "git.commit"]})
    sentinel._reset(attempt)
    monkeypatch.setattr(sentinel_mod, "gateway_of", lambda subnet: "127.0.0.1")

    try:
        server = await sentinel.start_mcp_server(attempt, _workspace(tmp_path), run, _BOX)
        assert server is not None
        assert PLAN_TOOL in await served_tools(server.url, server.token)
    finally:
        await sentinel.stop_mcp_server()


async def test_an_undeclared_policy_needs_nothing(sentinel_env, pair, tmp_path: Path, monkeypatch) -> None:
    """`policy.tools` empty means the stage declared nothing: the pod is
    entitled to whatever is served, and the check stays out of the way."""
    import fleet.mcp_server as mcp_server_mod  # noqa: PLC0415
    import fleet.sentinel as sentinel_mod  # noqa: PLC0415

    store, sentinel = sentinel_env["store"], sentinel_env["sentinel"]
    run, attempt = pair
    await store.set_policy(attempt.id, {"tools": []})
    sentinel._reset(attempt)

    def boom(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("served_tools must not be called when the policy declares no tools")

    script = _write_subset_server(tmp_path)
    monkeypatch.setattr(sentinel_mod, "gateway_of", lambda subnet: "127.0.0.1")
    monkeypatch.setattr(sentinel_mod, "mcp_command", lambda: [sys.executable, str(script)])
    monkeypatch.setattr(mcp_server_mod, "served_tools", boom)

    try:
        server = await sentinel.start_mcp_server(attempt, _workspace(tmp_path), run, _BOX)
        assert server is not None
    finally:
        await sentinel.stop_mcp_server()


# --------------------------------------------------------- the gate answers the pod


async def test_the_plan_gate_answers_a_pod_missing_task_plan(ctx: ToolContext, client: Client, store: Store) -> None:
    """The #257 pod was refused with a bare sentence and then had no way to
    record a plan. The refusal has to answer it: the server still serves
    `task.plan`, and the pod can call it directly over its own streamable-http
    endpoint (URL + bearer in the profile's cordis.patch.yml under $DSH_HOME)."""
    await store.set_policy(ctx.attempt_id, {"tools": [PLAN_TOOL, "git.commit"]})
    before = _head(ctx.workdir)

    error = await call_err(client, "git.commit", {"message": "fix", "paths": ["README.md"]})
    # The MCP transport wraps every refused call in `Error executing tool <name>: ...`;
    # strip it so the assertions are on the gate's own message.
    gate = error.removeprefix("Error executing tool git.commit: ")

    # The original refusal survives verbatim at the front — existing callers
    # match on it — and the answer follows.
    assert gate.startswith("Record task.plan before committing, pushing, or opening a PR.")
    assert PLAN_TOOL in error
    assert "streamable-http" in error
    assert "cordis.patch.yml" in error
    assert "DSH_HOME" in error
    # The gate refused: nothing was committed.
    after = _head(ctx.workdir)
    assert after == before
    events = [e.payload for e in await store.list_events(ctx.attempt_id, kind=EventKind.TOOL_CALL, limit=10)]
    assert events[0]["ok"] is False
