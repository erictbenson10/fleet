"""fleet-mcp must accept the client's underscore spellings on `tools/call` (#237).

The pod-side MCP client registers every server tool under a name that is a legal
function identifier, so `git.status` reaches the model as `git_status` — and the
client forwards *that* spelling back on `tools/call`. The MCP SDK refuses any
name it did not register, so before the fix every dotted tool came back
`Unknown tool: <name>`: a pod could not commit, push, open a PR, check CI or
run its evidence tools through the sanctioned path. Only the single-word tools
(claims, ask, announce, ...) matched on both sides.

These tests drive the real server over the SDK's in-memory transport — the same
`_handle_call_tool` dispatch a pod's wire request takes — with the real
handlers and a real git repository. The store is a stub covering exactly the
slice the dispatcher and the handlers exercised here touch (policy, run and
plan lookup, the `tool.call` ledger, outbound messages), so the suite stays
Postgres-free: the bug is in name
dispatch, which happens before and after that slice, not in it.
"""

from __future__ import annotations

import asyncio
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
from mcp.client import Client

from fleet.mcp_server import build_server
from fleet.mcp_tools import HANDLERS, ToolContext
from fleet.model import EventKind, Policy

ATTEMPT_ID = "915b.1"
REPO = "cornerstone/testbed"
BRANCH = "fix/issue-237-pod-harness-mcp-client-forwards"


# --------------------------------------------------------------------- helpers


class StubStore:
    """The store slice the dispatcher actually calls; records the ledger it is handed."""

    def __init__(self) -> None:
        self.policy = Policy()
        self.events: list[tuple[str, str, dict[str, Any]]] = []

    async def get_policy(self, attempt_id: str) -> Policy:
        return self.policy

    async def add_event(self, attempt_id: str, kind: EventKind, payload: dict[str, Any]) -> int:
        self.events.append((attempt_id, str(kind), payload))
        return len(self.events)

    async def get_run(self, run_id: str) -> Any:
        return None

    async def acceptance_plan(self, run_id: str) -> Any:
        return None

    async def pending_messages(self, attempt_id: str) -> list[Any]:
        return []

    async def crew_inbox(self, attempt_id: str, *, undelivered_only: bool = True) -> dict[str, Any]:
        return {"messages": [], "has_more": False}


def tool_events(store: StubStore) -> list[str]:
    """The `tool` field of every `tool.call` ledger event, in call order."""
    return [payload["tool"] for _, kind, payload in store.events if kind == str(EventKind.TOOL_CALL)]


@pytest.fixture
def store() -> StubStore:
    return StubStore()


@pytest.fixture
def workdir(tmp_path: Path) -> Path:
    """A real git repository so the dispatched `git.status` handler has something to read."""
    work = tmp_path / "work"
    work.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "master", str(work)], check=True)
    subprocess.run(["git", "config", "user.email", "fleet@example.invalid"], cwd=work, check=True)
    subprocess.run(["git", "config", "user.name", "fleet test"], cwd=work, check=True)
    (work / "README.md").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=work, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=work, check=True)
    return work


@pytest.fixture
async def ctx(store: StubStore, workdir: Path) -> ToolContext:
    return ToolContext(
        store=store,  # type: ignore[arg-type] - the dispatcher sees the same interface
        attempt_id=ATTEMPT_ID,
        workdir=workdir,
        repo=REPO,
        branch=BRANCH,
        base="master",
        issue=237,
        fences=[],
        handlers=HANDLERS,
        answer_poll_s=0.02,
        question_ttl_s=10,
        cmd_timeout_s=60,
    )


@pytest.fixture
async def client(ctx: ToolContext):
    """A connected in-memory client (same task pattern as `tests/test_mcp.py`)."""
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


# ----------------------------------------------------------------------- tests


async def test_underscored_call_name_dispatches_to_the_dotted_tool(client: Client, store: StubStore):
    """`git_status` on the wire must reach the `git.status` handler (#237)."""
    result = await client.call_tool("git_status", {})
    assert not result.is_error, result.content[0].text
    payload = dict(result.structured_content or {})
    assert payload["ok"] is True

    # the ledger sees the canonical name, so a policy allowlist written in
    # dotted terms keeps matching calls the pod makes in underscored ones
    assert tool_events(store) == ["git.status"]


async def test_multi_dot_names_map_to_their_full_canonical_form(client: Client):
    """`gitea_pr_open` must land on `gitea.pr.open`, not `gitea.pr_open`."""
    from fleet.checklist import render_pr_body
    result = await client.call_tool("gitea_pr_open", {"title": "t", "body": render_pr_body(issue=1)})
    # this context has no gitea client, so the handler refuses — the point is
    # that the refusal is the handler's, not the SDK's unknown-name error
    assert result.is_error
    text = result.content[0].text
    assert "Unknown tool" not in text
    assert "unavailable" in text


async def test_tools_list_advertises_one_stable_name_per_tool(client: Client):
    """Discovery needs no model-side sanitizing; dotted calls remain accepted."""
    names = [tool.name for tool in (await client.list_tools()).tools]
    assert "git_status" in names
    assert "git.status" not in names


async def test_a_name_that_is_neither_registered_nor_an_alias_is_still_unknown(client: Client):
    """Widening dispatch must not swallow genuinely foreign names."""
    result = await client.call_tool("git_statu", {})
    assert result.is_error
    assert "Unknown tool" in result.content[0].text


async def test_discovered_names_need_no_headless_rewriting(client: Client):
    """DSH adds an opaque hash whenever it must sanitize a tool name (#340)."""
    names = [tool.name for tool in (await client.list_tools()).tools]
    assert len(names) == len(set(names))
    assert "gitea_label" in names
    assert all(re.fullmatch(r"[A-Za-z0-9_-]{1,64}", f"mcp__fleet__{name}") for name in names)


async def test_discovery_only_advertises_the_current_workflow_policy(client: Client, store: StubStore):
    store.policy = Policy(tools=["browser.text", "uitest.record"])
    assert {t.name for t in (await client.list_tools()).tools} == {"browser_text", "uitest_record"}
    # Policy edits are visible on the next discovery; no handler registration
    # is removed, and call-time authorization remains the authority.
    store.policy = Policy(tools=["gitea.search"])
    assert {t.name for t in (await client.list_tools()).tools} == {"gitea_search"}


async def test_discovery_keeps_undeclared_policy_semantics(client: Client, store: StubStore):
    from fleet.mcp_tools import TOOL_NAMES

    store.policy = Policy(tools=[])
    assert {t.name for t in (await client.list_tools()).tools} == {n.replace('.', '_') for n in TOOL_NAMES}


async def test_hidden_tool_still_hits_the_canonical_policy_guard(client: Client, store: StubStore):
    store.policy = Policy(tools=["browser.text"])
    assert "git_push" not in {t.name for t in (await client.list_tools()).tools}
    result = await client.call_tool("git_push", {})
    assert result.is_error
    assert "denied: git.push not in policy" in result.content[0].text
    assert tool_events(store) == ["git.push"]


async def test_discovery_does_not_expose_the_catalog_when_policy_lookup_fails(client, store, monkeypatch):
    async def unavailable(attempt_id):
        raise RuntimeError("policy unavailable")

    monkeypatch.setattr(store, "get_policy", unavailable)
    # The SDK masks the backend error on the wire instead of returning tools.
    with pytest.raises(Exception, match="Internal server error"):
        await client.list_tools()


@pytest.mark.parametrize("spelling", ["discovered", "gitea.label"])
async def test_discovered_and_legacy_label_calls_keep_canonical_authority(
    client: Client, ctx: ToolContext, store: StubStore, spelling: str
):
    class Forge:
        calls: list[tuple] = []

        async def set_labels(self, repo, number, *, add=(), remove=()):
            self.calls.append((repo, number, add, remove))
            return list(add)

    forge = Forge()
    ctx.gitea = forge
    store.policy = Policy(tools=["gitea.label"])
    if spelling == "discovered":
        advertised = {tool.name for tool in (await client.list_tools()).tools}
        assert "gitea_label" in advertised
        spelling = "gitea_label"
    result = await client.call_tool(spelling, {"issue": 1153, "add": ["bug"]})
    assert not result.is_error, result.content[0].text
    assert forge.calls == [(REPO, 1153, ["bug"], [])]
    assert tool_events(store) == ["gitea.label"]

    store.policy = Policy(tools=["gitea.search"])
    denied = await client.call_tool(spelling, {"issue": 1153, "add": ["priority:high"]})
    assert denied.is_error
    assert "denied: gitea.label not in policy" in denied.content[0].text
    assert len(forge.calls) == 1


def test_wire_alias_collision_fails_before_serving():
    from fleet.mcp_server import wire_tool_names

    with pytest.raises(ValueError, match="collision"):
        wire_tool_names(("git.status", "git_status"))


def test_wire_name_rejects_unsupported_punctuation():
    from fleet.mcp_server import wire_tool_names

    with pytest.raises(ValueError, match="wire name"):
        wire_tool_names(("gitea/label",))
