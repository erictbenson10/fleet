"""Replay uses real tool dispatch; only container command execution is mocked."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from wp2_support import REPO, git, make_config, make_origin, make_reconcile

from fleet.gitea import FakeGitea
from fleet.mcp_tools.context import CmdResult, ToolContext
from fleet.model import EventKind, Policy


@pytest.fixture
async def replay(store, tmp_path, monkeypatch):
    branch = "fix/replay"
    make_origin(tmp_path, branch=branch)
    cfg = make_config(tmp_path, sandbox={"mode": "docker", "require": True})
    forge = FakeGitea()
    loop = make_reconcile(store, cfg, forge, tmp_path)
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id, branch=branch, policy=Policy(tools=["tests.run", "build.run"]))
    ws = await loop.sentinel_factory().provision(run, attempt, branch=branch, update_base=False)
    head = git("rev-parse", "HEAD", cwd=ws.path).strip()
    forge.get_pr_for_branch = AsyncMock(return_value=SimpleNamespace(head_sha=head, state="open"))
    box = SimpleNamespace(
        id="test-container",
        container="test-container",
        uid=999,
        gid=991,
        image="test-image",
        start=AsyncMock(),
        stop=AsyncMock(),
    )
    factory = []

    def build(*args, **kwargs):
        factory.append(kwargs)
        return box

    monkeypatch.setattr("fleet.sandbox.build", build)
    commands = []
    original = ToolContext.run_cmd

    async def execute(ctx, cmd, **kwargs):
        if kwargs.get("on_host"):
            return await original(ctx, cmd, **kwargs)
        commands.append((ctx, cmd))
        return CmdResult(
            code=1 if "checkout --detach" in str(cmd) else 0,
            out="1 failed" if "checkout --detach" in str(cmd) else "1 passed",
            err="",
        )

    monkeypatch.setattr(ToolContext, "run_cmd", execute)
    for cmd in ("pytest old", "pytest new"):
        await store.add_event(
            attempt.id,
            EventKind.TOOL_CALL,
            {"tool": "tests.run", "ok": True, "args": {"cmd": cmd, "against": "branch"}},
        )
    return SimpleNamespace(
        store=store, loop=loop, run=run, attempt=attempt, commands=commands, box=box, factory=factory
    )


async def test_replay_records_red_before_green_and_uses_newest_command(replay):
    r = replay
    assert await r.loop._replay_evidence_tools(r.run, r.attempt, ["tests-red-green"])
    evidence = await r.store.list_events(r.attempt.id, kind=EventKind.EVIDENCE)
    assert any(e.payload["type"] == "tests-red-green" and e.payload["ok"] for e in evidence)
    events = await r.store.list_events(r.attempt.id, kind=EventKind.TOOL_CALL)
    base = next(e for e in events if e.payload.get("against") == "base")
    green = next(e for e in events if e.payload.get("against") == "branch")
    assert base.payload["counts_as_red"] and green.payload["passed"] and base.id < green.id
    assert r.commands and all("pytest new" in cmd and "pytest old" not in cmd for _, cmd in r.commands)
    assert all(ctx.sandbox_required and ctx.sandbox_container == "test-container" for ctx, _ in r.commands)
    assert r.factory[0]["read_only"] and r.factory[0]["exec_only"]
    r.box.stop.assert_awaited_once()


@pytest.mark.parametrize("pause", ["attempt", "fleet"])
async def test_replay_respects_deliberate_pause(replay, pause):
    r = replay
    if pause == "attempt":
        await r.store.set_policy(r.attempt.id, Policy(paused=True, tools=["tests.run"]))
    else:
        await r.store.kv_set("paused", True)
    assert not await r.loop._replay_evidence_tools(r.run, r.attempt, ["tests-red-green"])
    assert not r.commands
    assert not r.factory


async def test_replay_without_container_support_never_runs_host_commands(replay):
    r = replay
    r.loop.cfg.sandbox.mode = "none"
    assert not await r.loop._replay_evidence_tools(r.run, r.attempt, ["tests-red-green"])
    assert not r.commands


async def test_replay_never_executes_a_truncated_command(replay):
    r = replay
    await r.store.add_event(
        r.attempt.id,
        EventKind.TOOL_CALL,
        {"tool": "tests.run", "ok": True, "args": {"cmd": "pytest " + "x" * 200 + "…"}},
    )
    assert not await r.loop._replay_evidence_tools(r.run, r.attempt, ["tests-red-green"])
    assert not r.commands


async def test_replay_build_writes_in_container_copy_and_records_full_command(replay):
    r = replay
    cmd = "echo build " + "x" * 220
    await r.store.add_event(
        r.attempt.id,
        EventKind.TOOL_CALL,
        {"tool": "build.run", "ok": True, "cmd": cmd, "args": {"cmd": cmd[:200] + "…"}},
    )
    assert await r.loop._replay_evidence_tools(r.run, r.attempt, ["build-log"])
    assert len(r.commands) == 1
    assert "fleet-review-tests" in r.commands[0][1] and cmd in r.commands[0][1]
    event = (await r.store.list_events(r.attempt.id, kind=EventKind.TOOL_CALL))[0]
    assert event.payload["cmd"] == cmd and event.payload["passed"]
    evidence = (await r.store.list_events(r.attempt.id, kind=EventKind.EVIDENCE))[0]
    assert evidence.payload["type"] == "build-log" and evidence.payload["ok"]


async def test_replay_preserves_tool_denials(replay):
    r = replay
    await r.store.set_policy(r.attempt.id, Policy(tools=["git.status"]))
    assert not await r.loop._replay_evidence_tools(r.run, r.attempt, ["tests-red-green"])
    assert not r.commands and not r.factory


async def test_failed_green_does_not_claim_repair_and_stops_container(replay, monkeypatch):
    r = replay
    original = ToolContext.run_cmd

    async def fail(ctx, cmd, **kw):
        if kw.get("on_host"):
            return await original(ctx, cmd, **kw)
        return CmdResult(code=1, out="1 failed", err="")

    monkeypatch.setattr(ToolContext, "run_cmd", fail)
    assert not await r.loop._replay_evidence_tools(r.run, r.attempt, ["tests-red-green"])
    assert not await r.store.list_events(r.attempt.id, kind=EventKind.EVIDENCE)
    r.box.stop.assert_awaited_once()


async def test_replay_refuses_changed_pr_head(replay):
    r = replay
    r.loop.gitea.get_pr_for_branch.return_value.head_sha = "f" * 40
    assert not await r.loop._replay_evidence_tools(r.run, r.attempt, ["tests-red-green"])
    assert not r.commands and not r.factory
