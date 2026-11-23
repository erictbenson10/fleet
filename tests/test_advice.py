"""Revision-bound local advice is deduplicated, bounded, and never grants write authority."""

from __future__ import annotations

import asyncio
import subprocess
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from fleet import config
from fleet.advice import expire_advice, finish_advice, prepare_advice_workspace
from fleet.mcp_tools import HANDLERS, ToolContext, ToolError
from fleet.mcp_tools.advice_ops import ADVISOR_TOOLS, advice_request
from fleet.model import FailureClass, Outcome, State


@pytest.fixture
async def requester(store, tmp_path):
    def git(*args):
        return subprocess.run(["git", *args], cwd=tmp_path, text=True, capture_output=True, check=True).stdout.strip()

    git("init", "-q", "-b", "master")
    git("config", "user.name", "Fleet test")
    git("config", "user.email", "fleet@example.invalid")
    (tmp_path / "contract.py").write_text("def answer():\n    return 42\n")
    git("add", "contract.py")
    git("commit", "-qm", "base")
    run = await store.create_run("cornerstone/advice-tests", 101, "feature")
    attempt = await store.create_attempt(run.id, state=State.RUNNING)
    ctx = ToolContext(store=store, attempt_id=attempt.id, repo=run.repo, workdir=tmp_path, handlers=HANDLERS)
    return ctx, git


async def test_concurrent_duplicate_advice_reserves_one_bounded_local_attempt(requester, store):
    ctx, git = requester
    first, second = await asyncio.gather(
        ctx.call("advice.request", {"question": "Is this interface compatible?"}),
        ctx.call("advice.request", {"question": "Is this interface compatible?"}),
    )
    assert first["request_id"] == second["request_id"]
    assert sorted([first["cached"], second["cached"]]) == [False, True]
    child = await store.get_run(first["request_id"])
    assert child.parent_run_id == ctx.run_id
    assert child.overrides["scope_sha"] == git("rev-parse", "HEAD")
    attempts = await store.list_attempts(run_id=child.id)
    assert len(attempts) == 1
    policy = attempts[0].policy
    assert policy.tokens == ctx.advice_tokens
    assert policy.wall_s == ctx.advice_wall_s
    assert policy.tools == ADVISOR_TOOLS
    assert not {"git.commit", "git.push", "gitea.pr.open", "advice.request", "tests.run"}.intersection(policy.tools)
    assert git("status", "--porcelain") == ""


async def test_advice_cache_survives_worker_retry_and_limit_is_per_task(requester, store):
    ctx, _ = requester
    ctx.advice_max_requests = 1
    result = await ctx.call("advice.request", {"question": "Explain contract"})
    with pytest.raises(ToolError, match="limit"):
        await ctx.call("advice.request", {"question": "Another question"})
    await store.update_attempt_state(ctx.attempt_id, State.PARKED)
    replacement = await store.create_attempt(ctx.run_id, state=State.RUNNING)
    resumed = ToolContext(
        store=store,
        attempt_id=replacement.id,
        repo=ctx.repo,
        workdir=ctx.workdir,
        handlers=HANDLERS,
        advice_max_requests=1,
    )
    duplicate = await resumed.call("advice.request", {"question": "Explain contract"})
    assert duplicate["request_id"] == result["request_id"]
    assert duplicate["cached"] is True
    assert len([r for r in await store.list_runs(open_only=False) if r.parent_run_id == ctx.run_id]) == 1


async def test_advice_rejects_wrong_revision_dirty_workspace_and_disabled_configuration(requester, store):
    ctx, git = requester
    with pytest.raises(ToolError, match="current workspace HEAD"):
        await ctx.call("advice.request", {"question": "Explain", "scope_sha": "f" * 40})
    (ctx.workdir / "contract.py").write_text("changed but not committed\n")
    with pytest.raises(ToolError, match="commit the work"):
        await ctx.call("advice.request", {"question": "Explain"})
    ctx.advice_enabled = False
    with pytest.raises(ToolError, match="disabled"):
        await ctx.call("advice.request", {"question": "Explain"})
    assert len(await store.list_runs(open_only=False)) == 1
    assert git("status", "--porcelain")


async def test_advisor_cannot_recurse_or_write_and_foreign_task_cannot_read_request(requester, store):
    ctx, _ = requester
    result = await ctx.call("advice.request", {"question": "Explain"})
    attempt = await store.latest_attempt(result["request_id"])
    advisor = ToolContext(store=store, attempt_id=attempt.id, repo=ctx.repo, workdir=ctx.workdir, handlers=HANDLERS)
    for tool in ("advice.request", "git.commit", "git.push", "tests.run", "gitea.pr.open"):
        with pytest.raises(ToolError, match="denied"):
            await advisor.call(tool, {"question": "recurse"})
    # Even a misconfigured permissive advisor policy cannot recursively spawn.
    with pytest.raises(ToolError, match="recursively"):
        await advice_request(advisor, {"question": "recurse"})
    foreign = await store.create_run(ctx.repo, 202, "feature")
    other = await store.create_attempt(foreign.id, state=State.RUNNING)
    outsider = ToolContext(store=store, attempt_id=other.id, repo=ctx.repo, workdir=ctx.workdir, handlers=HANDLERS)
    with pytest.raises(ToolError, match="scope"):
        await outsider.call("advice.get", {"request_id": result["request_id"]})


@pytest.mark.parametrize("successful", [True, False])
async def test_finished_advice_notifies_replacement_task_without_writing_repo(requester, store, successful):
    ctx, git = requester
    request = await ctx.call("advice.request", {"question": "Explain interface"})
    child = await store.get_run(request["request_id"])
    attempt = await store.latest_attempt(child.id)
    await store.update_attempt_state(ctx.attempt_id, State.PARKED)
    replacement = await store.create_attempt(ctx.run_id, state=State.RUNNING)
    resumed = ToolContext(store=store, attempt_id=replacement.id, repo=ctx.repo, workdir=ctx.workdir, handlers=HANDLERS)
    loop = SimpleNamespace(store=store, _release=AsyncMock())
    before = git("rev-parse", "HEAD")
    result = SimpleNamespace(
        failure_class=None if successful else FailureClass.INFRA,
        outcome=Outcome.DONE if successful else Outcome.ERROR,
        summary="Contract is compatible",
        reason="harness timed out",
    )
    await finish_advice(loop, child, attempt, result, sentinel=None)
    answer = await resumed.call("advice.get", {"request_id": child.id})
    assert answer["complete"] is successful
    assert answer["stale"] is False
    assert answer["result"]["advisory_only"] is True
    if successful:
        assert answer["result"]["answer"] == "Contract is compatible"
    else:
        assert answer["result"]["answer"] is None
        assert answer["result"]["error"] == "harness timed out"
    assert any(child.id in m["text"] for m in answer["crew_messages"])
    loop._release.assert_awaited_once_with(attempt, None, pushed=False)
    assert git("rev-parse", "HEAD") == before
    assert git("status", "--porcelain") == ""
    (ctx.workdir / "contract.py").write_text("new scope\n")
    git("add", "contract.py")
    git("commit", "-qm", "new revision")
    assert (await resumed.call("advice.get", {"request_id": child.id}))["stale"] is True


async def test_queue_deadline_parks_once_and_delivers_durable_notice(requester, store):
    ctx, git = requester
    request = await ctx.call("advice.request", {"question": "Explain interface"})
    child = await store.get_run(request["request_id"])
    async with store._conn() as conn:
        await conn.execute(
            "UPDATE fleet.runs SET created_at=$2 WHERE id=$1", child.id, datetime.now(UTC) - timedelta(hours=1)
        )
    loop = SimpleNamespace(store=store, cfg=config.Config())
    await expire_advice(loop)
    await expire_advice(loop)
    result = await ctx.call("advice.get", {"request_id": child.id})
    assert result["state"] == "parked"
    assert "queue deadline" in result["result"]["error"]
    assert len(await store.list_run_events(child.id, kind="advice.result")) == 1
    assert any(child.id in m["text"] for m in result["crew_messages"])
    assert git("status", "--porcelain") == ""


async def test_advice_git_failure_does_not_reserve_work(requester, store):
    ctx, _ = requester
    from fleet.mcp_tools import CmdResult

    ctx.git = AsyncMock(side_effect=[CmdResult(0, "a" * 40, ""), CmdResult(128, "", "git failed")])
    with pytest.raises(ToolError, match="git .* failed"):
        await ctx.call("advice.request", {"question": "Explain"})
    assert len(await store.list_runs(open_only=False)) == 1


async def test_prepare_advisor_uses_pinned_source_without_modifying_requester(requester, store, monkeypatch, tmp_path):
    ctx, git = requester
    request = await ctx.call("advice.request", {"question": "Explain"})
    child = await store.get_run(request["request_id"])
    source = tmp_path / "node" / ctx.attempt_id
    source.mkdir(parents=True)
    (source / ".git").write_text("gitdir: source")
    fake_git = AsyncMock()
    monkeypatch.setattr("fleet.sentinel.git", fake_git)
    sentinel = SimpleNamespace(
        cfg=SimpleNamespace(node=SimpleNamespace(workdir=str(source.parent))), _git_token=lambda: None
    )
    workspace = SimpleNamespace(path=tmp_path / "advisor", start_sha="")
    await prepare_advice_workspace(sentinel, child, workspace)
    assert workspace.start_sha == git("rev-parse", "HEAD")
    fake_git.assert_any_await("fetch", str(source), workspace.start_sha, cwd=workspace.path, token=None)
    fake_git.assert_any_await("checkout", "--detach", workspace.start_sha, cwd=workspace.path)
    assert git("status", "--porcelain") == ""


async def test_from_env_carries_bounded_advisor_configuration(store, tmp_path):
    cfg = config.Config(
        advice={"enabled": False, "tokens": 1234, "wall_s": 60, "max_requests_per_run": 2, "queue_timeout_s": 120}
    )
    ctx = ToolContext.from_env(store, cfg=cfg, env={"FLEET_WORKDIR": str(tmp_path)})
    assert (
        ctx.advice_enabled,
        ctx.advice_tokens,
        ctx.advice_wall_s,
        ctx.advice_max_requests,
        ctx.advice_queue_timeout_s,
    ) == (False, 1234, 60, 2, 120)


async def test_intentional_pause_retains_same_advice_request_and_remaining_budget(requester, store):
    from fleet.model import Policy
    from fleet.sentinel import SentinelResult

    ctx, _ = requester
    request = await ctx.call("advice.request", {"question": "Explain interface"})
    child = await store.get_run(request["request_id"])
    attempt = await store.latest_attempt(child.id)
    policy = await store.get_policy(attempt.id)
    await store.set_policy(ctx.attempt_id, Policy(paused=True))
    await store.add_tokens(attempt.id, 500, 100)
    loop = SimpleNamespace(store=store, _release=AsyncMock())
    result = SentinelResult(
        attempt_id=attempt.id,
        outcome=Outcome.INTERRUPTED,
        interrupted=True,
        reason="interrupted: paused",
        failure_class=FailureClass.INFRA,
    )
    await finish_advice(loop, child, attempt, result, sentinel=None)
    assert (await store.get_attempt(attempt.id)).state == State.QUEUED
    assert await store.list_run_events(child.id, kind="advice.result") == []
    remaining = await store.get_policy(attempt.id)
    assert remaining.tools == policy.tools
    assert remaining.tokens == policy.tokens - 600
    assert (await store.get_policy(ctx.attempt_id)).paused is True
    await store.set_policy(ctx.attempt_id, Policy(paused=False))
    duplicate = await ctx.call("advice.request", {"question": "Explain interface"})
    assert duplicate["request_id"] == child.id and duplicate["cached"] is True
    assert len(await store.list_attempts(run_id=child.id)) == 1


async def test_queue_timeout_excludes_deliberate_parent_pause(requester, store, monkeypatch):
    from fleet.model import Policy

    ctx, _ = requester
    request = await ctx.call("advice.request", {"question": "Explain interface"})
    child = await store.get_run(request["request_id"])
    attempt = await store.latest_attempt(child.id)
    now = datetime.now(UTC)
    clock = SimpleNamespace(now=lambda _: now)
    monkeypatch.setattr("fleet.advice.datetime", clock)
    loop = SimpleNamespace(store=store, cfg=config.Config())
    await store.set_policy(ctx.attempt_id, Policy(paused=True))
    await expire_advice(loop)
    now += timedelta(hours=2)
    await expire_advice(loop)
    assert (await store.get_attempt(attempt.id)).state == State.QUEUED
    await store.set_policy(ctx.attempt_id, Policy(paused=False))
    await expire_advice(loop)
    assert (await store.get_attempt(attempt.id)).state == State.QUEUED
    now += timedelta(seconds=ctx.advice_queue_timeout_s + 1)
    await expire_advice(loop)
    assert (await store.get_attempt(attempt.id)).state == State.PARKED


async def test_cancelled_parent_does_not_requeue_interrupted_advisor_forever(requester, store):
    from fleet.sentinel import SentinelResult

    ctx, _ = requester
    request = await ctx.call("advice.request", {"question": "Explain interface"})
    child = await store.get_run(request["request_id"])
    attempt = await store.latest_attempt(child.id)
    await store.kv_set(f"crew.control:{ctx.run_id}", {"cancelled": True})
    loop = SimpleNamespace(store=store, _release=AsyncMock())
    result = SentinelResult(
        attempt_id=attempt.id,
        outcome=Outcome.INTERRUPTED,
        interrupted=True,
        reason="interrupted: paused",
        failure_class=FailureClass.INFRA,
    )
    await finish_advice(loop, child, attempt, result, sentinel=None)
    assert (await store.get_attempt(attempt.id)).state == State.PARKED
    assert len(await store.list_run_events(child.id, kind="advice.result")) == 1


async def test_cancelled_parent_terminalizes_even_explicitly_paused_queued_advisor(requester, store):
    ctx, _ = requester
    request = await ctx.call("advice.request", {"question": "Explain interface"})
    attempt = await store.latest_attempt(request["request_id"])
    policy = await store.get_policy(attempt.id)
    await store.set_policy(attempt.id, policy.model_copy(update={"paused": True}))
    await store.kv_set(f"crew.control:{ctx.run_id}", {"cancelled": True})
    await expire_advice(SimpleNamespace(store=store, cfg=config.Config()))
    assert (await store.get_attempt(attempt.id)).state == State.PARKED
    assert (await store.get_policy(attempt.id)).paused is True


async def test_repeated_pause_does_not_reset_advisor_token_allowance(requester, store):
    from fleet.sentinel import SentinelResult

    ctx, _ = requester
    request = await ctx.call("advice.request", {"question": "Explain interface"})
    child = await store.get_run(request["request_id"])
    attempt = await store.latest_attempt(child.id)
    loop = SimpleNamespace(store=store, _release=AsyncMock())
    result = SentinelResult(
        attempt_id=attempt.id,
        outcome=Outcome.INTERRUPTED,
        interrupted=True,
        reason="interrupted: paused",
        failure_class=FailureClass.INFRA,
    )
    await store.add_tokens(attempt.id, 600, 0)
    await finish_advice(loop, child, attempt, result, sentinel=None)
    await store.add_tokens(attempt.id, 700, 0)
    await finish_advice(loop, child, attempt, result, sentinel=None)
    assert (await store.get_policy(attempt.id)).tokens == ctx.advice_tokens - 1300
    assert await store.list_run_events(child.id, kind="advice.result") == []
