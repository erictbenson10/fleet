"""Explicit premium escalation is authenticated, revision-bound and preflighted."""

from unittest.mock import AsyncMock

from aiohttp.test_utils import TestClient, TestServer
from wp2_support import REPO, make_attempt, make_config, make_reconcile, seed_model

from fleet.api import build_app
from fleet.gitea import FakeGitea
from fleet.harness.claude_code import ClaudeCodeHarness
from fleet.model import EventKind, State, Tier
from fleet.workflow import PodSpec


async def test_operator_escalation_records_reason_and_head_without_spending(store, tmp_path):
    run, attempt = await make_attempt(store, state=State.PARKED)
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="fix", body="")
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    async with TestClient(TestServer(build_app(store, cfg, token="admin", reconcile=loop))) as client:
        path = f"/api/runs/{run.id}/review-escalation"
        assert (await client.post(path, json={"reason": "ambiguous security boundary"})).status == 401
        response = await client.post(
            path, json={"reason": "ambiguous security boundary"}, headers={"Authorization": "Bearer admin"}
        )
        assert response.status == 202
        assert (await response.json())["head_sha"] == pr.head_sha
    assert (await store.get_attempt(attempt.id)).state == State.REVIEW
    assert await store.kv_get(f"review.escalation:{run.id}") == {
        "reason": "ambiguous security boundary", "head_sha": pr.head_sha,
    }
    assert await store.paid_usage() == []


async def test_operator_escalation_cannot_resume_deliberately_paused_attempt(store, tmp_path):
    run, attempt = await make_attempt(store, state=State.PARKED)
    await store.set_policy(attempt.id, {"paused": True})
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    async with TestClient(TestServer(build_app(store, cfg, token="admin", reconcile=loop))) as client:
        response = await client.post(
            f"/api/runs/{run.id}/review-escalation",
            json={"reason": "please inspect"}, headers={"Authorization": "Bearer admin"},
        )
        assert response.status == 409
    assert (await store.get_policy(attempt.id)).paused
    assert (await store.get_attempt(attempt.id)).state == State.PARKED
    assert await store.paid_usage() == []


async def test_missing_paid_binary_cannot_reserve_or_start_provider_call(store, tmp_path):
    run, attempt = await make_attempt(store, state=State.REVIEW)
    cfg = make_config(tmp_path)
    cfg.harness.claude_code.bin = str(tmp_path / "missing-claude")
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    model = await seed_model(store, "test-review", tier=Tier.REVIEW)
    loop._require_ci_green = AsyncMock(return_value=(True, ""))
    loop._prepare_review_evidence = AsyncMock(return_value=(True, ""))
    loop.critic_factory = lambda *args: ClaudeCodeHarness(cfg)
    loop.sentinel_factory = lambda: (_ for _ in ()).throw(AssertionError("must not start"))
    outcome = await loop._run_critic_pod(run, attempt, None, PodSpec(), model, "claude-code", None)
    assert outcome.verdict is None
    assert outcome.interrupted is True
    assert "not ready" in outcome.reasons and "executable" in outcome.reasons
    assert await store.paid_usage() == []


async def test_crew_api_exposes_serializable_paid_reservations(store, tmp_path):
    run, attempt = await make_attempt(store)
    assert await store.reserve_paid_call(
        "test", attempt.id, run.id, 10, 100, 100, "explicit review", model="critic", provider="claude-code"
    )
    await store.finish_paid_call("test", 6, tokens_in=3, tokens_out=2, tokens_cache=1)
    async with TestClient(TestServer(build_app(store, make_config(tmp_path), token="admin"))) as client:
        response = await client.get(f"/api/crews/{run.id}")
        assert response.status == 200
        body = await response.json()
        assert body["paid_calls"][0]["reserved_tokens"] == 10
        assert body["paid_calls"][0]["reason"] == "explicit review"
        assert body["paid_calls"][0]["model"] == "critic"
        assert body["paid_calls"][0]["provider"] == "claude-code"
        assert body["paid_calls"][0]["used_tokens"] == 6
        assert body["paid_calls"][0]["tokens_cache"] == 1


async def test_pause_arriving_after_review_stops_landing_before_provider_call(store, tmp_path):
    run, attempt = await make_attempt(store, state=State.REVIEW)
    loop = make_reconcile(store, make_config(tmp_path), FakeGitea(), tmp_path)
    loop.gitea.merge_pr = AsyncMock(return_value=True)
    await store.set_policy(attempt.id, {"paused": True})
    assert not await loop._stage_merge(run, attempt, loop.workflow_for(run).stage("merge"), None, None)
    loop.gitea.merge_pr.assert_not_awaited()
    assert (await store.get_policy(attempt.id)).paused
    assert "deliberately paused" in (await store.get_attempt(attempt.id)).reason


async def test_crew_cancellation_arriving_after_review_stops_landing(store, tmp_path):
    parent, _ = await make_attempt(store, issue=2)
    run = await store.create_run(REPO, 2, "bugfix", parent_run_id=parent.id, task_id="integration")
    attempt = await store.create_attempt(run.id, state=State.REVIEW)
    loop = make_reconcile(store, make_config(tmp_path), FakeGitea(), tmp_path)
    loop.gitea.merge_pr = AsyncMock(return_value=True)
    await store.kv_set(f"crew.control:{parent.id}", {"cancelled": True, "paused": True})
    assert not await loop._stage_merge(run, attempt, loop.workflow_for(run).stage("merge"), None, None)
    loop.gitea.merge_pr.assert_not_awaited()
    assert "cancelled" in (await store.get_attempt(attempt.id)).reason


async def test_merge_passes_reviewed_head_to_provider_when_commit_changes_during_request(store, tmp_path):
    run, attempt = await make_attempt(store, state=State.REVIEW)
    gitea = FakeGitea()
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="fix", body="")
    await store.add_event(attempt.id, EventKind.VERDICT, {
        "verdict": "approved", "independent": True, "head_sha": pr.head_sha,
    })
    loop = make_reconcile(store, make_config(tmp_path), gitea, tmp_path)
    loop.merge_requirements = AsyncMock(return_value=(True, ""))
    original_merge = gitea.merge_pr
    expected_heads = []

    async def push_during_merge(repo, number, **kwargs):
        expected_heads.append(kwargs.get("expected_head"))
        # Provider reads return snapshots; change the fake server's live PR.
        gitea.prs[repo][0].head_sha = "b" * 40
        return await original_merge(repo, number, **kwargs)

    gitea.merge_pr = push_during_merge
    assert not await loop._stage_merge(run, attempt, loop.workflow_for(run).stage("merge"), None, None)
    assert expected_heads == [pr.head_sha]
    assert not (await gitea.get_pr(REPO, pr.number)).merged
    assert (await store.get_attempt(attempt.id)).state == State.PARKED
    assert "merge failed" in (await store.get_attempt(attempt.id)).reason
