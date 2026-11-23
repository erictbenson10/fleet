"""Local-first independent review and shared paid-usage limits."""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from wp2_support import REPO, make_attempt, make_config, make_reconcile, seed_model

from fleet.gitea import FakeGitea
from fleet.harness.claude_code import ClaudeCodeHarness, parse_stream
from fleet.model import EventKind, State, Tier, Verdict
from fleet.workflow import PodSpec, load_workflow


async def test_routine_review_uses_local_model_even_when_paid_is_healthy(store, tmp_path):
    cfg = make_config(tmp_path)
    await seed_model(store)
    await seed_model(store, "test-review", tier=Tier.REVIEW)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    model, harness, fallback = await loop.select_critic_model(PodSpec(model="test-review", harness="claude-code"))
    assert model.name == "test-ic"
    assert harness == "fake"
    assert fallback is False
    assert await store.paid_usage() == []


async def test_default_local_critic_cannot_delegate_to_native_subagents(store, tmp_path):
    """A routine reviewer must not turn one review into a finder fan-out."""
    from fleet.harness.dsh import DshHarness

    cfg = make_config(tmp_path)
    _, attempt = await make_attempt(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    critic = loop._default_critic(attempt, PodSpec(harness="dsh", read_only=True))
    assert isinstance(critic, DshHarness)
    assert critic.allow_subagents is False
    # Implementation pods and explicitly constructed watched deep-review
    # harnesses retain the native delegation capability.
    assert DshHarness(cfg).allow_subagents is True


async def test_unavailable_local_is_not_permission_to_spend(store, tmp_path):
    cfg = make_config(tmp_path)
    await seed_model(store, "test-review", tier=Tier.REVIEW)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    model, _, _ = await loop.select_critic_model(PodSpec(model="test-review", harness="claude-code"))
    assert model is None
    paid, harness, _ = await loop.select_critic_model(
        PodSpec(model="test-review", harness="claude-code"), paid_reason="security review"
    )
    assert paid.name == "test-review"
    assert harness == "claude-code"


def _full_plane_config(tmp_path, **overrides):
    """One deployment whose pool a single fix lease fills exactly.

    With `ctx_reserve` {fix: 2_000, review: 2_000} and `subagent_headroom` 4,
    one lease of 262_144 uses the whole pool and the review's 10_000-token
    reservation no longer fits — the live fleet's 1,572,864-of-1,584,579
    state from #242, scaled down.
    """
    return make_config(
        tmp_path,
        model_plane={
            "kv_pool_tokens": {"test-ic": 262_144},
            "ctx_reserve": {"triage": 1_000, "fix": 2_000, "review": 2_000},
            "subagent_headroom": 4,
            "probe_interval_s": 86_400,
        },
        **overrides,
    )


async def test_full_model_plane_leaves_the_review_waiting_not_parked(store, tmp_path):
    """A full KV plane is a busy night, not a verdict (issue #242).

    `run_critic` used to read "no deployment has room for the review
    reservation" as an advisory verdict and park the run — a terminal state
    that needs a human — on the very tick a review arrived at capacity. The
    attempt must stay `review` and the next tick must retry it.
    """
    cfg = _full_plane_config(tmp_path)
    run, attempt = await make_attempt(store, issue=242, state=State.REVIEW)
    _run2, holder = await make_attempt(store, issue=243)
    model = await seed_model(store)
    await store.set_lease(holder.id, "test-node", 60, model=model, ctx_reserve=262_144)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    assert await loop.run_critic(run, attempt) is None

    after = await store.get_attempt(attempt.id)
    assert after.state is State.REVIEW, "a full model plane must not park the run"
    assert [e.payload["reason"] for e in await store.list_events(attempt.id, kind="review.waiting")] == [
        "no reviewer model is available"
    ]
    assert await store.list_events(attempt.id, kind="verdict") == []

    # The next tick retries; the wait re-drives without multiplying events
    # and without moving state.
    assert await loop.run_critic(run, attempt) is None
    assert (await store.get_attempt(attempt.id)).state is State.REVIEW
    assert len(await store.list_events(attempt.id, kind="review.waiting")) == 1
    assert await store.list_events(attempt.id, kind="verdict") == []


async def test_review_waiting_out_the_deadline_degrades_to_advisory(store, tmp_path, monkeypatch):
    """The wait is bounded: past `call_wall_s` without room, it parks advisory.

    A reviewer that never becomes available must not hold a review open
    forever — the bound is what turns "wait for the next tick" into "wait for
    the next tick, up to the deadline, then a human-visible advisory park".
    """
    from datetime import timedelta

    import fleet.reconcile as reconcile_module

    cfg = _full_plane_config(tmp_path)
    deadline = cfg.review_routing.call_wall_s
    run, attempt = await make_attempt(store, issue=244, state=State.REVIEW)
    _run2, holder = await make_attempt(store, issue=245)
    model = await seed_model(store)
    await store.set_lease(holder.id, "test-node", 60, model=model, ctx_reserve=262_144)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    assert await loop.run_critic(run, attempt) is None
    assert (await store.get_attempt(attempt.id)).state is State.REVIEW

    class AgedNow(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(seconds=deadline + 1)

    monkeypatch.setattr(reconcile_module, "datetime", AgedNow)
    verdict = await loop.run_critic(run, attempt)

    assert verdict is Verdict.ADVISORY
    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED
    verdicts = await store.list_events(attempt.id, kind="verdict")
    assert len(verdicts) == 1
    assert "no reviewer model is available" in verdicts[0].payload["reason"]


async def test_paid_reservations_are_atomic_across_crew_children(store):
    root, attempt = await make_attempt(store)
    child = await store.create_run(REPO, 1, "bugfix", parent_run_id=root.id, task_id="backend")
    other = await store.create_attempt(child.id)
    results = await asyncio.gather(
        store.reserve_paid_call("one", attempt.id, root.id, 60, 100, 100, "risk"),
        store.reserve_paid_call("two", other.id, root.id, 60, 100, 100, "advice"),
    )
    assert sum(results) == 1
    calls = await store.paid_usage(root.id)
    assert len(calls) == 1
    assert calls[0]["reserved_tokens"] == 60
    assert not await store.reserve_paid_call(calls[0]["id"], attempt.id, root.id, 60, 1000, 1000, "duplicate")


async def test_unknown_usage_is_charged_and_known_usage_is_accounted(store):
    root, attempt = await make_attempt(store)
    assert await store.reserve_paid_call("unknown", attempt.id, root.id, 60, 100, 100, "risk")
    await store.finish_paid_call("unknown", None)
    assert not await store.reserve_paid_call("blocked", attempt.id, root.id, 50, 100, 100, "retry")
    assert await store.reserve_paid_call("known", attempt.id, root.id, 40, 100, 100, "risk")
    await store.finish_paid_call("known", 5)
    assert await store.reserve_paid_call("room", attempt.id, root.id, 30, 100, 100, "risk")


async def test_day_limit_shared_between_unrelated_runs(store):
    root, attempt = await make_attempt(store)
    second, other = await make_attempt(store, issue=2)
    assert await store.reserve_paid_call("first", attempt.id, root.id, 60, 100, 100, "risk")
    assert not await store.reserve_paid_call("second", other.id, second.id, 60, 100, 100, "risk")


async def test_paid_review_never_calls_harness_before_evidence_is_ready(store, tmp_path):
    root, attempt = await make_attempt(store)
    cfg = make_config(tmp_path)
    paid = await seed_model(store, "test-review", tier=Tier.REVIEW)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    loop._require_ci_green = AsyncMock(return_value=(True, ""))
    loop._prepare_review_evidence = AsyncMock(return_value=(False, "missing tests"))
    loop.critic_factory = lambda *args: (_ for _ in ()).throw(AssertionError("must not spend"))
    outcome = await loop._run_critic_pod(root, attempt, None, PodSpec(), paid, "claude-code", None)
    assert outcome.verdict is None
    assert outcome.interrupted is True
    assert outcome.reasons == "paid review not ready: missing tests"
    assert await store.paid_usage() == []


async def test_approval_on_old_sha_cannot_merge_new_head(store, tmp_path):
    root, attempt = await make_attempt(store)
    gitea = FakeGitea()
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="fix", body="")
    await store.add_event(
        attempt.id, EventKind.VERDICT, {"verdict": "approved", "independent": True, "head_sha": "a" * 40}
    )
    loop = make_reconcile(store, make_config(tmp_path), gitea, tmp_path)
    ok, why = await loop._require_approved(root, attempt)
    assert not ok and "current PR head" in why
    await store.add_event(
        attempt.id, EventKind.VERDICT, {"verdict": "approved", "independent": True, "head_sha": pr.head_sha}
    )
    assert await loop._require_approved(root, attempt) == (True, "")


def test_claude_stream_does_not_bill_final_summary_twice():
    text = "\n".join(
        json.dumps(v)
        for v in [
            {"type": "assistant", "message": {"usage": {"input_tokens": 10, "output_tokens": 2}}},
            {"type": "assistant", "message": {"usage": {"input_tokens": 20, "output_tokens": 3}}},
            {"type": "result", "result": "done", "usage": {"input_tokens": 30, "output_tokens": 5}},
        ]
    )
    assert parse_stream(text) == ("done", (30, 5, 0), False)


async def test_cancelled_claude_pump_kills_paid_process():
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", "import time; time.sleep(30)", stdout=asyncio.subprocess.PIPE
    )
    task = asyncio.create_task(ClaudeCodeHarness()._pump(proc, 60, AsyncMock()))
    await asyncio.sleep(0.02)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    assert proc.returncode is not None


async def test_paused_review_does_not_spawn_or_spend(store, tmp_path):
    root, attempt = await make_attempt(store, state=State.REVIEW)
    await store.set_policy(attempt.id, {"paused": True}, by="test")
    loop = make_reconcile(store, make_config(tmp_path), FakeGitea(), tmp_path)
    assert await loop.review() == 0
    assert await store.paid_usage() == []


async def _scripted_review(
    store, tmp_path, *, event_mode="matching", outcome=None, change_policy=False, pod=None, harness_name="fake"
):
    from types import SimpleNamespace

    from fleet.model import Outcome, Policy
    from fleet.sentinel import SentinelResult

    run, attempt = await make_attempt(store, state=State.REVIEW)
    before = Policy(tools=["git.commit", "git.push"], tokens=900000, egress=["original.example"])
    await store.set_policy(attempt.id, before)
    model = await seed_model(store)
    loop = make_reconcile(store, make_config(tmp_path), FakeGitea(), tmp_path)
    head = "a" * 40
    observed = []
    if harness_name == "claude-code":
        loop._require_ci_green = AsyncMock(return_value=(True, ""))
        loop._prepare_review_evidence = AsyncMock(return_value=(True, ""))

    async def run_attempt(*args, **kwargs):
        policy = await store.get_policy(attempt.id)
        observed.append(policy)
        assert kwargs["read_only"] is True
        if event_mode != "none":
            session = policy.review_session if event_mode != "wrong-session" else "old-review"
            await store.add_event(
                attempt.id,
                "review.result",
                {
                    "session": session,
                    "head_sha": head if event_mode != "wrong-sha" else "b" * 40,
                    "verdict": "approved",
                    "reason": "Checked tests and interface",
                },
            )
            if event_mode in {"conflicting", "buried-conflict"}:
                await store.add_event(
                    attempt.id,
                    "review.result",
                    {
                        "session": session,
                        "head_sha": head,
                        "verdict": "held",
                        "reason": "Contradictory decision",
                    },
                )
                if event_mode == "buried-conflict":
                    for _ in range(12):
                        await store.add_event(attempt.id, "review.result", {
                            "session": session, "head_sha": head, "verdict": "approved", "reason": "Repeated answer",
                        })
        if change_policy:
            await store.set_policy(
                attempt.id,
                policy.model_copy(
                    update={
                        "paused": True,
                        "tools": ["git.status"],
                        "egress": ["operator-restricted.example"],
                        "tokens": 123,
                    }
                ),
                by="operator",
            )
        return SentinelResult(
            attempt_id=attempt.id,
            outcome=outcome or Outcome.DONE,
            head_sha=head,
            summary="Review finished without legacy verdict line",
        )

    sentinel = SimpleNamespace(run_attempt=run_attempt, cleanup=AsyncMock())
    loop.sentinel_factory = lambda: sentinel
    loop.critic_factory = lambda *args: object()
    outcome = await loop._run_critic_pod(
        run, attempt, None, pod or PodSpec(read_only=True), model, harness_name, None
    )
    return run, attempt, loop, observed, outcome


@pytest.mark.parametrize("workflow,stage", [
    ("bugfix", "review"), ("feature", "review"), ("supervised-bugfix", "review"),
    ("supervised-feature", "review"), ("consolidate", "review"),
    ("bugfix", "adversarial-review"), ("feature", "adversarial-review"),
])
async def test_shipped_review_stage_keeps_its_read_and_verdict_tools_in_live_policy(store, tmp_path, workflow, stage):
    pod = load_workflow(
        Path(__file__).resolve().parents[1] / "workflows" / f"{workflow}.yaml", make_config(tmp_path)
    ).stage(stage).pod
    _, _, _, observed, outcome = await _scripted_review(store, tmp_path, pod=pod)
    assert outcome.verdict is Verdict.APPROVED
    assert {"gitea.search", "review.verdict"} <= set(observed[0].tools)
    assert "build.run" in observed[0].tools, "shipped critics must be able to repair current-head build evidence"
    assert observed[0].review_session
    if stage == "adversarial-review":
        assert {"build.run", "ci.status", "ci.logs"} <= set(observed[0].tools)
    assert not {"git.commit", "git.push", "gitea.pr.open", "gitea.label"}.intersection(observed[0].tools)


async def test_unsandboxed_host_reviewer_cannot_execute_test_or_build_commands(store, tmp_path):
    pod = PodSpec(read_only=True, tools=["git.status", "tests.run", "build.run", "review.verdict", "git.push"])
    _, _, _, observed, _ = await _scripted_review(store, tmp_path, pod=pod, harness_name="claude-code")
    assert observed[0].tools == ["git.status", "review.verdict"]


async def test_structured_verdict_requires_current_session_and_exact_revision(store, tmp_path):
    from fleet.model import Verdict

    _, attempt, loop, observed, outcome = await _scripted_review(store, tmp_path)
    assert outcome.verdict is Verdict.APPROVED
    assert loop._review_heads[attempt.id] == "a" * 40
    assert observed[0].review_session
    assert observed[0].enforce_usage is True
    assert "review.verdict" in observed[0].tools
    assert "crew.send" in observed[0].tools
    assert "ci.status" in observed[0].tools
    assert not {"git.commit", "git.push", "gitea.pr.open"}.intersection(observed[0].tools)
    restored = await store.get_policy(attempt.id)
    assert restored.review_session is None
    assert restored.tools == ["git.commit", "git.push"]


async def test_old_session_approval_is_not_reused(store, tmp_path):
    _, attempt, loop, _, outcome = await _scripted_review(store, tmp_path, event_mode="wrong-session")
    assert outcome.verdict is None
    assert attempt.id not in loop._review_heads


async def test_mismatched_revision_approval_is_not_reused(store, tmp_path):
    _, attempt, loop, _, outcome = await _scripted_review(store, tmp_path, event_mode="wrong-sha")
    assert outcome.verdict is None
    assert attempt.id not in loop._review_heads


async def test_conflicting_structured_verdicts_do_not_approve(store, tmp_path):
    _, _, _, _, outcome = await _scripted_review(store, tmp_path, event_mode="conflicting")
    assert outcome.verdict is None
    assert "conflicting" in outcome.reasons


async def test_error_outcome_cannot_approve_even_with_structured_approval(store, tmp_path):
    from fleet.model import Outcome

    _, attempt, loop, _, outcome = await _scripted_review(store, tmp_path, outcome=Outcome.ERROR)
    assert outcome.verdict is None
    assert "failed" in outcome.reasons
    assert attempt.id not in loop._review_heads


async def test_review_restoration_preserves_operator_restrictions_changed_mid_call(store, tmp_path):
    _, attempt, _, _, _ = await _scripted_review(store, tmp_path, change_policy=True)
    restored = await store.get_policy(attempt.id)
    assert restored.paused is True
    assert restored.tools == ["git.status"]
    assert restored.egress == ["operator-restricted.example"]
    assert restored.tokens == 123
    assert restored.review_session is None


async def test_critic_factory_failure_restores_policy_and_releases_lease(store, tmp_path):
    from fleet.model import Policy

    run, attempt = await make_attempt(store, state=State.REVIEW)
    original = Policy(tools=["git.status"], tokens=12345)
    await store.set_policy(attempt.id, original)
    model = await seed_model(store)
    loop = make_reconcile(store, make_config(tmp_path), FakeGitea(), tmp_path)
    loop.critic_factory = lambda *args: (_ for _ in ()).throw(RuntimeError("bad harness configuration"))
    outcome = await loop._run_critic_pod(run, attempt, None, PodSpec(), model, "fake", None)
    assert outcome.verdict is None
    assert outcome.interrupted is True
    assert "bad harness configuration" in outcome.reasons
    assert (await store.get_policy(attempt.id)) == original
    assert (await store.get_attempt(attempt.id)).lease_expires is None


async def test_review_verdict_tool_requires_active_session_and_records_real_head(store, tmp_path):
    import subprocess

    import pytest

    from fleet.mcp_tools import HANDLERS, ToolContext, ToolError
    from fleet.model import Policy

    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "base",
        ],
        cwd=tmp_path,
        check=True,
    )
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=tmp_path, text=True).strip()
    _, attempt = await make_attempt(store, state=State.REVIEW)
    ctx = ToolContext(store=store, attempt_id=attempt.id, workdir=tmp_path, handlers=HANDLERS)
    with pytest.raises(ToolError, match="no active reviewer session"):
        await ctx.call("review.verdict", {"verdict": "approved", "reason": "inspected"})
    await store.set_policy(attempt.id, Policy(tools=["review.verdict"], review_session="test-review-session"))
    verdict = await ctx.call("review.verdict", {"verdict": "approved", "reason": "inspected"})
    assert verdict["head_sha"] == head
    records = await store.list_events(attempt.id, kind="review.result")
    assert len(records) == 1
    assert records[0].payload["session"] == "test-review-session"
    assert records[0].payload["head_sha"] == head


async def test_repeated_approval_cannot_hide_earlier_conflicting_session_verdict(store, tmp_path):
    _, _, _, _, outcome = await _scripted_review(store, tmp_path, event_mode="buried-conflict")
    assert outcome.verdict is None
    assert "conflicting" in outcome.reasons
