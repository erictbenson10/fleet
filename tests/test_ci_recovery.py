"""Regression coverage for incomplete CI, stale events and continuation (#1721)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from wp2_support import REPO, git, make_attempt, make_config, make_origin, make_reconcile

from fleet.ci import classify_ci
from fleet.evidence import provenance, reusable
from fleet.gitea import CIStatus, FakeGitea
from fleet.model import EventKind, FailureClass, Outcome, Policy, State
from fleet.reconcile import TickReport
from fleet.sentinel import SentinelResult
from fleet.workflow import Stage


@pytest.fixture
async def ci_world(store, tmp_path):
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Regression", labels=["bug"])
    run, attempt = await make_attempt(store, state=State.CI_WAIT)
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    await store.add_event(attempt.id, EventKind.PUSH, {"pr": pr.number})
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    return SimpleNamespace(cfg=cfg, store=store, gitea=gitea, run=run, attempt=attempt, pr=pr, loop=loop)


def failure(w, *, state="failure", log="FAILED tests/test_gate.py::test_security", pending=False):
    contexts = {"security": state}
    if pending:
        contexts["unit"] = "pending"
    w.gitea.set_ci(REPO, w.pr.head_sha, state, contexts)
    w.gitea.diagnostics = {
        (REPO, w.pr.head_sha): {
            "sha": w.pr.head_sha,
            "jobs": [{"id": 44, "run_id": 22, "run_attempt": 1, "status": state, "log_excerpt": log}],
            "errors": [],
        }
    }


async def test_all_checks_finish_before_one_repair_and_policy_is_retained(ci_world):
    w = ci_world
    await w.store.set_policy(w.attempt.id, Policy(tools=["ci.status", "tests.run"], tokens=800, wall_s=90))
    failure(w, pending=True)
    await w.loop.poll_ci()
    assert len(await w.store.list_attempts(run_id=w.run.id)) == 1
    failure(w)
    await asyncio.gather(w.loop.poll_ci(), w.loop.poll_ci())
    attempts = await w.store.list_attempts(run_id=w.run.id)
    assert len(attempts) == 2
    assert attempts[1].policy.tokens == 800 and attempts[1].policy.wall_s == 90
    assert attempts[1].policy.tools == ["ci.status", "tests.run"]
    events = await w.store.list_events(attempt_id=w.attempt.id, kind=EventKind.CI)
    assert any(e.payload.get("diagnostics", {}).get("jobs", [{}])[0].get("log_excerpt") for e in events)


async def test_webhook_scan_does_not_block_the_scheduler(ci_world, monkeypatch):
    w = ci_world
    entered, finish = asyncio.Event(), asyncio.Event()

    async def slow_scan(report):
        entered.set()
        await finish.wait()
        return 1

    monkeypatch.setattr(w.loop, "_poll_ci_locked", slow_scan)
    background = asyncio.create_task(w.loop.poll_ci())
    try:
        await asyncio.wait_for(entered.wait(), timeout=1)
        report = TickReport()
        assert await asyncio.wait_for(w.loop.poll_ci(report), timeout=0.2) == 0
        assert report.ci_scan_busy
        assert not background.done(), "the original reconciliation remains active"
    finally:
        finish.set()
        await background


async def test_ci_waits_precede_bounded_fair_parked_batches(ci_world, tmp_path):
    w = ci_world
    w.cfg.ci.parked_poll_batch = 2
    parked = []
    for n in range(2, 7):
        _, attempt = await make_attempt(w.store, issue=n, state=State.PARKED)
        parked.append(attempt.id)
    seen = []
    for _ in range(3):
        batch = await w.loop._ci_poll_candidates()
        assert batch[0].id == w.attempt.id
        assert len(batch) == 3
        seen.extend(a.id for a in batch[1:])
    assert set(seen[:5]) == set(parked), "every parked job is reached before the rotation repeats"
    assert len(set(seen[:5])) == 5
    # A new daemon resumes the durable rotation, rather than restarting at A.
    fresh_loop = make_reconcile(w.store, w.cfg, w.gitea, tmp_path)
    batch = await fresh_loop._ci_poll_candidates()
    assert batch[1].id == seen[1]


async def test_infrastructure_reruns_ci_without_spending_product_attempt(ci_world):
    w = ci_world
    failure(w, state="error", log="runner disconnected")
    await w.loop.poll_ci()
    await w.loop.poll_ci()
    assert w.gitea.calls["retry_ci"] == 1
    assert len(await w.store.list_attempts(run_id=w.run.id)) == 1
    assert (await w.store.get_attempt(w.attempt.id)).state == State.CI_WAIT


async def test_ambiguous_failure_does_not_silently_spend_an_attempt(ci_world):
    w = ci_world
    failure(w, log="process exited 1")
    await w.loop.poll_ci()
    assert len(await w.store.list_attempts(run_id=w.run.id)) == 1
    assert (await w.store.get_attempt(w.attempt.id)).state == State.CI_WAIT


async def test_missing_ci_has_a_durable_deadline(ci_world, monkeypatch):
    w = ci_world
    await w.loop.poll_ci()
    future = datetime.now(UTC) + timedelta(seconds=w.cfg.ci_wait_timeout_s + 1)
    monkeypatch.setattr("fleet.reconcile.datetime", SimpleNamespace(now=lambda _: future))
    await w.loop.poll_ci()
    attempt = await w.store.get_attempt(w.attempt.id)
    assert attempt.state == State.PARKED
    assert "CI timeout" in attempt.reason
    assert attempt.failure_class == FailureClass.INFRA


async def test_head_change_during_diagnostics_discards_old_failure(ci_world):
    w = ci_world
    failure(w)

    async def diagnostics(repo, sha):
        w.gitea.prs[repo][0].head_sha = "new-green-head"
        return w.gitea.diagnostics[(repo, sha)]

    w.gitea.ci_diagnostics = diagnostics
    await w.loop.poll_ci()
    assert len(await w.store.list_attempts(run_id=w.run.id)) == 1
    assert (await w.store.get_attempt(w.attempt.id)).state == State.CI_WAIT


async def test_external_merge_updates_run_without_rewriting_failure_history(ci_world):
    w = ci_world
    await w.store.update_attempt_state(
        w.attempt.id, State.PARKED, failure_class=FailureClass.TASK, reason="CI failure; attempts exhausted"
    )
    await w.gitea.merge_pr(REPO, w.pr.number)
    await w.loop.poll_ci()
    await w.loop.poll_ci()
    assert (await w.store.get_run(w.run.id)).state == State.DONE
    assert (await w.store.get_attempt(w.attempt.id)).reason == "CI failure; attempts exhausted"
    events = await w.store.list_events(attempt_id=w.attempt.id, kind=EventKind.MERGE)
    assert len(events) == 1 and events[0].payload["external"] is True


async def test_manual_pause_does_not_repair_or_rerun_ci(ci_world):
    w = ci_world
    await w.store.set_policy(w.attempt.id, Policy(paused=True))
    failure(w)
    await w.loop.poll_ci()
    assert "combined_status" not in w.gitea.calls
    assert len(await w.store.list_attempts(run_id=w.run.id)) == 1


async def test_current_head_green_reconciles_a_ci_timeout_only_after_evidence(ci_world):
    w = ci_world
    await w.store.update_attempt_state(w.attempt.id, State.PARKED, reason="CI timeout")
    w.gitea.set_ci(REPO, w.pr.head_sha, "success")
    w.loop.advance = AsyncMock()
    await w.loop.poll_ci()
    w.loop.advance.assert_not_awaited()
    from fleet.checklist import is_derived, render_pr_body
    await w.gitea.open_or_update_pr(REPO, head=w.attempt.branch, base="master", title="Fix",
                                    body=render_pr_body(issue=1))
    for gate in w.loop.workflow_for(w.run).stage("verify").gates:
        if is_derived(gate):
            await w.store.add_event(w.attempt.id, EventKind.EVIDENCE,
                {"type": gate, "ok": True, "provenance": {"head_sha": w.pr.head_sha}})
    await w.store.add_event(w.attempt.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": True})
    await w.loop.poll_ci()
    w.loop.advance.assert_awaited_once()


@pytest.mark.parametrize(
    ("state", "jobs", "expected"),
    [
        ("error", [], "infra"),
        ("failure", [{"status": "cancelled"}], "cancelled"),
        ("failure", [{"status": "in_progress"}], "pending"),
        ("failure", [{"status": "failure", "log_excerpt": "process died"}], "unknown"),
        ("failure", [{"status": "failure", "log_excerpt": "AssertionError: expected true"}], "product"),
    ],
)
def test_classification_preserves_evidence_distinctions(state, jobs, expected):
    assert classify_ci(CIStatus(state=state, contexts={"ci": state}), {"jobs": jobs}) == expected


async def test_strict_evidence_continuation_without_dummy_commit(ci_world, tmp_path):
    w = ci_world
    make_origin(tmp_path)
    workspace = tmp_path / "verification"
    git("clone", str(tmp_path / "origins" / f"{REPO}.git"), str(workspace), cwd=tmp_path)
    artifact = tmp_path / "tests.log"
    artifact.write_text("base failed; branch passed")
    binding = provenance(workspace, "master")
    evidence = {
        "type": "tests-red-green",
        "ok": True,
        "cmd": "pytest tests/test_gate.py",
        "artifact_path": str(artifact),
        "provenance": binding,
    }
    await w.store.add_event(w.attempt.id, EventKind.EVIDENCE, evidence)
    second = await w.store.create_attempt(w.run.id, 2, branch=w.attempt.branch)
    result = SentinelResult(
        attempt_id=second.id, outcome=Outcome.DONE, commits=0, branch_commits=1, workspace=workspace
    )
    assert await w.loop.verify_gates(second, result, None, Stage(id="verify", gates=["tests-red-green"])) == (True, "")
    carried = await w.store.list_events(attempt_id=second.id, kind=EventKind.EVIDENCE)
    assert carried[0].payload["reused_from"]
    for key in ("head_sha", "base_sha", "tree_sha"):
        assert not reusable(evidence, {**binding, key: "changed"})
    # `environment` is audit metadata, not an input (cornerstone/fleet#258): the
    # tool side stamps it with the pod alive and the verifier recomputes it after
    # `sandbox stop`, so requiring it to match discarded every bound, ok record.
    assert reusable(evidence, {**binding, "environment": "changed"})
    assert not reusable({**evidence, "provenance": {}}, binding)
    artifact.unlink()
    assert not reusable(evidence, binding)


async def test_latest_failed_evidence_revokes_an_earlier_success(ci_world, tmp_path):
    w = ci_world
    make_origin(tmp_path)
    workspace = tmp_path / "verified"
    git("clone", str(tmp_path / "origins" / f"{REPO}.git"), str(workspace), cwd=tmp_path)
    artifact = tmp_path / "tests.log"
    artifact.write_text("test result")
    payload = {
        "type": "tests-red-green",
        "ok": True,
        "cmd": "pytest",
        "artifact_path": str(artifact),
        "provenance": provenance(workspace, "master"),
    }
    await w.store.add_event(w.attempt.id, EventKind.EVIDENCE, payload)
    await w.store.add_event(w.attempt.id, EventKind.EVIDENCE, {**payload, "ok": False})
    stage = Stage(id="verify", gates=["tests-red-green"])
    result = SentinelResult(
        attempt_id=w.attempt.id,
        outcome=Outcome.DONE,
        branch_commits=1,
        workspace=workspace,
        evidence=["tests-red-green"],
    )
    assert await w.loop.verify_gates(w.attempt, result, None, stage) == (False, "missing evidence: tests-red-green")
    second = await w.store.create_attempt(w.run.id, 2, branch=w.attempt.branch)
    result.evidence = []
    assert await w.loop.verify_gates(second, result, None, stage) == (False, "missing evidence: tests-red-green")


async def test_tests_before_commit_bind_only_when_final_files_are_identical(ci_world, tmp_path):
    w = ci_world
    make_origin(tmp_path)
    workspace = tmp_path / "verified"
    git("clone", str(tmp_path / "origins" / f"{REPO}.git"), str(workspace), cwd=tmp_path)
    git("config", "user.email", "test@example.test", cwd=workspace)
    git("config", "user.name", "Test", cwd=workspace)
    changed = workspace / "src" / "thing.py"
    changed.write_text("VALUE = 2\n")
    before = provenance(workspace, "master")
    assert "src/thing.py" in git("diff", "--name-only", cwd=workspace), "provenance never stages real work"
    artifact = tmp_path / "tests.log"
    artifact.write_text("passed")
    payload = {
        "type": "tests-red-green",
        "ok": True,
        "cmd": "pytest",
        "artifact_path": str(artifact),
        "provenance": before,
    }
    await w.store.add_event(w.attempt.id, EventKind.EVIDENCE, payload)
    git("add", "src/thing.py", cwd=workspace)
    git("commit", "-m", "fix", cwd=workspace)
    after = provenance(workspace, "master")
    assert before["head_sha"] != after["head_sha"] and before["tree_sha"] == after["tree_sha"]
    stage = Stage(id="verify", gates=["tests-red-green"])
    result = SentinelResult(
        attempt_id=w.attempt.id, outcome=Outcome.DONE, commits=1, workspace=workspace, head_sha=after["head_sha"]
    )
    assert await w.loop.verify_gates(w.attempt, result, None, stage) == (True, "")
    recorded = (await w.store.list_events(attempt_id=w.attempt.id, kind=EventKind.EVIDENCE))[0]
    assert recorded.payload["bound_from"] and recorded.payload["provenance"]["head_sha"] == after["head_sha"]
    changed.write_text("VALUE = 3\n")
    assert await w.loop.verify_gates(w.attempt, result, None, stage) == (False, "missing evidence: tests-red-green")
    w.gitea.prs[REPO][0].head_sha = "another-head"
    assert await w.loop.verify_gates(w.attempt, None, None, stage) == (False, "missing evidence: tests-red-green")


async def test_new_ci_head_keeps_its_fresh_deadline_on_every_poll(ci_world, monkeypatch, tmp_path):
    w = ci_world
    w.cfg.ci.wait_deadline_s = 60
    w.cfg.ci_wait_timeout_s = 120
    await w.loop.poll_ci()
    future = datetime.now(UTC) + timedelta(seconds=180)
    monkeypatch.setattr("fleet.reconcile.datetime", SimpleNamespace(now=lambda _: future))
    w.gitea.prs[REPO][0].head_sha = "fresh-head-after-base-refresh"
    await w.loop.poll_ci()
    future += timedelta(seconds=1)
    fresh_loop = make_reconcile(w.store, w.cfg, w.gitea, tmp_path)
    await fresh_loop.poll_ci()
    assert (await w.store.get_attempt(w.attempt.id)).state == State.CI_WAIT
    # A restart must retain the new head's clock, and still expire a real wait.
    watch = await w.store.kv_get(f"ci.watch:{w.attempt.id}")
    assert watch["head_sha"] == "fresh-head-after-base-refresh"
    future += timedelta(seconds=61)
    await w.loop.poll_ci()
    assert (await w.store.get_attempt(w.attempt.id)).state == State.PARKED


async def test_accepted_infra_rerun_gets_a_bounded_fresh_wait(ci_world, monkeypatch):
    w = ci_world
    w.cfg.ci.wait_deadline_s = 60
    w.cfg.ci_wait_timeout_s = 120
    await w.loop.poll_ci()
    future = datetime.now(UTC) + timedelta(seconds=180)
    monkeypatch.setattr("fleet.reconcile.datetime", SimpleNamespace(now=lambda _: future))
    failure(w, log="runner lost contact: infrastructure failure")
    # Force the classifier's known cancelled-job route, retaining real retry plumbing.
    w.gitea.set_ci(REPO, w.pr.head_sha, "failure", {"security": "cancelled"})
    w.gitea.diagnostics[(REPO, w.pr.head_sha)]["jobs"][0]["status"] = "cancelled"
    await w.loop.poll_ci()
    future += timedelta(seconds=1)
    await w.loop.poll_ci()
    assert (await w.store.get_attempt(w.attempt.id)).state == State.CI_WAIT
    future += timedelta(seconds=61)
    await w.loop.poll_ci()
    assert (await w.store.get_attempt(w.attempt.id)).state == State.PARKED
