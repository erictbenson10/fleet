"""Crew graphs use real Postgres ownership, transactional dispatch and real git integration."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from pydantic import ValidationError
from wp2_support import REPO, git, make_config, make_origin

from fleet.crew import (
    CrewError,
    crew_blocker,
    prepare_inputs,
    queue_crew,
    reconcile_crews,
    task_workflow,
    validate_crew,
)
from fleet.model import Outcome, Run, State
from fleet.reconcile import fallback_workflow
from fleet.workflow import CrewTask, WorkflowSpec


def graph(**updates):
    tasks = [
        CrewTask(id="backend", workflow="bugfix", acceptance="API contract tested", instructions="Implement API"),
        CrewTask(id="frontend", workflow="bugfix", acceptance="UI contract tested", instructions="Implement UI"),
        CrewTask(id="integrate", workflow="bugfix", role="integration", depends_on=["backend", "frontend"],
                 acceptance="Combined tests, CI and independent review", instructions="Integrate accepted outputs"),
    ]
    return WorkflowSpec(name="full-stack", executor="crew", tasks=tasks, **updates)


@pytest.mark.parametrize("mutation", ["cycle", "unknown", "duplicate", "no_join", "two_integrators"])
def test_invalid_graph_rejected(mutation):
    value = graph().model_dump()
    if mutation == "cycle":
        value["tasks"][0]["depends_on"] = ["integrate"]
    elif mutation == "unknown":
        value["tasks"][0]["depends_on"] = ["missing"]
    elif mutation == "duplicate":
        value["tasks"][1]["id"] = "backend"
    elif mutation == "no_join":
        value["tasks"][2]["depends_on"] = ["backend"]
    else:
        value["tasks"][0]["role"] = "integration"
    with pytest.raises(ValidationError):
        WorkflowSpec.model_validate(value)


def test_graph_rejects_unknown_or_incomplete_worker_workflow():
    with pytest.raises(CrewError, match="unknown code"):
        validate_crew(graph(), {})
    with pytest.raises(CrewError, match="must include"):
        validate_crew(graph(), {"bugfix": WorkflowSpec(name="bugfix", stages=[])})


def test_worker_cannot_merge_but_integrator_retains_all_gates():
    base = fallback_workflow()
    for task in graph().tasks:
        run = Run(id="child", repo=REPO, issue=1, workflow="bugfix", parent_run_id="crew", task_id=task.id,
                  overrides={"crew_spec": task.model_dump()})
        result = task_workflow(base, run)
        if task.role != "integration":
            assert "merge" not in result.stage_ids()
            assert "close" not in result.stage_ids()
            assert result.stage("accept").requires == base.stage("merge").requires
        else:
            assert result.stage_ids() == base.stage_ids()
    assert task_workflow(base, Run(id="old", repo=REPO, issue=1, workflow="bugfix")) is base


async def setup_crew(store, tmp_path, spec=None):
    spec = spec or graph()
    workflows = {spec.name: spec, "bugfix": fallback_workflow()}
    queued = await queue_crew(store, repo=REPO, issue=1, spec=spec, workflows=workflows)
    return queued["crew"], SimpleNamespace(store=store, workflows=workflows, cfg=make_config(tmp_path))


async def test_parallel_dispatch_join_retry_and_restart_are_durable(store, tmp_path):
    crew, loop = await setup_crew(store, tmp_path)
    # Simultaneous controller ticks do not dispatch the same task twice.
    assert sum(await asyncio.gather(reconcile_crews(loop), reconcile_crews(loop))) == 2
    rows = {row["task_id"]: row for row in await store.list_crew_tasks(crew)}
    assert rows["backend"]["child_run_id"] != rows["frontend"]["child_run_id"]
    assert rows["integrate"]["child_run_id"] is None
    backend = await store.get_run(rows["backend"]["child_run_id"])
    frontend = await store.get_run(rows["frontend"]["child_run_id"])
    assert (await store.get_open_run(REPO, 1)).id == crew
    assert await store.crew_root(backend.id) == crew
    first = await store.latest_attempt(backend.id)
    await store.update_attempt_state(first.id, State.PARKED, outcome=Outcome.ERROR, reason="assertion failed")
    await store.update_crew_task(crew, "frontend", state="accepted", accepted_sha="a" * 40)
    other = await store.latest_attempt(frontend.id)
    await store.update_attempt_state(other.id, State.DONE, outcome=Outcome.DONE)
    assert await reconcile_crews(loop) == 0
    retry = await store.create_attempt(backend.id, branch=first.branch)
    assert retry.n == 2
    assert await reconcile_crews(loop) == 0
    await store.update_crew_task(crew, "backend", state="accepted", accepted_sha="b" * 40)
    await store.update_attempt_state(retry.id, State.DONE, outcome=Outcome.DONE)
    # A fresh loop has no in-memory graph state, and executes the join once.
    restarted = SimpleNamespace(store=store, workflows=loop.workflows, cfg=loop.cfg)
    assert await reconcile_crews(restarted) == 1
    assert await reconcile_crews(restarted) == 0
    rows = {row["task_id"]: row for row in await store.list_crew_tasks(crew)}
    integration = await store.get_run(rows["integrate"]["child_run_id"])
    assert integration.overrides["crew_inputs"] == {"frontend": "a" * 40, "backend": "b" * 40}
    assert len(await store.list_attempts(run_id=frontend.id)) == 1
    assert (await store.get_run(crew)).state != State.DONE
    end = await store.latest_attempt(integration.id)
    await store.update_attempt_state(end.id, State.DONE, outcome=Outcome.DONE)
    await reconcile_crews(restarted)
    assert (await store.get_run(crew)).state == State.DONE


async def test_crew_pause_cancel_budget_and_parallel_limits(store, tmp_path):
    spec = graph(crew_budget={"max_parallel": 1, "tokens": 100, "wall_s": 100})
    crew, loop = await setup_crew(store, tmp_path, spec)
    await store.kv_set(f"crew.control:{crew}", {"paused": True})
    assert await reconcile_crews(loop) == 0
    await store.kv_set(f"crew.control:{crew}", {})
    assert await reconcile_crews(loop) == 1
    assert await reconcile_crews(loop) == 0
    child = next(row["child_run_id"] for row in await store.list_crew_tasks(crew) if row["child_run_id"])
    run = await store.get_run(child)
    await store.kv_set(f"crew.control:{crew}", {"paused": True})
    assert await crew_blocker(store, run) == "crew paused"
    await store.kv_set(f"crew.control:{crew}", {})
    attempt = await store.latest_attempt(child)
    await store.add_tokens(attempt.id, tokens_in=100)
    assert await crew_blocker(store, run) == "shared crew budget exhausted"
    assert await reconcile_crews(loop) == 0
    snapshot = await store.crew_snapshot(child)
    assert snapshot["usage"]["tokens"] == 100
    assert all(row["reason"] == "shared crew budget exhausted" for row in snapshot["tasks"])
    await store.kv_set(f"crew.control:{crew}", {"cancelled": True})
    assert await crew_blocker(store, run) == "crew cancelled or finished"
    assert await reconcile_crews(loop) == 0
    assert (await store.get_run(crew)).state == State.DECLINED


async def test_old_operator_message_backlog_does_not_drop_first_page(store):
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id)
    ids = [await store.add_message(attempt.id, str(n), "operator") for n in range(45)]
    received = []
    while page := await store.pending_messages(attempt.id, limit=20):
        received.extend(event.id for event in page)
        await store.ack_messages(attempt.id, page[-1].id)
    assert received == ids


async def test_pinned_dependency_outputs_integrate_in_isolated_workspace(tmp_path):
    origin = make_origin(tmp_path)
    seed = tmp_path / "seed"
    outputs = {}
    for name in ("backend", "frontend"):
        git("checkout", "master", cwd=seed)
        git("checkout", "-b", name, cwd=seed)
        (seed / f"{name}.txt").write_text(name)
        git("add", ".", cwd=seed)
        git("commit", "-m", name, cwd=seed)
        outputs[name] = git("rev-parse", "HEAD", cwd=seed).strip()
        git("push", "origin", name, cwd=seed)
    workspace = tmp_path / "integration"
    git("clone", str(origin), str(workspace), cwd=tmp_path)
    git("config", "user.name", "integrator", cwd=workspace)
    git("config", "user.email", "integration@fleet.test", cwd=workspace)
    run = Run(id="task", repo=REPO, issue=1, workflow="bugfix", overrides={"crew_inputs": outputs})
    await prepare_inputs(run, SimpleNamespace(path=workspace))
    assert (workspace / "backend.txt").read_text() == "backend"
    assert (workspace / "frontend.txt").read_text() == "frontend"
    for sha in outputs.values():
        git("merge-base", "--is-ancestor", sha, "HEAD", cwd=workspace)
    head = git("rev-parse", "HEAD", cwd=workspace)
    await prepare_inputs(run, SimpleNamespace(path=workspace))
    assert git("rev-parse", "HEAD", cwd=workspace) == head


async def test_changed_output_invalidates_only_descendants_and_preserves_siblings(store, tmp_path):
    from fleet.crew import retry_crew_task

    crew, loop = await setup_crew(store, tmp_path)
    await reconcile_crews(loop)
    rows = {row["task_id"]: row for row in await store.list_crew_tasks(crew)}
    for key, sha in (("backend", "a" * 40), ("frontend", "b" * 40)):
        await store.update_crew_task(crew, key, state="accepted", accepted_sha=sha)
        attempt = await store.latest_attempt(rows[key]["child_run_id"])
        await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)
    assert await retry_crew_task(store, crew, "backend") == ["backend", "integrate"]
    assert await reconcile_crews(loop) == 1
    backend = await store.latest_attempt(rows["backend"]["child_run_id"])
    assert backend.n == 2
    assert backend.branch.endswith("backend-r2")
    with pytest.raises(CrewError, match="active"):
        await retry_crew_task(store, crew, "backend")
    fresh = {row["task_id"]: row for row in await store.list_crew_tasks(crew)}
    assert fresh["frontend"]["accepted_sha"] == "b" * 40
    assert fresh["integrate"]["child_run_id"] is None
    await store.update_crew_task(crew, "backend", state="accepted", accepted_sha="c" * 40)
    await store.update_attempt_state(backend.id, State.DONE, outcome=Outcome.DONE)
    assert await reconcile_crews(loop) == 1
    fresh = {row["task_id"]: row for row in await store.list_crew_tasks(crew)}
    integrated = await store.get_run(fresh["integrate"]["child_run_id"])
    assert integrated.overrides["crew_inputs"] == {"backend": "c" * 40, "frontend": "b" * 40}


async def test_real_tick_runs_parallel_children_then_reviewed_integration(store, tmp_path):
    from wp2_support import critic_harness, make_reconcile, seed_model

    from fleet.gitea import FakeGitea
    from fleet.harness.fake import FakeHarness

    origin = make_origin(tmp_path)
    await seed_model(store)
    cfg = make_config(tmp_path)

    class RepositoryGitea(FakeGitea):
        async def open_or_update_pr(self, repo, **kwargs):
            pr = await super().open_or_update_pr(repo, **kwargs)
            sha = git("rev-parse", kwargs["head"], cwd=origin).strip()
            for current in self._prs[repo]:
                if current.number == pr.number:
                    current.head_sha = sha
            self.set_ci(repo, sha, "success")
            return await self.get_pr(repo, pr.number)

    gitea = RepositoryGitea()
    gitea.seed_issue(REPO, 1, "Backend and frontend with integrated tests")
    started = []

    class TaskHarness(FakeHarness):
        def __init__(self, attempt):
            self.attempt = attempt
            task_id = attempt.branch.rsplit("/", 1)[-1]
            super().__init__([
                ("sleep", 0.05), ("touch", f"src/{task_id}.py", f"NAME = '{task_id}'\n"),
                ("commit", f"Implement {task_id}"),
                ("evidence", "tests-red-green", True, "/tmp/test-result"),
                ("evidence", "build-log", True, "/tmp/build-result"),
                ("exit", "done", f"Completed {task_id}"),
            ])

        async def run(self, **kwargs):
            run = await store.get_run(self.attempt.run_id)
            started.append(run.task_id)
            if run.task_id == "integrate":
                assert (kwargs["workdir"] / "src/backend.py").exists()
                assert (kwargs["workdir"] / "src/frontend.py").exists()
                # The receiving task explicitly accepts the pinned handoffs.
                await store.crew_inbox(self.attempt.id)
                pending = await store.pending_input_handoffs(run.id)
                for handoff in pending:
                    await store.acknowledge_crew_message(
                        self.attempt.id, handoff["message_id"], disposition="accepted",
                        reason="Verified both API contracts and pinned inputs before combined testing",
                    )
            return await super().run(**kwargs)

    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=TaskHarness,
                          critic_factory=lambda attempt, pod: critic_harness("approved"))
    spec = graph()
    loop.workflows = {"full-stack": spec, "bugfix": fallback_workflow()}
    queued = await queue_crew(store, repo=REPO, issue=1, spec=spec, workflows=loop.workflows)
    crew = queued["crew"]
    report = await loop.tick()
    assert report.admitted == 2
    assert loop.in_flight == 2
    await loop.wait_idle()
    assert sorted(started) == ["backend", "frontend"]
    assert gitea.calls.get("merge_pr", 0) == 0
    assert (await gitea.get_issue(REPO, 1)).state == "open"
    for _ in range(8):
        await loop.tick()
        await loop.wait_idle()
        if (await store.get_run(crew)).state == State.DONE:
            break
    snapshot = await store.crew_snapshot(crew)
    assert (await store.get_run(crew)).state == State.DONE, snapshot
    assert sorted(started[:2]) == ["backend", "frontend"]
    assert started[2:] == ["integrate"]
    assert gitea.calls.get("merge_pr", 0) == 1
    assert (await gitea.get_issue(REPO, 1)).state == "closed"
    assert [pr.merged for pr in gitea._prs[REPO]] == [False, False, True]


async def test_advisor_child_respects_parent_attempt_pause(store):
    parent = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(parent.id, policy={"paused": True})
    child = await store.create_run(REPO, 1, "__advisor__", parent_run_id=parent.id, task_id="advisor-one")
    assert await crew_blocker(store, child) == f"parent task {parent.id} paused"
    await store.set_policy(attempt.id, {"paused": False})
    assert await crew_blocker(store, child) is None


async def test_conflicting_accepted_outputs_require_resolution_before_verification(tmp_path):
    from fleet.crew import verify_inputs

    origin = make_origin(tmp_path)
    seed = tmp_path / "seed"
    outputs = {}
    for name, value in (("backend", 2), ("frontend", 3)):
        git("checkout", "master", cwd=seed)
        git("checkout", "-b", name, cwd=seed)
        (seed / "src/thing.py").write_text(f"VALUE = {value}\n")
        git("add", ".", cwd=seed)
        git("commit", "-m", name, cwd=seed)
        outputs[name] = git("rev-parse", "HEAD", cwd=seed).strip()
        git("push", "origin", name, cwd=seed)
    path = tmp_path / "integration"
    git("clone", str(origin), str(path), cwd=tmp_path)
    git("config", "user.name", "integrator", cwd=path)
    git("config", "user.email", "integration@fleet.test", cwd=path)
    run = Run(id="task", repo=REPO, issue=1, workflow="bugfix", overrides={"crew_inputs": outputs})
    workspace = SimpleNamespace(path=path)
    await prepare_inputs(run, workspace)
    ok, reason = await verify_inputs(run, workspace)
    assert not ok and "frontend" in reason
    assert git("diff", "--name-only", "--diff-filter=U", cwd=path).strip() == "src/thing.py"
    (path / "src/thing.py").write_text("VALUE = 4  # resolved contract\n")
    git("add", ".", cwd=path)
    git("commit", "-m", "Resolve combined API contract", cwd=path)
    assert await verify_inputs(run, workspace) == (True, "")


async def test_readonly_context_denies_governed_writes_even_with_empty_policy(store, tmp_path):
    from fleet.mcp_tools.context import ToolContext, ToolError

    run = await store.create_run("owner/repo", 1, "review")
    attempt = await store.create_attempt(run.id)
    called = []

    async def mutate(ctx, args):
        called.append(True)
        return {"ok": True}

    ctx = ToolContext(store=store, attempt_id=attempt.id, workdir=tmp_path,
                      readonly_workspace=True, handlers={"git.commit": mutate})
    with pytest.raises(ToolError, match="read-only"):
        await ctx.call("git.commit", {"message": "forbidden"})
    assert called == []
    events = await store.list_events(attempt.id, kind="tool.call")
    assert events[0].payload["ok"] is False


async def test_retry_preserves_operator_policy_and_declared_role_model(store, tmp_path):
    from fleet.crew import retry_crew_task
    from fleet.workflow import PodSpec

    crew, loop = await setup_crew(store, tmp_path)
    loop.workflows["bugfix"].stage("fix").pod = PodSpec(model="local-specialist", harness="dsh")
    await reconcile_crews(loop)
    row = next(row for row in await store.list_crew_tasks(crew) if row["task_id"] == "backend")
    child = await store.get_run(row["child_run_id"])
    assert child.overrides["model"] == "local-specialist"
    attempt = await store.latest_attempt(child.id)
    assert attempt.policy.enforce_usage is True
    policy = attempt.policy.model_copy(update={"paused": True, "egress": ["approved.example"],
                                              "tools": ["git.status"], "tokens": 31, "stall_s": 7})
    await store.set_policy(attempt.id, policy)
    await store.update_attempt_state(attempt.id, State.PARKED)
    await retry_crew_task(store, crew, "backend")
    assert await reconcile_crews(loop) == 1
    retried = await store.latest_attempt(child.id)
    assert retried.policy == policy
    assert (await store.get_run(child.id)).closed_at is None
    await store.kv_set(f"crew.control:{crew}", {"cancelled": True})
    with pytest.raises(CrewError, match="cancelled"):
        await retry_crew_task(store, crew, "backend")


async def test_live_crew_wall_budget_blocks_before_attempt_finishes(store, tmp_path):
    crew, loop = await setup_crew(store, tmp_path, graph(crew_budget={"wall_s": 5}))
    await reconcile_crews(loop)
    child = next(row["child_run_id"] for row in await store.list_crew_tasks(crew) if row["child_run_id"])
    attempt = await store.latest_attempt(child)
    await store.update_attempt_state(attempt.id, State.RUNNING)
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.attempts SET started_at=now()-interval '10 seconds' WHERE id=$1", attempt.id)
    assert (await store.get_attempt(attempt.id)).wall_s == 0
    assert (await store.crew_usage(crew))["wall_s"] >= 10
    assert await crew_blocker(store, await store.get_run(child)) == "shared crew budget exhausted"


async def test_workflow_removed_on_restart_blocks_only_crew_then_recovers(store, tmp_path):
    crew, loop = await setup_crew(store, tmp_path)
    saved = loop.workflows.pop("bugfix")
    assert await reconcile_crews(loop) == 0
    rows = await store.list_crew_tasks(crew)
    assert all("configuration changed" in row["reason"] for row in rows)
    assert (await store.get_run(crew)).state == State.NEEDS_ANSWER
    loop.workflows["bugfix"] = saved
    assert await reconcile_crews(loop) == 2


@pytest.mark.parametrize("control", ["cancelled", "task_paused"])
async def test_cancel_during_acceptance_does_not_publish_output(store, tmp_path, control):
    from unittest.mock import AsyncMock

    from fleet.crew import accept_task

    crew, loop = await setup_crew(store, tmp_path)
    await reconcile_crews(loop)
    row = next(row for row in await store.list_crew_tasks(crew) if row["task_id"] == "backend")
    child = await store.get_run(row["child_run_id"])
    attempt = await store.latest_attempt(child.id)
    await store.update_attempt_state(attempt.id, State.REVIEW)
    await store.add_event(attempt.id, "review.result", {"head_sha": "a" * 40, "verdict": "approved"})

    async def checks(*args):
        if control == "cancelled":
            await store.kv_set(f"crew.control:{crew}", {"cancelled": True})
        else:
            await store.set_policy(attempt.id, attempt.policy.model_copy(update={"paused": True}))
        return True, ""

    loop.merge_requirements = checks
    loop.gitea = SimpleNamespace(get_pr_for_branch=AsyncMock(return_value=SimpleNamespace(head_sha="a" * 40)))
    loop._park = AsyncMock()
    assert await accept_task(loop, child, attempt, None) is False
    rows = await store.list_crew_tasks(crew)
    assert all(row["accepted_sha"] is None for row in rows)
    assert not await store.list_events(attempt.id, kind="crew.accept")


async def test_external_integration_completion_preserves_failed_attempt_history(store, tmp_path):
    crew, loop = await setup_crew(store, tmp_path)
    await reconcile_crews(loop)
    for row in await store.list_crew_tasks(crew):
        if row["child_run_id"]:
            await store.update_crew_task(crew, row["task_id"], state="accepted", accepted_sha="a" * 40)
            attempt = await store.latest_attempt(row["child_run_id"])
            await store.update_attempt_state(attempt.id, State.DONE)
    await reconcile_crews(loop)
    row = next(row for row in await store.list_crew_tasks(crew) if row["task_id"] == "integrate")
    integration = await store.latest_attempt(row["child_run_id"])
    await store.update_attempt_state(integration.id, State.PARKED, reason="CI infrastructure failure")
    await store.add_event(integration.id, "external.merge", {"sha": "b" * 40})
    await store.set_run_state(row["child_run_id"], State.DONE)
    await reconcile_crews(loop)
    assert (await store.get_run(crew)).state == State.DONE
    assert (await store.get_attempt(integration.id)).state == State.PARKED
