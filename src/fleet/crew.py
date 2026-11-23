"""Durable crews: fanout, accepted-output joins and isolated integration.

Scheduling produces ordinary runs/attempts; the existing admission, lease,
review and CI engines remain the sole authority for executing them.
"""
from __future__ import annotations

import re
from typing import Any

from fleet.model import TERMINAL_STATES, Outcome, Policy, Route, State
from fleet.workflow import Stage, WorkflowSpec


class CrewError(ValueError):
    pass


def validate_crew(spec: WorkflowSpec, workflows: dict[str, WorkflowSpec]) -> None:
    """Resolve workflow references and reject incomplete safety gates before queueing."""
    if spec.executor != "crew":
        raise CrewError("expected a crew workflow")
    for task in spec.tasks:
        workflow = workflows.get(task.workflow)
        if workflow is None or workflow.executor != "code":
            raise CrewError(f"task {task.id}: unknown code workflow {task.workflow}")
        required = {"fix", "verify", "push", "ci", "review", "merge"}
        if not required.issubset(workflow.stage_ids()):
            raise CrewError(f"task {task.id}: workflow must include {', '.join(sorted(required))}")
        ordered = ["fix", "verify", "push", "ci", "review", "merge"]
        indices = [workflow.stage_ids().index(stage_id) for stage_id in ordered]
        if indices != sorted(indices):
            raise CrewError(f"task {task.id}: verification, CI and review must precede acceptance/merge")
        reviewer = workflow.stage("review")
        if not reviewer.pod or not reviewer.pod.read_only or reviewer.independent_of != "fix":
            raise CrewError(f"task {task.id}: an independent read-only reviewer is required")
        merge = workflow.stage("merge")
        gates = set(merge.requires) if merge.requires else {"approved", "ci_green", "evidence_complete", "no_overlap"}
        if not {"approved", "ci_green", "evidence_complete", "no_overlap"}.issubset(gates):
            raise CrewError(f"task {task.id}: acceptance must retain review, CI, evidence and ownership gates")
        if task.role == "integration" and "close" not in workflow.stage_ids():
            raise CrewError("integration workflow must close the objective after merge")


def task_workflow(spec: WorkflowSpec, run: Any) -> WorkflowSpec:
    """Child writers must be reviewed but never land their individual PRs."""
    if not run.parent_run_id or not run.overrides.get("crew_spec"):
        return spec
    task = run.overrides["crew_spec"]
    stages = [stage.model_copy(deep=True) for stage in spec.stages]
    for stage in stages:
        if stage.id == "fix":
            stage.attempts = task["attempts"]
    if task["role"] != "integration":
        merge = spec.stage("merge")
        requirements = list(merge.requires) if merge and merge.requires else [
            "approved", "ci_green", "no_overlap", "evidence_complete"
        ]
        for stage in stages:
            if stage.id == "review":
                # Approval accepts a child artifact; supervised integration still
                # retains its original human landing policy.
                stage.verdicts["approved"] = "merge"
        stages = [stage for stage in stages if stage.id not in {"merge", "smoke", "close"}]
        stages.append(Stage(id="accept", requires=requirements))
    return spec.model_copy(update={"stages": stages})


async def accept_task(loop: Any, run: Any, attempt: Any, stage: Any) -> bool:
    handoffs = await loop.store.pending_input_handoffs(run.id)
    if handoffs:
        await loop._park(run, attempt, f"task input handoff not accepted: {handoffs[0]['reason']}", None)
        return False
    ok, why = await loop.merge_requirements(run, attempt, stage)
    if not ok:
        await loop._park(run, attempt, f"task output withheld: {why}", None)
        return False
    pr = await loop.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
    if pr is None or not re.fullmatch(r"[0-9a-f]{40,64}", pr.head_sha):
        await loop._park(run, attempt, "task output has no immutable head SHA", None)
        return False
    reviews = await loop.store.list_events(attempt.id, kind="review.result", limit=10)
    if not any(event.payload.get("head_sha") == pr.head_sha and event.payload.get("verdict") == "approved"
               for event in reviews):
        await loop._park(run, attempt, "task output has no approved review on its current SHA", None)
        return False
    async with loop.store.crew_lock(run.parent_run_id):
        # Operator controls use this same lock. Do not accept a result whose
        # parent was paused/cancelled while the external CI/review reads ran.
        blocker = await crew_blocker(loop.store, run)
        latest = await loop.store.latest_attempt(run.id)
        if latest is not None and latest.policy.paused:
            blocker = "task paused"
        if blocker or latest is None or latest.id != attempt.id or latest.state in TERMINAL_STATES:
            await loop.store.add_event(attempt.id, "crew.accept.blocked", {
                "reason": blocker or "task attempt was superseded or finished", "sha": pr.head_sha})
            return False
        await loop.store.update_crew_task(run.parent_run_id, run.task_id, state="accepted", accepted_sha=pr.head_sha)
        await loop.store.add_event(attempt.id, "crew.accept", {"run": run.id, "sha": pr.head_sha,
                                                                "branch": attempt.branch, "pr": pr.number})
        for downstream in await loop.store.list_crew_tasks(run.parent_run_id):
            if run.task_id not in downstream["spec"]["depends_on"]:
                continue
            evidence = await loop.store.list_events(attempt.id, kind="evidence", limit=100)
            await loop.store.send_crew_message(
                attempt.id, f"Accepted output {run.task_id}@{pr.head_sha} is ready for integration.",
                recipient=downstream["task_id"], kind="handoff",
                payload={"sha": pr.head_sha, "revision": pr.head_sha,
                         "artifacts": [pr.html_url], "evidence": [event.payload for event in evidence],
                         "unresolved_questions": [], "acceptance_conditions": downstream["spec"]["acceptance"]},
                client_key=f"output:{pr.head_sha}:{downstream['task_id']}",
            )
        await loop.store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE,
                                              reason="reviewed task output accepted for integration")
    return False


async def queue_crew(store: Any, *, repo: str, issue: int, spec: WorkflowSpec,
                     workflows: dict[str, WorkflowSpec], by: str = "human", title: str = "") -> dict:
    validate_crew(spec, workflows)
    async with store.transaction():
        route = await store.get_route(repo, issue)
        if route is None:
            route = await store.upsert_route(Route(repo=repo, issue=issue, workflow=spec.name,
                change_class="code-shaped", owner="agent", required_evidence=["tests-red-green"],
                decided_by=f"human:{by}"))
        elif route.owner != "agent":
            route = await store.upsert_route(route.model_copy(update={"owner": "agent", "decided_by": f"human:{by}"}))
        run = await store.create_run(repo, issue, spec.name, title=title, route_id=route.id,
                                     overrides={"by": by, "crew_graph": spec.model_dump(mode="json")})
        await store.initialize_crew(run.id, [task.model_dump(mode="json") for task in spec.tasks])
    return {"run": run.id, "crew": run.id, "repo": repo, "issue": issue, "queued": True}


async def crew_blocker(store: Any, run: Any) -> str | None:
    """Admission guard, also usable at worker tool/watchdog boundaries."""
    if not run.parent_run_id and not run.overrides.get("crew_graph"):
        return None
    ancestor_id = run.parent_run_id
    while ancestor_id:
        ancestor = await store.get_run(ancestor_id)
        if ancestor is None or ancestor.state in TERMINAL_STATES:
            return "crew cancelled or finished"
        latest = await store.latest_attempt(ancestor_id)
        if latest and latest.policy.paused:
            return f"parent task {ancestor_id} paused"
        ancestor_id = ancestor.parent_run_id
    root = await store.crew_root(run.id)
    parent = await store.get_run(root)
    control = await store.kv_get(f"crew.control:{root}", {})
    if parent.state in TERMINAL_STATES or control.get("cancelled"):
        return "crew cancelled or finished"
    if control.get("paused"):
        return "crew paused"
    spec = WorkflowSpec.model_validate(parent.overrides["crew_graph"]) if parent.overrides.get("crew_graph") else None
    if spec:
        usage = await store.crew_usage(root)
        if usage["tokens"] >= spec.crew_budget.tokens or usage["wall_s"] >= spec.crew_budget.wall_s:
            return "shared crew budget exhausted"
    return None


async def reconcile_crews(loop: Any) -> int:
    """Idempotently dispatch ready children and complete only accepted joins."""
    count = 0
    for parent in await loop.store.list_runs():
        graph = parent.overrides.get("crew_graph")
        spec = WorkflowSpec.model_validate(graph) if graph else loop.workflows.get(parent.workflow)
        if spec is None or spec.executor != "crew":
            continue
        async with loop.store.crew_lock(parent.id):
            await loop.store.initialize_crew(parent.id, [task.model_dump(mode="json") for task in spec.tasks])
            rows = {row["task_id"]: row for row in await loop.store.list_crew_tasks(parent.id)}
            try:
                validate_crew(spec, loop.workflows)
            except CrewError as exc:
                reason = f"workflow configuration changed: {exc}"
                for row in rows.values():
                    if row["state"] not in {"accepted", "done", "skipped"} and row["reason"] != reason:
                        await loop.store.update_crew_task(
                            parent.id, row["task_id"],
                            state="invalidated" if row["state"] == "invalidated" else "blocked", reason=reason)
                await loop.store.set_run_state(parent.id, State.NEEDS_ANSWER, close=False)
                continue
            control = await loop.store.kv_get(f"crew.control:{parent.id}", {})
            usage = await loop.store.crew_usage(parent.id)
            exhausted = usage["tokens"] >= spec.crew_budget.tokens or usage["wall_s"] >= spec.crew_budget.wall_s
            if control.get("paused") or control.get("cancelled") or exhausted:
                reason = "crew cancelled" if control.get("cancelled") else (
                    "shared crew budget exhausted" if exhausted else "crew paused")
                await loop.store.set_run_state(
                    parent.id, State.DECLINED if control.get("cancelled") else State.NEEDS_ANSWER,
                    close=True if control.get("cancelled") else False)
                for row in rows.values():
                    if row["state"] not in {"accepted", "done", "skipped"}:
                        await loop.store.update_crew_task(
                            parent.id, row["task_id"],
                            state="invalidated" if row["state"] == "invalidated" else "blocked", reason=reason)
                continue
            live = 0
            for row in rows.values():
                if not row["child_run_id"] or row["state"] in {"accepted", "invalidated"}:
                    continue
                child_run = await loop.store.get_run(row["child_run_id"])
                if child_run is not None and child_run.state == State.DONE and row["spec"]["role"] == "integration":
                    # CI reconciliation may mark a child run complete after an
                    # external merge while preserving its failed attempt history.
                    row["state"] = "done"
                    await loop.store.update_crew_task(parent.id, row["task_id"], state="done")
                    continue
                attempt = await loop.store.latest_attempt(row["child_run_id"])
                if attempt is None:
                    continue
                if attempt.state == State.DONE:
                    # Only the integration stage is allowed to finish without an accepted output.
                    if row["spec"]["role"] == "integration":
                        row["state"] = "done"
                        await loop.store.update_crew_task(parent.id, row["task_id"], state="done")
                elif attempt.state in TERMINAL_STATES:
                    state = "skipped" if row["spec"]["optional"] else "blocked"
                    reason = attempt.reason or str(attempt.state)
                    if row["state"] != state or row["reason"] != reason:
                        await loop.store.update_crew_task(parent.id, row["task_id"], state=state, reason=reason)
                    row["state"] = state
                else:
                    live += 1
                    if row["state"] != "running" or row["reason"] is not None:
                        await loop.store.update_crew_task(parent.id, row["task_id"], state="running")
                    row["state"] = "running"
            integration = next(task for task in spec.tasks if task.role == "integration")
            if rows[integration.id]["state"] == "done":
                await loop.store.set_run_state(parent.id, State.DONE)
                continue
            for task in spec.tasks:
                row = rows[task.id]
                if row["child_run_id"] and row["state"] != "invalidated":
                    continue
                deps = [rows[dependency] for dependency in task.depends_on]
                blocked = [dep["task_id"] for dep in deps if dep["state"] not in {"accepted", "skipped"}]
                if blocked:
                    reason = f"waiting for accepted outputs: {', '.join(blocked)}"
                    if row["reason"] != reason:
                        state = "invalidated" if row["state"] == "invalidated" else "waiting"
                        await loop.store.update_crew_task(parent.id, task.id, state=state, reason=reason)
                    continue
                if live >= spec.crew_budget.max_parallel or await loop.store.kv_get("paused", False):
                    continue
                workflow = loop.workflows[task.workflow]
                fix = workflow.stage("fix")
                inputs = {dep["task_id"]: dep["accepted_sha"] for dep in deps if dep["state"] == "accepted"}
                overrides = {key: value for key, value in parent.overrides.items() if key != "crew_graph"}
                overrides.update(crew_spec=task.model_dump(mode="json"), crew_inputs=inputs)
                if fix and fix.pod and fix.pod.model:
                    overrides.setdefault("model", fix.pod.model)
                if row["child_run_id"]:
                    child = await loop.store.get_run(row["child_run_id"])
                    await loop.store.set_run_overrides(child.id, overrides)
                else:
                    child = await loop.store.create_run(parent.repo, parent.issue, task.workflow,
                        parent_run_id=parent.id, task_id=task.id, name=f"{parent.name}-{task.id}"[:80],
                        route_id=parent.route_id, overrides=overrides)
                previous = await loop.store.latest_attempt(child.id)
                policy = previous.policy if previous else Policy(
                    tools=fix.pod.tools if fix and fix.pod else [], enforce_usage=True)
                policy = policy.model_copy(update={
                    "tokens": min(policy.tokens or loop.cfg.budgets.per_run.tokens, spec.crew_budget.tokens),
                    "wall_s": min(policy.wall_s or loop.cfg.budgets.per_run.wall_s, spec.crew_budget.wall_s),
                })
                number = await loop.store.next_attempt_n(child.id)
                branch = f"crew/{parent.id}/{task.id}" + (f"-r{number}" if number > 1 else "")
                harness = overrides.get("harness") or (
                    fix.pod.harness if fix and fix.pod and fix.pod.harness else loop.cfg.harness.ic)
                await loop.store.create_attempt(child.id, branch=branch, harness=harness, policy=policy)
                await loop.store.set_run_state(child.id, State.QUEUED, close=False)
                await loop.store.update_crew_task(
                    parent.id, task.id, state="running", child_run_id=child.id, inputs=inputs)
                live += 1
                count += 1
            blocked = any(row["state"] == "blocked" and not row["spec"]["optional"] for row in rows.values())
            await loop.store.set_run_state(parent.id, State.NEEDS_ANSWER if blocked else State.RUNNING, close=False)
    return count


async def retry_crew_task(store: Any, parent_run_id: str, task_id: str, *, by: str = "human") -> list[str]:
    """Invalidate only changed work and descendants; successful siblings are retained.

    Never interrupt running pods, exceed declared attempt limits, or reopen an
    objective which already landed. Subsequent dispatch pins fresh input SHAs.
    """
    async with store.crew_lock(parent_run_id):
        parent = await store.get_run(parent_run_id)
        if parent is None or parent.state in TERMINAL_STATES:
            raise CrewError("cannot retry a missing, completed or cancelled crew")
        control = await store.kv_get(f"crew.control:{parent_run_id}", {})
        if control.get("cancelled"):
            raise CrewError("cannot retry a cancelled crew")
        rows = {row["task_id"]: row for row in await store.list_crew_tasks(parent_run_id)}
        if task_id not in rows:
            raise CrewError(f"unknown crew task {task_id}")
        affected = {task_id}
        while True:
            expanded = affected | {key for key, row in rows.items() if affected.intersection(row["spec"]["depends_on"])}
            if expanded == affected:
                break
            affected = expanded
        for key in affected:
            row = rows[key]
            if row["child_run_id"]:
                attempt = await store.latest_attempt(row["child_run_id"])
                if attempt and attempt.state not in TERMINAL_STATES:
                    raise CrewError(f"task {key} is active; pause or finish it before invalidation")
                if attempt and attempt.n >= row["spec"]["attempts"]:
                    raise CrewError(f"task {key} exhausted its declared attempt limit")
        for key in affected:
            await store.invalidate_crew_task(parent_run_id, key, f"{by}: retry {task_id}; dependent output invalidated")
        return sorted(affected)


def task_context(run: Any) -> str:
    task = run.overrides.get("crew_spec")
    if not task:
        return ""
    return (f"\n## Crew task {run.task_id}\nCrew: {run.parent_run_id}; role: {task['role']}\n"
            f"Your bounded task: {task['instructions']}\nAcceptance: {task['acceptance']}\n"
            f"Pinned accepted dependencies: {run.overrides.get('crew_inputs', {})}\n"
            "Coordinate through crew messages. Preserve the test bar. Resolve integration conflicts before testing.\n")


async def prepare_inputs(run: Any, workspace: Any, *, token: str | None = None) -> None:
    """Merge exact accepted commits, never a dependency's movable branch name."""
    from fleet.sentinel import SentinelError, git  # noqa: PLC0415

    inputs = run.overrides.get("crew_inputs", {})
    for task_id, sha in inputs.items():
        if not re.fullmatch(r"[0-9a-f]{40,64}", sha or ""):
            raise CrewError(f"dependency {task_id} has no immutable accepted SHA")
        await git("fetch", "origin", sha, cwd=workspace.path, token=token)
        try:
            await git("merge", "--no-edit", "--no-ff", sha, cwd=workspace.path)
        except SentinelError:
            # Keep conflict markers and MERGE_HEAD for the task owner; no silent
            # skipping/cherry-picking or unverified combined output is accepted.
            unmerged = await git("diff", "--name-only", "--diff-filter=U", cwd=workspace.path)
            if not unmerged.strip():
                raise
            break


async def verify_inputs(run: Any, workspace: Any) -> tuple[bool, str]:
    """Prove all pinned accepted inputs survived integration before any gates pass."""
    from fleet.sentinel import SentinelError, git  # noqa: PLC0415

    for task_id, sha in run.overrides.get("crew_inputs", {}).items():
        try:
            await git("merge-base", "--is-ancestor", sha, "HEAD", cwd=workspace.path)
        except SentinelError:
            return False, f"accepted input {task_id}@{sha} is missing from the integrated head"
    return True, ""
