"""Bounded local advice. Requests survive worker retries; advice is not approval."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from typing import Any

from fleet.mcp_tools.context import ToolContext, ToolError
from fleet.model import Policy, State

ADVISOR_WORKFLOW = "__advisor__"
ADVISOR_TOOLS = ["git.status", "git.diff", "ci.status", "ci.logs", "crew.inbox", "crew.send", "crew.ack"]


async def advice_request(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    if not ctx.advice_enabled:
        raise ToolError("advice is disabled by the operator")
    question = str(args.get("question") or "").strip()
    context = str(args.get("context") or "").strip()
    if not question or len(question) > 4000 or len(context) > 12000:
        raise ToolError("advice needs a question (1–4000 characters), with at most 12000 characters of context")
    run = await ctx.store.get_run(ctx.run_id)
    if run is None or run.workflow == ADVISOR_WORKFLOW:
        raise ToolError("an advisor cannot recursively summon advisors")
    sha = await ctx.git_ok("rev-parse", "HEAD")
    requested = str(args.get("scope_sha") or sha)
    if not re.fullmatch(r"[0-9a-f]{40,64}", sha) or requested != sha:
        raise ToolError("scope_sha must be the current workspace HEAD")
    status = await ctx.git_ok("status", "--porcelain", "--untracked-files=normal")
    if status:
        raise ToolError("commit the work to be examined before requesting revision-bound advice")
    digest = hashlib.sha256(f"{sha}\n{question}\n{context}".encode()).hexdigest()[:24]
    task_id = f"advisor-{digest}"
    async with ctx.store.crew_lock(await ctx.store.crew_root(run.id)):
        # Same run + task identity is unique in the DB. A duplicated request
        # sees the previously reserved job instead of spending again.
        children = [r for r in await ctx.store.list_runs(open_only=False) if r.parent_run_id == run.id]
        for child in children:
            if child.task_id == task_id:
                return {"ok": True, "request_id": child.id, "cached": True, "state": str(child.state)}
        if sum(r.workflow == ADVISOR_WORKFLOW for r in children) >= ctx.advice_max_requests:
            raise ToolError("advice request limit reached; summarize the blocker instead of spawning more advisors")
        child = await ctx.store.create_run(
            run.repo,
            run.issue,
            ADVISOR_WORKFLOW,
            parent_run_id=run.id,
            task_id=task_id,
            name=f"advice-{run.name}"[:40],
            route_id=run.route_id,
            overrides={
                "question": question,
                "context": context,
                "scope_sha": sha,
                "source_branch": ctx.branch,
                "source_attempt": ctx.attempt_id,
                "requester_run": run.id,
                "queue_timeout_s": ctx.advice_queue_timeout_s,
                "advice_tokens": ctx.advice_tokens,
                "advice_wall_s": ctx.advice_wall_s,
            },
        )
        await ctx.store.create_attempt(
            child.id,
            1,
            branch=f"advice/{child.id}",
            policy=Policy(
                tools=ADVISOR_TOOLS,
                enforce_usage=True,
                tokens=ctx.advice_tokens,
                wall_s=ctx.advice_wall_s,
                stall_s=min(60, ctx.advice_wall_s),
            ),
        )
        await ctx.store.add_event(
            ctx.attempt_id,
            "advice.request",
            {
                "request_id": child.id,
                "scope_sha": sha,
                "question": question,
                "provider": "local",
            },
        )
    return {"ok": True, "request_id": child.id, "cached": False, "state": "queued"}


async def advice_get(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    child = await ctx.store.get_run(str(args.get("request_id") or ""))
    if child is None or child.workflow != ADVISOR_WORKFLOW or child.parent_run_id != ctx.run_id:
        raise ToolError("no advice request in this task's scope")
    events = await ctx.store.list_run_events(child.id, kind="advice.result", limit=1)
    result = events[0].payload if events else None
    head = await ctx.git_ok("rev-parse", "HEAD")
    return {
        "ok": True,
        "request_id": child.id,
        "state": str(child.state),
        "result": result,
        "scope_sha": child.overrides.get("scope_sha"),
        "stale": head != child.overrides.get("scope_sha"),
        "complete": child.state is State.DONE,
    }


HANDLERS = {"advice.request": advice_request, "advice.get": advice_get}
