"""Record the intended behavior and checks before committing a change."""

from collections.abc import Mapping
from typing import Any

from pydantic import ValidationError

from fleet.acceptance import PLAN_EVIDENCE, PLAN_TOOL, AcceptancePlan
from fleet.mcp_tools.context import ToolContext, ToolError


async def task_plan(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    try:
        plan = AcceptancePlan.model_validate(dict(args)).model_dump()
    except ValidationError as exc:
        raise ToolError(f"task.plan: {exc}") from exc
    await ctx.record_evidence(PLAN_EVIDENCE, True, plan=plan)
    return {"ok": True, "plan": plan, "note": "Plan saved; test and UI evidence are still required."}


HANDLERS = {PLAN_TOOL: task_plan}
