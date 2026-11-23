"""A critic records its verdict against the revision it actually examined."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from fleet.mcp_tools.context import ToolContext, ToolError
from fleet.model import Verdict


async def review_verdict(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    try:
        verdict = Verdict(str(args.get("verdict") or ""))
    except ValueError as exc:
        raise ToolError("verdict must be approved, held, or advisory") from exc
    reason = str(args.get("reason") or "").strip()
    if not reason or len(reason) > 8000:
        raise ToolError("a verdict needs 1–8000 characters of supporting evidence")
    policy = await ctx.store.get_policy(ctx.attempt_id)
    if not policy.review_session:
        raise ToolError("no active reviewer session")
    sha = await ctx.git_ok("rev-parse", "HEAD")
    await ctx.store.add_event(
        ctx.attempt_id,
        "review.result",
        {
            "verdict": str(verdict),
            "reason": reason,
            "head_sha": sha,
            "session": policy.review_session,
        },
    )
    return {"ok": True, "verdict": str(verdict), "head_sha": sha}


HANDLERS = {"review.verdict": review_verdict}
