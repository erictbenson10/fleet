"""`ask`, `request_approval`, `eject`, `partial` — the tools that end or suspend
an attempt (spec §6).

These are the only tools that move the attempt's state, and they do it through
`Store.update_attempt_state`, so the transition and its event are one
transaction. `ask` blocks the *tool*, not the server: the harness sits in a
`tools/call` while the attempt shows `needs_answer` in `fleet watch`, and a
`fleet answer` (or the API) releases it.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from fleet.config import resolve_question_ttl
from fleet.mcp_tools.context import ToolContext, ToolError
from fleet.mcp_tools.gitea_ops import create_child_issue
from fleet.model import Outcome, State
from fleet.questions import QuestionCategory, question_metadata

#: Question classes `ask` understands; anything else is passed through as-is.
DEFAULT_QUESTION_CLASS = "clarify"
#: `request_approval` questions always carry this class, so the panel can group them.
APPROVAL_CLASS = "permission"
#: Longest child-issue title `partial` will produce.
CHILD_TITLE_CHARS = 120


async def _block_on_question(ctx: ToolContext, payload: dict[str, Any]) -> dict[str, Any]:
    """Open a question, park the attempt in `needs_answer`, and wait it out.

    The TTL a pod asks for is resolved *here*, through the same function the
    sentinel's hook path uses, so there is exactly one rule about how short a
    question is allowed to be (cornerstone/fleet#75). Both numbers go into the
    event: `ttl_effective` is what the deadline honours, `ttl_requested` is what
    the pod wanted, which is the only way to see a clamp after the fact.
    """
    ttl_requested, ttl_s = resolve_question_ttl(
        payload.get("ttl_s"), default_s=ctx.question_ttl_s, min_s=ctx.question_min_ttl_s
    )
    payload.update(question_metadata(payload))
    payload.update({"ttl_s": ttl_s, "ttl_requested": ttl_requested, "ttl_effective": ttl_s})
    qid = await ctx.store.open_question(ctx.attempt_id, payload)
    ctx.note(qid=qid, q_class=payload.get("class"), **question_metadata(payload))
    result = await ctx.await_answer(qid, ttl_s)
    ctx.note(answered=result.get("answered"))
    return result


async def ask(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    summary = str(args.get("summary") or "").strip()
    if not summary:
        raise ToolError("ask needs a summary")
    try:
        category = QuestionCategory(args.get("category", "other"))
    except (ValueError, TypeError) as exc:
        raise ToolError("ask category must be one of: " + ", ".join(QuestionCategory)) from exc
    options = [str(o) for o in (args.get("options") or [])]
    q_class = str(args.get("class") or args.get("q_class") or DEFAULT_QUESTION_CLASS)
    # A pod-supplied `ttl_s` is carried through rather than dropped — it is
    # clamped, not obeyed, and a dropped value would leave the clamp untested.
    return await _block_on_question(
        ctx,
        {
            "class": q_class,
            "category": category.value,
            "summary": summary,
            "options": options,
            "attempt": ctx.attempt_id,
            "ttl_s": args.get("ttl_s"),
        },
    )


async def request_approval(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    draft = str(args.get("draft") or "").strip()
    if not draft:
        raise ToolError("request_approval needs a draft")
    return await _block_on_question(
        ctx,
        {
            "class": APPROVAL_CLASS,
            "kind": APPROVAL_CLASS,
            "risk_class": str(args.get("class") or ""),
            "summary": draft,
            "options": ["approve", "deny"],
            "attempt": ctx.attempt_id,
            "ttl_s": args.get("ttl_s"),
        },
    )


async def eject(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    reason = str(args.get("reason") or "").strip()
    if not reason:
        raise ToolError("eject needs a reason")
    await ctx.store.update_attempt_state(
        ctx.attempt_id, State.DECLINED, outcome=Outcome.DECLINED, reason=reason
    )
    await ctx.store.release_claims(ctx.attempt_id)
    ctx.note(outcome=str(Outcome.DECLINED), reason=reason[:200])
    return {"ok": True}


async def partial(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    done = str(args.get("done") or "").strip()
    remaining = [str(r).strip() for r in (args.get("remaining") or []) if str(r).strip()]
    if not done:
        raise ToolError("partial needs a `done` summary")

    # File the children *first*, then move the attempt. The other order marks an
    # attempt `partial` on the strength of follow-ups that may not exist: the
    # remaining work then lives only in a `reason` string nobody triages.
    children: list[dict[str, Any]] = []
    errors: list[str] = []
    for item in remaining[: ctx.max_child_issues]:
        body = (
            f"Split out of {ctx.repo}#{ctx.issue} by fleet attempt `{ctx.attempt_id}`, "
            f"which finished the rest (refs #{ctx.issue}).\n\n{item}\n"
        )
        try:
            issue = await create_child_issue(ctx, item[:CHILD_TITLE_CHARS], body)
        except Exception as exc:
            # `create_child_issue` raises `ToolError` with no client wired, but a
            # real client raises httpx/Gitea errors — which used to escape the
            # loop entirely — and one failure must not swallow the items after it.
            errors.append(f"{type(exc).__name__}: {exc}")
            continue
        children.append({"number": getattr(issue, "number", None), "title": item[:CHILD_TITLE_CHARS]})

    await ctx.store.update_attempt_state(ctx.attempt_id, State.VERIFYING, outcome=Outcome.PARTIAL, reason=done)

    # `dropped` counts what is genuinely unfiled — over the per-attempt cap *and*
    # failed on the way — so a total failure can never read as a clean split.
    dropped = len(remaining) - len(children)
    filed_all = len(children) == len(remaining)
    ctx.note(outcome=str(Outcome.PARTIAL), children=len(children), dropped=dropped, filed_all=filed_all)
    return {
        "ok": True,
        "outcome": str(Outcome.PARTIAL),
        "children": children,
        "dropped": dropped,
        "filed_all": filed_all,
        "errors": errors,
    }


HANDLERS = {
    "ask": ask,
    "request_approval": request_approval,
    "eject": eject,
    "partial": partial,
}

__all__ = ["APPROVAL_CLASS", "CHILD_TITLE_CHARS", "DEFAULT_QUESTION_CLASS", "HANDLERS"]
