"""`uitest.start` / `uitest.record` / `uitest.report` — durable progress for the
nightly UI suite (cornerstone/fleet#353).

These tools exist because a suite report that lives only in the model's
transcript dies with it: 7fe9.3 spent 2.4M tokens and never posted its table.
So the pod's verdicts are persisted **host-side, per scenario**, the moment
they are made — the model pays for one small tool result, and the table is
something fleet itself can publish when the pod stops.

What the tools own, and the prompt cannot:

* **The scenario clock.** `uitest.start` stamps the start; `uitest.record`
  refuses a `pass` for a scenario over its `timeout_s`. A login that cannot
  sign in in 180 s has failed, no matter how many Continue screens the model
  clicked — and the suite behind it records as `blocked`, not as fourteen
  fresh failures.
* **Dependency blocking.** A row that cannot run because its dependency did
  not pass is written `blocked` by the graph, not by the model's judgement.
* **The publish.** `uitest.report` posts the table from the persisted state,
  at most once per (run, attempt). The sentinel publishes the same function
  too: the moment the suite is terminal (every row a verdict the tools will
  not replace), on an explicit operator eject, and when the attempt ends
  without a table — but never on a daemon drain, which is resumable.
* **Secrets.** Detail text is masked on the way in; the report body is masked
  on the way out (see `uitest_report.render_report`).
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fleet.ci_runs import mask
from fleet.mcp_tools.context import ToolContext, ToolError
from fleet.uitest_report import (
    DEFAULT_TIMEOUT_S,
    DETAIL_CAP_CHARS,
    RECORDABLE,
    ensure_report,
    load_report,
    publish_report,
    report_path,
    save_report,
    scenario_spec,
    suite_from_body,
)

#: A `detail` is one line: what was seen, not what was thought.
_DETAIL_HINT = "one line, under 200 characters — what you saw, not what you think it means"


def _remaining(report, scenario: str) -> float:
    entry = report.results[scenario]
    if not entry.started_at:
        raise ToolError("call uitest.start before using the browser")
    started = datetime.fromisoformat(entry.started_at)
    if started.tzinfo is None:
        started = started.replace(tzinfo=UTC)
    limit = report.timeout_s.get(scenario) or DEFAULT_TIMEOUT_S
    return limit - (datetime.now(UTC) - started).total_seconds()


def _expire(ctx: ToolContext, report, scenario: str) -> str:
    limit = report.timeout_s.get(scenario) or DEFAULT_TIMEOUT_S
    message = (
        f"scenario {scenario} exceeded its {limit}s time limit; "
        "record any issue reference and start a pending scenario"
    )
    if report.results[scenario].status == "unexecuted":
        report.record(scenario, "fail", detail=f"Scenario time limit exceeded ({limit}s); browser operation stopped")
        report.block_dependents()
        save_report(report_path(ctx.workdir), report)
        ctx.note(scenario=scenario, status="fail", over_limit=True)
        if not report.pending():
            # The clock ended the last walkable scenario: there is nothing
            # left to start, and the table will not move from here.
            message += "; the suite is terminal — post the report with uitest.report"
    return message


async def run_browser_tool(ctx: ToolContext, tool: str, args, handler):
    """Enforce a UI scenario's clock around the actual browser operation.

    Non-suite callers keep the browser's existing behavior. A timed-out
    scenario is recorded by the host, even if its agent never calls record.
    One current-page screenshot may still document that failure; it cannot
    navigate or turn into another screenshot loop.
    """
    report = load_report(report_path(ctx.workdir))
    if report is None:
        return await handler(ctx, args)
    if report.attempt != ctx.attempt_id:
        raise ToolError("UI progress belongs to a different attempt")
    sid = report.active_scenario
    if sid not in report.results or not report.results[sid].started_at:
        raise ToolError("call uitest.start before using the browser")
    entry = report.results[sid]
    remaining = _remaining(report, sid)
    expired = entry.status == "unexecuted" and remaining <= 0
    if expired:
        _expire(ctx, report, sid)
    screenshot = tool == "browser.screenshot"
    if screenshot and entry.screenshot_attempted:
        raise ToolError(f"screenshot already attempted for {sid}; use the existing evidence")
    if entry.status != "unexecuted":
        if not screenshot or entry.status != "fail" or args.get("url"):
            if expired:
                raise ToolError(_expire(ctx, report, sid))
            if not report.pending():
                # No scenario is left to start: keep refusing the browser
                # work and say where the turn ends, instead of pointing at a
                # pending scenario that does not exist.
                raise ToolError(
                    f"scenario {sid} already recorded {entry.status}; the suite is terminal — "
                    "post the report with uitest.report"
                )
            raise ToolError(
                f"scenario {sid} already recorded {entry.status}; start a pending scenario or publish the report"
            )
        from fleet.mcp_tools.browser_ops import DEFAULT_EXPECT_TIMEOUT_S

        remaining = DEFAULT_EXPECT_TIMEOUT_S
    if screenshot:
        entry.screenshot_attempted = True
        save_report(report_path(ctx.workdir), report)
    try:
        async with asyncio.timeout(remaining):
            result = await handler(ctx, args)
    except TimeoutError:
        current = load_report(report_path(ctx.workdir))
        raise ToolError(_expire(ctx, current or report, sid)) from None
    if screenshot and result.get("path"):
        current = load_report(report_path(ctx.workdir)) or report
        current.results[sid].screenshot = _screenshot_path(ctx, str(result["path"]))
        save_report(report_path(ctx.workdir), current)
    return result


async def _suite_for(ctx: ToolContext) -> list[dict[str, Any]] | None:
    """The suite embedded in the run issue, when the issue is readable."""
    if ctx.gitea is None or not ctx.issue:
        return None
    try:
        issue = await ctx.gitea.get_issue(ctx.repo, ctx.issue)
    except Exception:  # noqa: BLE001 - an unreadable suite must not become a manual success
        raise ToolError("cannot read UI suite; retry when the issue tracker is available") from None
    return suite_from_body(getattr(issue, "body", "") or "", include_details=True)


async def _report(ctx: ToolContext):
    existing = load_report(report_path(ctx.workdir))
    if existing is not None and existing.run == ctx.run_id and existing.attempt == ctx.attempt_id:
        return existing
    return ensure_report(
        report_path(ctx.workdir),
        run_id=ctx.run_id,
        attempt_id=ctx.attempt_id,
        suite=await _suite_for(ctx),
    )


def _known_scenario(ctx: ToolContext, report, scenario: str) -> None:
    """Refuse an id the suite does not have — an invented row is an invented verdict.

    A run with no embedded suite (a manual exercise) has nothing to check
    against, and accepts whatever scenario the pod names.
    """
    if report.timeout_s and scenario not in report.order:
        raise ToolError(f"unknown scenario {scenario!r}; the suite has: {', '.join(report.order)}")


def _accept_manual(ctx: ToolContext, report, scenario: str) -> None:
    """A manual run grows its own suite as scenarios are recorded."""
    if not report.timeout_s and scenario not in report.order:
        report.order.append(scenario)


def _screenshot_path(ctx: ToolContext, raw: str) -> str | None:
    """The screenshot as a workspace-relative path, or a refusal to leave it."""
    if not raw:
        return None
    base = Path(ctx.workdir).resolve()
    candidate = Path(raw)
    resolved = (base / candidate).resolve() if not candidate.is_absolute() else candidate.resolve()
    if not resolved.is_relative_to(base):
        raise ToolError("screenshot must be a path inside the attempt's workspace")
    return resolved.relative_to(base).as_posix()


def _filed_issue(raw: Any) -> int | None:
    if raw in (None, ""):
        return None
    try:
        number = int(raw)
    except (TypeError, ValueError):
        raise ToolError(f"issue must be an issue number, got {raw!r}") from None
    if number <= 0:
        raise ToolError(f"issue must be a positive issue number, got {raw!r}")
    return number


async def uitest_start(ctx: ToolContext, args: dict[str, Any]) -> dict[str, Any]:
    scenario = str(args.get("scenario") or "").strip()
    if not scenario:
        raise ToolError("uitest.start needs a scenario id")
    report = await _report(ctx)
    _known_scenario(ctx, report, scenario)
    _accept_manual(ctx, report, scenario)
    active = report.active_scenario
    if active and active != scenario and report.results[active].status == "unexecuted":
        if _remaining(report, active) <= 0:
            _expire(ctx, report, active)
        else:
            raise ToolError(f"record {active} before starting another scenario")
    for dependency in report.depends_on.get(scenario, ()):
        entry = report.results.get(dependency)
        if entry is None or entry.status != "pass":
            raise ToolError(f"dependency {dependency} must pass before starting {scenario}")
    entry = report.results.get(scenario)
    if entry is not None and entry.status == "pass":
        raise ToolError(f"scenario {scenario} already passed; continue with the pending scenarios")
    if entry is not None and entry.status in ("fail", "skipped"):
        raise ToolError(f"scenario {scenario} already recorded {entry.status}; continue with the pending scenarios")
    if entry is not None and entry.status == "blocked":
        raise ToolError(f"scenario {scenario} is blocked: {entry.detail}")
    try:
        spec = scenario_spec(report_path(ctx.workdir), ctx.attempt_id, scenario)
    except (OSError, ValueError):
        raise ToolError("cannot read this attempt's UI suite snapshot; restore it before starting the case") from None
    report.start(scenario)
    save_report(report_path(ctx.workdir), report)
    timeout = int(report.timeout_s.get(scenario) or DEFAULT_TIMEOUT_S)
    ctx.note(scenario=scenario, timeout_s=timeout)
    return {"ok": True, "scenario": scenario, "timeout_s": timeout, **({"spec": spec} if spec is not None else {})}


async def uitest_record(ctx: ToolContext, args: dict[str, Any]) -> dict[str, Any]:
    scenario = str(args.get("scenario") or "").strip()
    status = str(args.get("status") or "").strip()
    if not scenario:
        raise ToolError("uitest.record needs a scenario id")
    if status not in RECORDABLE:
        raise ToolError(
            f"status must be one of: {', '.join(RECORDABLE)} — `unexecuted` is what a row starts as, not a verdict"
        )
    detail = str(args.get("detail") or "").strip()[:DETAIL_CAP_CHARS]
    screenshot = _screenshot_path(ctx, str(args.get("screenshot") or ""))
    filed = _filed_issue(args.get("issue"))

    report = await _report(ctx)
    _known_scenario(ctx, report, scenario)
    _accept_manual(ctx, report, scenario)

    # The per-scenario clock: `uitest.start` stamped it, and an overrun cannot
    # be a pass. This is what bounds the login continuation path no matter how
    # the model walks it (cornerstone/fleet#353).
    over_limit = False
    entry = report.results.get(scenario)
    recorded = entry is not None and entry.ended_at is not None
    if recorded and status != entry.status:
        raise ToolError(f"scenario {scenario} already recorded {entry.status}; its verdict cannot be replaced")
    limit = int(report.timeout_s.get(scenario) or 0)
    started = None
    if entry is not None and entry.started_at:
        try:
            started = datetime.fromisoformat(entry.started_at)
        except ValueError:
            started = None
    if started is None and limit:
        # A suite scenario with a clock cannot be recorded without one: a
        # record-without-start would be a verdict the clock never saw. Manual
        # runs have no clock (`timeout_s` is only set from an embedded suite)
        # and keep recording whatever the pod names.
        raise ToolError(f"no start stamped for {scenario!r}: call uitest.start to start its {limit}s clock first")
    if started is not None and limit and not recorded:
        elapsed = (datetime.now(UTC) - started).total_seconds()
        if elapsed > limit:
            over_limit = True
            if status == "pass":
                status = "fail"
                detail = f"{detail} — " if detail else ""
                detail += f"over limit: {elapsed:.0f}s > {limit}s"

    # Masked on the way in: a detail is pod prose headed for a public issue.
    if recorded:
        # An issue reference may arrive after the host records a timeout. It
        # annotates the verdict without restarting its clock or erasing proof.
        if detail and detail not in entry.detail:
            entry.detail = mask(f"{entry.detail}; {detail}".strip("; "))[:DETAIL_CAP_CHARS]
        if screenshot:
            entry.screenshot = screenshot
        if filed is not None:
            entry.filed = filed
    else:
        report.record(scenario, status, detail=mask(detail), screenshot=screenshot, filed=filed)
    if status in ("fail", "blocked", "skipped"):
        # A scenario that did not pass cannot provide what depends on it.
        report.block_dependents()
    else:
        # It passed: whatever it blocked by failing before is walkable again.
        report.unblock_dependents()
    save_report(report_path(ctx.workdir), report)
    ctx.note(scenario=scenario, status=status, over_limit=over_limit, complete=report.is_complete())
    return {
        "ok": True,
        "scenario": scenario,
        "status": status,
        "over_limit": over_limit,
        "detail_hint": _DETAIL_HINT if not detail else None,
        "counts": report.counts(),
        "pending": report.pending(),
        "complete": report.is_complete(),
    }


async def uitest_report(ctx: ToolContext, args: dict[str, Any]) -> dict[str, Any]:
    summary = str(args.get("summary") or "").strip()[:DETAIL_CAP_CHARS]
    report = await _report(ctx)
    report.finished = True
    report.finish_reason = summary
    save_report(report_path(ctx.workdir), report)
    client = ctx.require_gitea()
    if not ctx.issue:
        raise ToolError("unavailable: no issue in scope (set FLEET_ISSUE)")
    outcome = await publish_report(
        client,
        repo=ctx.repo,
        issue=ctx.issue,
        report=report,
        run_id=ctx.run_id,
        attempt_id=ctx.attempt_id,
        reason=summary,
    )
    ctx.note(kind=outcome.get("kind"), existed=outcome.get("existed"), complete=outcome.get("complete"))
    return {"ok": True, **outcome, "counts": report.counts()}


HANDLERS = {
    "uitest.start": uitest_start,
    "uitest.record": uitest_record,
    "uitest.report": uitest_report,
}

__all__ = ["HANDLERS", "uitest_record", "uitest_report", "uitest_start"]
