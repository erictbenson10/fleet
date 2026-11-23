"""`fleet-mcp` — the tool surface a pod is allowed to reach (spec §6).

One stdio MCP server per attempt, started with `FLEET_ATTEMPT_ID`,
`FLEET_WORKDIR` and `FLEET_PG_URL` in its environment. This module is only the
*surface*: every tool body is a one-liner delegating to `ToolContext.call`,
which is where the sentinel's boundary duties live (policy re-read, allowlist,
pause, fence, the `tool.call` event). Keeping the two apart means the schemas
below stay readable as a contract, and the enforcement is tested once rather
than twenty-one times.

Argument names match the §6 table exactly, `class` included: it is a Python
keyword, so those parameters are declared as `q_class` with a pydantic
`validation_alias`, which publishes `class` on the wire.

`tools/list` advertises stable underscore names so model clients do not need
to sanitize them and append opaque hashes. `tools/call` accepts both these
names and the original dotted names. Policy, handlers and audit records keep
the canonical dotted spelling (`git_status` → `git.status`).

    fleet-mcp                       # serve on stdio (in-pod, pre-#51)
    fleet-mcp --http 172.31.240.1:8401   # serve on the host for a sandboxed pod
    fleet-mcp --selftest            # connect to FLEET_PG_URL, list tools, exit 0

**Why there are two transports.** stdio makes the server a *child of the pod*,
which means the pod's process tree holds `FLEET_PG_URL` and the Gitea token, and
means the server cannot exist at all inside a sandbox — the pod image carries no
fleet source (#51). Over `--http` the server runs on the host, keeps every
credential there, and the pod is handed a URL and a bearer token that is good
for exactly one attempt.
"""

from __future__ import annotations

import argparse
import asyncio
import hmac
import json
import os
import re
import secrets
import socket
import sys
from collections.abc import Sequence
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit, urlunsplit

from mcp.server.mcpserver import MCPServer
from pydantic import AliasChoices, Field

from fleet import config as fleet_config
from fleet.mcp_tools import HANDLERS, TOOL_NAMES, GiteaLike, ToolContext
from fleet.mcp_tools.context import ENV_GITEA_TOKEN, ENV_GITEA_URL, ENV_PG_URL
from fleet.mcp_tools.ledger_ops import QUERY_NAMES
from fleet.questions import QuestionCategory
from fleet.store import Store

SERVER_NAME = "fleet-mcp"
INSTRUCTIONS = (
    "fleet's tool surface for one attempt. Read other pods' claims before you edit "
    "(`claims`), claim what you are about to change (`claim`), and say what you did "
    "(`announce`). Ask rather than guess (`ask`), decline rather than force (`eject`), "
    "and land partial work honestly (`partial`). Commit messages must say `refs #N`, "
    "never `fixes #N` — fleet rewrites them if you forget."
)

#: A `class` argument: Python keyword on this side, `class` on the wire.
QClass = Annotated[str, Field(validation_alias=AliasChoices("class", "q_class"))]


def wire_tool_names(names: Sequence[str] = TOOL_NAMES) -> dict[str, str]:
    """One collision-free, function-safe spelling per canonical tool (#340)."""
    result: dict[str, str] = {}
    seen: dict[str, str] = {}
    for name in names:
        wire = name.replace(".", "_")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", wire):
            raise ValueError(f"invalid MCP wire name: {name!r}")
        if wire in seen:
            raise ValueError(f"MCP wire name collision: {seen[wire]!r} and {name!r}")
        seen[wire] = name
        result[name] = wire
    return result


def call_aliases() -> dict[str, str]:
    """`tools/call` spellings that must land on the canonical dotted names (#237).

    The pod's MCP client registers every tool under a name that is a legal
    function identifier, so `git.status` reaches the model as `git_status` —
    and the client has been sending *that* spelling back on `tools/call`. The
    SDK refuses any name it did not register, so every dotted tool came back
    `Unknown tool: <name>` and a pod could not commit, push, open a PR or run
    its evidence through the sanctioned path. The map is derived from
    `TOOL_NAMES` — the same registry the policy allowlist and the dispatcher
    use — so a rewrite can only ever land on a name this server actually
    serves, and a tool added to `TOOL_NAMES` is covered without a code change.
    """
    return {wire: name for name, wire in wire_tool_names().items() if wire != name}


def _accept_call_aliases(server: MCPServer, ctx: ToolContext | None) -> MCPServer:
    """Route the client's underscore spellings to the canonical tools (#237).

    Both transports deliver `tools/call` through `MCPServer.call_tool`, so
    shadowing it on the instance covers stdio, streamable-http and sse with
    one seam. The rewrite happens before the SDK's lookup: the handlers, the
    policy allowlist, the `tool.call` ledger and the fence logic all see the
    canonical dotted name, and a name that is neither registered nor aliased
    keeps the SDK's `Unknown tool` error. Discovery advertises those same
    aliases, preserving each tool's schema and other metadata.
    """
    aliases = call_aliases()
    if not aliases:
        return server
    original = server.call_tool
    original_list = server.list_tools
    names = wire_tool_names()

    async def call_tool(name: str, arguments: dict[str, Any], context: Any = None) -> Any:
        return await original(aliases.get(name, name), arguments, context)

    async def list_tools() -> Any:
        # Describe only what this workflow can use. Calls still resolve every
        # registered canonical name and re-read policy in ToolContext.call.
        # An empty list has the same undeclared-policy semantics as that guard.
        policy = await ctx.store.get_policy(ctx.attempt_id) if ctx is not None else None
        return [tool.model_copy(update={"name": names[tool.name]}) for tool in await original_list()
                if policy is None or not policy.tools or tool.name in policy.tools]

    server.call_tool = call_tool  # type: ignore[method-assign]
    server.list_tools = list_tools  # type: ignore[method-assign]
    return server


def build_server(ctx: ToolContext, *, name: str = SERVER_NAME, scope_discovery: bool = True) -> MCPServer:
    """Register the §6 tool table against one attempt's context."""
    server = MCPServer(name=name, instructions=INSTRUCTIONS)

    @server.tool(
        name="task.plan", description="Save acceptance criteria, reproduction, checks, scope and risks before coding."
    )
    async def task_plan(
        expected_behavior: str, reproduction: str, checks: list[str], scope: list[str], risks: str
    ) -> dict[str, Any]:
        return await ctx.call(
            "task.plan",
            {
                "expected_behavior": expected_behavior,
                "reproduction": reproduction,
                "checks": checks,
                "scope": scope,
                "risks": risks,
            },
        )

    # ------------------------------------------------------------------ git.*

    @server.tool(name="git.status", description="Porcelain status of the workspace.")
    async def git_status() -> dict[str, Any]:
        return await ctx.call("git.status")

    @server.tool(name="git.diff", description="Diff the workspace against the base branch's merge-base.")
    async def git_diff(paths: list[str] | None = None) -> dict[str, Any]:
        return await ctx.call("git.diff", {"paths": paths})

    @server.tool(
        name="git.commit",
        description=(
            "Stage and commit. Fenced paths are refused. `fixes #N` is rewritten to `refs #N` — "
            "fleet, not the agent, decides when an issue closes."
        ),
    )
    async def git_commit(message: str, paths: list[str] | None = None) -> dict[str, Any]:
        return await ctx.call("git.commit", {"message": message, "paths": paths})

    @server.tool(
        name="git.push",
        description="Push the attempt's branch. Refuses while any unpushed commit still closes an issue.",
    )
    async def git_push() -> dict[str, Any]:
        return await ctx.call("git.push")

    # ---------------------------------------------------------------- gitea.*

    @server.tool(
        name="gitea.comment",
        description="Comment on the issue this attempt is working, or on `issue` when given.",
    )
    async def gitea_comment(body: str, issue: int | None = None) -> dict[str, Any]:
        return await ctx.call("gitea.comment", {"body": body, "issue": issue})

    @server.tool(
        name="gitea.label",
        description="Add and/or remove labels on this attempt's issue, or on `issue` when given.",
    )
    async def gitea_label(
        add: list[str] | None = None, remove: list[str] | None = None, issue: int | None = None
    ) -> dict[str, Any]:
        return await ctx.call("gitea.label", {"add": add, "remove": remove, "issue": issue})

    @server.tool(name="gitea.pr.open", description="Open (or update) the pull request for this branch.")
    async def gitea_pr_open(title: str, body: str = "") -> dict[str, Any]:
        return await ctx.call("gitea.pr.open", {"title": title, "body": body})

    @server.tool(
        name="gitea.pr.close",
        description="Close a PR this one supersedes, unmerged, with a reason. Do it in the same attempt.",
    )
    async def gitea_pr_close(number: int, reason: str) -> dict[str, Any]:
        return await ctx.call("gitea.pr.close", {"number": number, "reason": reason})

    @server.tool(
        name="gitea.issue.resolve",
        description=(
            "Close this issue when its fix is already on the base branch, instead of declining. "
            "Evidence is either merged_pr — a merged PR this issue's run opened, that superseded this "
            "issue's PR, or that names this issue (`refs #N` counts, in its body, title or commits) — "
            "or fixed_in, the commit already on the base that fixes it. Requires a passing "
            "tests.run against=base at the current base head. Never use for partial implementation "
            "or outstanding ops work."
        ),
    )
    async def gitea_issue_resolve(
        reason: str, merged_pr: int | None = None, fixed_in: str | None = None
    ) -> dict[str, Any]:
        return await ctx.call(
            "gitea.issue.resolve", {"reason": reason, "merged_pr": merged_pr, "fixed_in": fixed_in}
        )

    @server.tool(
        name="gitea.issue.create",
        description=(
            "File a follow-up issue (labelled `from:agent`, capped per attempt). "
            "Refuses when an open issue, or one closed this week, looks like the same thing — by error line, "
            "by title, or because a `ci-failure` issue under 24h old is open and this is a CI filing — and "
            "names the candidates. Comment on the matching issue with gitea.comment instead; to file anyway, "
            "pass every candidate number in not_duplicate_of and a one-line reason."
        ),
    )
    async def gitea_issue_create(
        title: str,
        body: str = "",
        labels: list[str] | None = None,
        not_duplicate_of: list[int] | None = None,
        reason: str = "",
    ) -> dict[str, Any]:
        return await ctx.call(
            "gitea.issue.create",
            {"title": title, "body": body, "labels": labels, "not_duplicate_of": not_duplicate_of, "reason": reason},
        )

    @server.tool(
        name="gitea.search",
        description=(
            "Read an exact issue or PR by number, or list by label, state and update time. "
            "For issues/pulls, number fetches one item including closed items and ignores listing filters. "
            "Use kind=comments with number to read its coordination thread; pass next_after_id "
            "as after_id while truncated is true. Comments retain authors, times and whole bodies "
            "with credential-shaped text masked; pages target 32KiB (one large comment stays whole). "
            "Read-only; repo defaults to this attempt's."
        ),
    )
    async def gitea_search(
        repo: str = "",
        kind: Literal["issues", "pulls", "comments"] = "issues",
        state: Literal["open", "closed", "all"] = "open",
        labels: list[str] | None = None,
        since: str = "",
        limit: int = 50,
        number: Annotated[int, Field(strict=True, gt=0)] | None = None,
        after_id: Annotated[int, Field(strict=True, ge=0)] | None = None,
    ) -> dict[str, Any]:
        return await ctx.call(
            "gitea.search",
            {
                "repo": repo,
                "kind": kind,
                "state": state,
                "labels": labels,
                "since": since,
                "limit": limit,
                "number": number,
                "after_id": after_id,
            },
        )

    @server.tool(
        name="gitea.attach",
        description=(
            "Attach a file from the workspace to an issue (default: this attempt's) and return its URL "
            "and a ready-made `![](url)`. This is how a screenshot gets into a filed bug."
        ),
    )
    async def gitea_attach(path: str, issue: int = 0) -> dict[str, Any]:
        return await ctx.call("gitea.attach", {"path": path, "issue": issue})

    @server.tool(name="ci.status", description="Combined CI status for the workspace's HEAD commit.")
    async def ci_status() -> dict[str, Any]:
        return await ctx.call("ci.status")

    @server.tool(name="ci.logs", description="Read a failed CI job log scoped to this repository and workspace HEAD.")
    async def ci_logs(job_id: int) -> dict[str, Any]:
        return await ctx.call("ci.logs", {"job_id": job_id})

    # ------------------------------------------------------------- evidence

    @server.tool(
        name="tests.run",
        description=(
            "Run a test command. `against='base'` runs it on the merge-base in a throwaway worktree that "
            "already contains your new and changed test files, so run the SAME command against base and "
            "then against branch; a red base followed by a green branch under the identical command is "
            "what records `tests-red-green` evidence."
        ),
    )
    async def tests_run(
        cmd: str, against: Literal["base", "branch"] = "branch", timeout_s: int | None = None
    ) -> dict[str, Any]:
        return await ctx.call("tests.run", {"cmd": cmd, "against": against, "timeout_s": timeout_s})

    @server.tool(name="build.run", description="Run a build command and record `build-log` evidence.")
    async def build_run(cmd: str, timeout_s: int | None = None) -> dict[str, Any]:
        return await ctx.call("build.run", {"cmd": cmd, "timeout_s": timeout_s})

    # ------------------------------------------------------------- browser.*
    # One browser per attempt, running *in the pod* (`mcp_tools/browser_ops.py`):
    # the pod is where Chromium is (#137) and where the egress policy applies.

    @server.tool(name="browser.open", description="Open a URL in this attempt's browser and wait for it to load.")
    async def browser_open(url: str, timeout_s: float | None = None) -> dict[str, Any]:
        return await ctx.call("browser.open", {"url": url, "timeout_s": timeout_s})

    @server.tool(name="browser.click", description="Click an element, by CSS/XPath `selector` or by visible `text`.")
    async def browser_click(selector: str = "", text: str = "", timeout_s: float | None = None) -> dict[str, Any]:
        return await ctx.call("browser.click", {"selector": selector, "text": text, "timeout_s": timeout_s})

    @server.tool(
        name="browser.type",
        description=(
            "Type into a field. `$NAME` is substituted from the credentials this workflow was granted "
            "(`pod.env`) — write `$UITEST_PASSWORD`, never a password. `submit` presses Enter after."
        ),
    )
    async def browser_type(
        text: str, selector: str = "", submit: bool = False, timeout_s: float | None = None
    ) -> dict[str, Any]:
        return await ctx.call(
            "browser.type", {"selector": selector, "text": text, "submit": submit, "timeout_s": timeout_s}
        )

    @server.tool(
        name="browser.expect",
        description="Wait for `text` or `selector` to be visible. It failing is an error, and that is the verdict.",
    )
    async def browser_expect(text: str = "", selector: str = "", timeout_s: float | None = None) -> dict[str, Any]:
        return await ctx.call("browser.expect", {"selector": selector, "text": text, "timeout_s": timeout_s})

    @server.tool(
        name="browser.text",
        description=(
            "Visible text of the page, or of selector (4 KB cap), plus up to 20 visible controls "
            "inside that scope, including open shadow roots. Control types/names/buttons, never input values."
        ),
    )
    async def browser_text(selector: str = "", timeout_s: float | None = None) -> dict[str, Any]:
        return await ctx.call("browser.text", {"selector": selector, "timeout_s": timeout_s})

    @server.tool(
        name="browser.screenshot",
        description=(
            "Photograph the current page (or `url`) into the attempt's artifacts and record `screenshot` "
            "evidence. Omit `path` to let fleet name it."
        ),
    )
    async def browser_screenshot(
        path: str = "", url: str = "", full_page: bool = True, timeout_s: float | None = None
    ) -> dict[str, Any]:
        return await ctx.call(
            "browser.screenshot", {"url": url, "path": path, "full_page": full_page, "timeout_s": timeout_s}
        )

    @server.tool(name="browser.close", description="Close this attempt's browser. It closes with the pod anyway.")
    async def browser_close() -> dict[str, Any]:
        return await ctx.call("browser.close", {})

    # ----------------------------------------------------------- the UI suite
    @server.tool(
        name="browser.batch",
        description=(
            "Run known browser actions in order with one model call. Each action has tool "
            "(browser.open/click/type/expect/text) and args. Stops at the first failure; "
            "returns completed count and only the final result. Policy and scenario time limits apply to every action."
        ),
    )
    async def browser_batch(actions: list[dict[str, Any]]) -> dict[str, Any]:
        return await ctx.call("browser.batch", {"actions": actions})

    # Durable progress for the nightly UI suite (cornerstone/fleet#353): the pod
    # records each scenario as it goes, and the table is published from the
    # persisted state — by the pod, or by fleet when the pod stops.

    @server.tool(name="uitest.start", description="Start a UI suite scenario: begins its timeout_s clock.")
    async def uitest_start(scenario: str) -> dict[str, Any]:
        return await ctx.call("uitest.start", {"scenario": scenario})

    @server.tool(
        name="uitest.record",
        description=(
            "Record one scenario's verdict (pass, fail, skipped or blocked) with a one-line detail. Persists "
            "the result, enforces the scenario's timeout_s (an overrun cannot be a pass), and blocks "
            "scenarios that depend on one that did not pass. Returns a small status line, not the table."
        ),
    )
    async def uitest_record(
        scenario: str,
        status: Literal["pass", "fail", "skipped", "blocked"],
        detail: str = "",
        screenshot: str = "",
        issue: int | None = None,
    ) -> dict[str, Any]:
        return await ctx.call(
            "uitest.record",
            {"scenario": scenario, "status": status, "detail": detail, "screenshot": screenshot, "issue": issue},
        )

    @server.tool(
        name="uitest.report",
        description=(
            "Publish the suite's pass/fail table to the run issue from the recorded progress, idempotently. "
            "Never-run scenarios are marked as such; a run with unexecuted or blocked rows is partial and "
            "never closes the run issue. Fleet posts the same table if the pod stops without publishing."
        ),
    )
    async def uitest_report(summary: str = "") -> dict[str, Any]:
        return await ctx.call("uitest.report", {"summary": summary})

    # ---------------------------------------------------------------- telemetry

    @server.tool(
        name="loki.query",
        description=(
            "LogQL against corner's production logs for the last `since_minutes` "
            "(default 60, max 7 days). Lines are capped at 2000 and 2 MB; the "
            "endpoint is fleet's own `telemetry.loki_url`, not a caller-supplied host."
        ),
    )
    async def loki_query(query: str, since_minutes: int = 60, limit: int = 200) -> dict[str, Any]:
        return await ctx.call("loki.query", {"query": query, "since_minutes": since_minutes, "limit": limit})

    @server.tool(
        name="real.run",
        description=(
            "Invoke the thing you changed once, for real, and record `real-run` evidence. "
            "`what` names the feature the command exercises. A green test is not a run."
        ),
    )
    async def real_run(cmd: str, what: str, timeout_s: int | None = None) -> dict[str, Any]:
        return await ctx.call("real.run", {"cmd": cmd, "what": what, "timeout_s": timeout_s})

    # ------------------------------------------------------- ask / end the run

    @server.tool(
        name="ask",
        description=(
            "Open a categorized question and block until answered or the TTL expires. "
            "Choose category by the decision needed: technical (code, debugging, tests, architecture), "
            "design (UI/UX implementation advice), product (intended behavior or business tradeoff), "
            "requirements (missing facts or scope), access (credentials or environment access), "
            "approval (authorization), other (uncertain). Technical/design are candidates for model advice; "
            "the rest need human input. Categories do not grant permission or automatically answer."
        ),
    )
    async def ask(
        summary: str,
        options: list[str] | None = None,
        q_class: QClass = "clarify",
        category: QuestionCategory = QuestionCategory.OTHER,
    ) -> dict[str, Any]:
        return await ctx.call(
            "ask",
            {
                "summary": summary,
                "options": options,
                "class": q_class,
                "category": category.value,
            },
        )

    @server.tool(
        name="request_approval",
        description="Ask a human to approve a risky change before you make it. Blocks like `ask`.",
    )
    async def request_approval(draft: str, q_class: QClass = "permission") -> dict[str, Any]:
        return await ctx.call("request_approval", {"draft": draft, "class": q_class})

    @server.tool(name="eject", description="Decline the task with a reason. Declining well beats a bad diff.")
    async def eject(reason: str) -> dict[str, Any]:
        return await ctx.call("eject", {"reason": reason})

    @server.tool(
        name="partial",
        description=(
            "Land what is finished and file the rest as child issues. A child that looks like an issue "
            "already open is not filed; it is reported in `errors` with the matching numbers."
        ),
    )
    async def partial(done: str, remaining: list[str] | None = None) -> dict[str, Any]:
        return await ctx.call("partial", {"done": done, "remaining": remaining})

    # ------------------------------------------------------------ the ledger

    @server.tool(
        name="ledger.query",
        description=(
            "One of fleet's own named summaries over a time window: "
            + ", ".join(QUERY_NAMES)
            + ". Read-only, and there is no way to pass SQL."
        ),
    )
    async def ledger_query(name: str, since_hours: int = 24) -> dict[str, Any]:
        return await ctx.call("ledger.query", {"name": name, "since_hours": since_hours})

    # ------------------------------------------------------------ pod-to-pod

    @server.tool(
        name="claim",
        description=(
            "Register intent to edit these path globs. Never blocks; returns other pods' active claims "
            "that overlap, and records the claim as contested when it does."
        ),
    )
    async def claim(paths: list[str], note: str = "") -> dict[str, Any]:
        return await ctx.call("claim", {"paths": paths, "note": note})

    @server.tool(name="release", description="Release your claims (all of them when `paths` is omitted).")
    async def release(paths: list[str] | None = None) -> dict[str, Any]:
        return await ctx.call("release", {"paths": paths})

    @server.tool(name="claims", description="Active claims — read this before you edit shared files.")
    async def claims(repo: str = "") -> dict[str, Any]:
        return await ctx.call("claims", {"repo": repo})

    @server.tool(
        name="announce",
        description="Broadcast to the other pods. `outcome` is also mirrored as a short issue comment.",
    )
    async def announce(text: str, kind: Literal["changing", "done", "blocked", "outcome"]) -> dict[str, Any]:
        return await ctx.call("announce", {"text": text, "kind": kind})

    @server.tool(name="inbox", description="Announces and contested-claim notices since a cursor.")
    async def inbox(since: str = "") -> dict[str, Any]:
        return await ctx.call("inbox", {"since": since})

    @server.tool(name="crew.send", description="Send to a task, run, or pod in this crew. Reuse client_key on retries.")
    async def crew_send(
        recipient: str,
        text: str,
        reply_to: int | None = None,
        client_key: str = "",
    ) -> dict[str, Any]:
        return await ctx.call(
            "crew.send", {"recipient": recipient, "text": text, "reply_to": reply_to, "client_key": client_key}
        )

    @server.tool(
        name="crew.broadcast",
        description="Broadcast internally to current crew members; separate from repository announce.",
    )
    async def crew_broadcast(text: str, reply_to: int | None = None, client_key: str = "") -> dict[str, Any]:
        return await ctx.call("crew.broadcast", {"text": text, "reply_to": reply_to, "client_key": client_key})

    @server.tool(
        name="crew.inbox",
        description="Read crew messages and member task IDs. Delivery does not acknowledge; paginate using cursor.",
    )
    async def crew_inbox(cursor: int = 0, limit: int = 20, include_acknowledged: bool = False) -> dict[str, Any]:
        return await ctx.call(
            "crew.inbox", {"cursor": cursor, "limit": limit, "include_acknowledged": include_acknowledged}
        )

    @server.tool(name="crew.ack", description="Acknowledge processing a chat message; handoffs require crew.respond.")
    async def crew_ack(message_id: int) -> dict[str, Any]:
        return await ctx.call("crew.ack", {"message_id": message_id})

    @server.tool(
        name="crew.status", description="Inspect a sent or received message and its delivery/acknowledgment receipts."
    )
    async def crew_status(message_id: int) -> dict[str, Any]:
        return await ctx.call("crew.status", {"message_id": message_id})

    @server.tool(
        name="crew.handoff",
        description="Offer an output at a full commit SHA for explicit downstream acceptance or rejection.",
    )
    async def crew_handoff(
        recipient: str,
        summary: str,
        sha: str,
        artifacts: list[str],
        acceptance_conditions: list[str],
        evidence: list[str] | None = None,
        unresolved_questions: list[str] | None = None,
        reply_to: int | None = None,
        client_key: str = "",
    ) -> dict[str, Any]:
        return await ctx.call(
            "crew.handoff",
            {
                "recipient": recipient,
                "summary": summary,
                "sha": sha,
                "artifacts": artifacts,
                "acceptance_conditions": acceptance_conditions,
                "evidence": evidence,
                "unresolved_questions": unresolved_questions,
                "reply_to": reply_to,
                "client_key": client_key,
            },
        )

    @server.tool(
        name="crew.respond",
        description="Explicitly accept or reject a delivered handoff with a reason; never grants merge permission.",
    )
    async def crew_respond(message_id: int, decision: Literal["accepted", "rejected"], reason: str) -> dict[str, Any]:
        return await ctx.call("crew.respond", {"message_id": message_id, "decision": decision, "reason": reason})

    @server.tool(
        name="advice.request",
        description="Request bounded read-only advice from a local coworker at a specific workspace revision.",
    )
    async def advice_request(question: str, context: str = "", scope_sha: str = "") -> dict[str, Any]:
        return await ctx.call("advice.request", {"question": question, "context": context, "scope_sha": scope_sha})

    @server.tool(
        name="advice.get", description="Read the status or completed result of a previously requested advisor."
    )
    async def advice_get(request_id: str) -> dict[str, Any]:
        return await ctx.call("advice.get", {"request_id": request_id})

    @server.tool(
        name="review.verdict", description="Record an independent review decision for this exact workspace revision."
    )
    async def review_verdict(verdict: Literal["approved", "held", "advisory"], reason: str) -> dict[str, Any]:
        return await ctx.call("review.verdict", {"verdict": verdict, "reason": reason})

    return _accept_call_aliases(server, ctx if scope_discovery else None)


#: Env var carrying the bearer token an HTTP-mode server requires. The token
#: itself is never an argument: `/proc/<pid>/cmdline` is readable on the node.
ENV_HTTP_TOKEN = "FLEET_MCP_TOKEN"

#: Path the streamable-http transport is served on. dsh-mcp-client is given the
#: full URL, so this only has to agree with what the sentinel writes.
HTTP_PATH = "/mcp"


def new_token() -> str:
    """A per-attempt bearer token. One attempt, one token, no reuse."""
    return secrets.token_urlsafe(32)


async def served_tools(url: str, token: str | None = None, *, timeout_s: float = 15.0) -> list[str]:
    """Canonical policy names for the tools a real client discovers at `url`.

    `build_server` registers the whole §6 table unconditionally, but the
    registration is a promise, not a fact — a schema the transport cannot carry,
    a half-open port, a sync that came up short of one tool: any of these leaves
    a listening server whose list is missing a tool, and a pod that cannot call
    a tool its policy grants is uncommittable at commit time (#269). Listing the
    tools over a real client session is the only check that measures what a
    client on the other end will find.

    The sentinel runs this against the server it just started, before handing
    the pod over. It translates only registered wire aliases back to policy
    names; judging against the attempt's policy remains the sentinel's job.
    """
    from mcp import ClientSession  # noqa: PLC0415
    from mcp.client import streamable_http  # noqa: PLC0415
    from mcp.shared._httpx_utils import create_mcp_http_client  # noqa: PLC0415

    headers = {"Authorization": f"Bearer {token}"} if token else {}
    # Use the SDK's transport client: its SSE reader needs more than the
    # plain httpx interface, even when the initial POST listing succeeds.
    client = create_mcp_http_client(headers=headers)
    client.timeout = timeout_s
    try:
        async with streamable_http.streamable_http_client(url, http_client=client) as (read, write):
            async with ClientSession(read, write) as session:
                await asyncio.wait_for(session.initialize(), timeout_s)
                result = await asyncio.wait_for(session.list_tools(), timeout_s)
    finally:
        await client.aclose()
    aliases = call_aliases()
    return [aliases.get(t.name, t.name) for t in result.tools]


def bearer_middleware(token: str):  # noqa: ANN201 - starlette type is imported lazily
    """Reject anything without this attempt's token.

    The server binds to the pods' bridge gateway so a sandboxed pod can reach
    it, and every pod shares that bridge. Without this, pod A could drive pod
    B's tool server — commit to B's branch, answer B's questions, spend B's
    budget. `compare_digest` because the check is on a secret.
    """
    from starlette.middleware.base import BaseHTTPMiddleware  # noqa: PLC0415
    from starlette.responses import JSONResponse  # noqa: PLC0415

    class BearerAuth(BaseHTTPMiddleware):
        async def dispatch(self, request, call_next):  # noqa: ANN001, ANN202
            header = request.headers.get("authorization", "")
            scheme, _, presented = header.partition(" ")
            if scheme.lower() != "bearer" or not hmac.compare_digest(presented, token):
                return JSONResponse({"error": "unauthorized"}, status_code=401)
            return await call_next(request)

    return BearerAuth


async def serve_http(host: str, port: int, *, token: str, listener: socket.socket | None = None) -> int:
    """Run the tool server for one attempt on the host, over streamable-http.

    Bound to `host` only — the pods' bridge gateway in a sandboxed deployment,
    `127.0.0.1` otherwise. Never `0.0.0.0`: the tool surface can commit, push
    and comment as the bot, so it is not something to expose to a network by
    accident.
    """
    import uvicorn  # noqa: PLC0415
    from mcp.server.transport_security import TransportSecuritySettings  # noqa: PLC0415

    store, ctx = await _open_context()
    try:
        # DNS-rebinding protection is on by default in the MCP SDK and validates
        # the `Host` header against `allowed_hosts`, whose default is loopback.
        # A sandboxed pod reaches us on the docker bridge gateway, so its Host
        # header is `172.31.240.1:<port>` and every request came back
        #
        #     StreamableHTTPError: Error POSTing to endpoint: Invalid Host header
        #     code: 421
        #
        # which dsh reports as `mcp-client(fleet): initial connection or tool
        # synchronization failed`, `failOnStartupError` kills the pod, and the
        # sentinel sees a bare `dsh rc=1`. That was 284 harness failures in
        # fifteen minutes on CT 100 with no usable error anywhere.
        #
        # The protection is still on — this only adds the address we actually
        # bind to, which is the one address a pod can reach us on.
        security = TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[f"{host}:{port}", host],
            allowed_origins=[f"http://{host}:{port}", f"https://{host}:{port}"],
        )
        app = build_server(ctx).streamable_http_app(streamable_http_path=HTTP_PATH, transport_security=security)
        app.add_middleware(bearer_middleware(token))
        config = uvicorn.Config(app, host=host, port=port, log_level="warning", access_log=False)
        if listener is None:
            await uvicorn.Server(config).serve()
        else:
            await uvicorn.Server(config).serve(sockets=[listener])
    finally:
        await store.close()
    return 0


# --------------------------------------------------------------------- wiring


def _gitea_from_env(cfg: fleet_config.Config, env: dict[str, str] | None = None) -> GiteaLike | None:
    """A real Gitea client when a URL and a token are both present, else None.

    fleet-mcp never *requires* one: an offline pod still gets its git and test
    tools, and the gitea tools fail with `unavailable` rather than at import.
    """
    environ = env if env is not None else dict(os.environ)
    url = environ.get(ENV_GITEA_URL) or cfg.gitea.url
    token = environ.get(ENV_GITEA_TOKEN) or environ.get(cfg.gitea.token_env, "")
    if not url or not token:
        return None
    try:
        from fleet.gitea import GiteaClient  # noqa: PLC0415 - optional at runtime
    except ImportError:  # pragma: no cover - only when the adapter is absent
        return None
    return GiteaClient(url, token)


def _redact(url: str) -> str:
    """A Postgres URL with its password removed, safe to print."""
    parts = urlsplit(url)
    if parts.password is None:
        return url
    host = parts.hostname or ""
    netloc = f"{parts.username or ''}:***@{host}" + (f":{parts.port}" if parts.port else "")
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def _pg_url() -> str:
    try:
        return fleet_config.pg_url(fleet_config.load())
    except (FileNotFoundError, ValueError):
        return fleet_config.pg_url()


async def _open_context() -> tuple[Store, ToolContext]:
    cfg = fleet_config.Config()
    try:
        cfg = fleet_config.load()
    except (FileNotFoundError, ValueError):
        pass
    store = await Store.connect(os.environ.get(ENV_PG_URL) or fleet_config.pg_url(cfg), max_size=4)
    ctx = ToolContext.from_env(store, gitea=_gitea_from_env(cfg), cfg=cfg, handlers=HANDLERS)
    return store, ctx


async def serve() -> int:
    """Run the stdio server for the attempt named in the environment."""
    store, ctx = await _open_context()
    try:
        await build_server(ctx).run_stdio_async()
    finally:
        await store.close()
    return 0


async def selftest() -> int:
    """Deploy smoke (§11b step 2): reach the DB and list the tools, or fail loudly."""
    url = os.environ.get(ENV_PG_URL) or _pg_url()
    store = await Store.connect(url, max_size=1)
    try:
        await store.kv_get("fleet-mcp.selftest")  # a real round trip, not just a pool
        ctx = ToolContext.from_env(store, handlers=HANDLERS)
        # The deploy smoke checks the entire installed table without inventing
        # an attempt. Served transports always use scoped discovery; call-time
        # authorization remains in ToolContext regardless of discovery mode.
        tools = await build_server(ctx, scope_discovery=False).list_tools()
        aliases = call_aliases()
        names = sorted(aliases.get(t.name, t.name) for t in tools)
        missing = sorted(set(TOOL_NAMES) - set(names))
        if missing:
            raise RuntimeError(f"tools missing from the server: {', '.join(missing)}")
        print(json.dumps({"ok": True, "pg": _redact(url), "tools": names}))
    finally:
        await store.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog=SERVER_NAME, description="fleet's per-attempt MCP tool server")
    parser.add_argument(
        "--selftest",
        action="store_true",
        help="connect to FLEET_PG_URL, list the tools, print a JSON line and exit 0",
    )
    parser.add_argument(
        "--http",
        metavar="HOST:PORT",
        default=None,
        help=(
            "serve streamable-http on HOST:PORT instead of stdio, for a pod that cannot "
            f"host the server itself. Requires ${ENV_HTTP_TOKEN}."
        ),
    )
    parser.add_argument("--listen-fd", type=int, default=None, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    try:
        if args.http:
            host, _, port = args.http.rpartition(":")
            if not host or not port.isdigit():
                raise ValueError(f"--http wants HOST:PORT, got {args.http!r}")
            token = os.environ.get(ENV_HTTP_TOKEN, "")
            if not token:
                # Fail closed. An unauthenticated server on the pod bridge is a
                # tool surface that can commit and push as the bot, reachable by
                # every pod on the node.
                raise ValueError(f"${ENV_HTTP_TOKEN} is required in --http mode")
            if args.listen_fd is not None:
                with socket.socket(fileno=args.listen_fd) as listener:
                    if listener.getsockname() != (host, int(port)):
                        raise ValueError("inherited listener does not match --http address")
                    return asyncio.run(serve_http(host, int(port), token=token, listener=listener))
            return asyncio.run(serve_http(host, int(port), token=token))
        if args.listen_fd is not None:
            raise ValueError("--listen-fd requires --http")
        return asyncio.run(selftest() if args.selftest else serve())
    except KeyboardInterrupt:  # pragma: no cover - operator ^C
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": f"{type(exc).__name__}: {exc}"}), file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "ENV_HTTP_TOKEN",
    "HTTP_PATH",
    "INSTRUCTIONS",
    "SERVER_NAME",
    "bearer_middleware",
    "build_server",
    "main",
    "new_token",
    "selftest",
    "serve",
    "served_tools",
    "serve_http",
]
