"""`gitea.*` and `ci.status` tools (spec §6).

Every call goes through the injected `GiteaLike` client, so fleet-mcp has no
opinion about HTTP, pagination or auth. What it *does* own is the house style
the spec fixes: comments carry a run marker, agent-filed issues carry
`from:agent`, are capped per attempt and are refused when they look like an
issue already open (`fleet.issue_dedup`), and anything that could close an
issue from a PR body goes through the closes-strip first.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fleet.acceptance import render_plan
from fleet.checklist import GATE_PR_BODY, validate_pr_body
from fleet.ci_runs import mask
from fleet.issue_dedup import CLOSED_WINDOW, describe, find_duplicates, override_footer
from fleet.mcp_tools.context import ToolContext, ToolError
from fleet.mcp_tools.git_ops import strip_closes
from fleet.model import EventKind, State

#: Label every issue an agent files, so a human can filter them out at a glance.
AGENT_LABEL = "from:agent"

#: Shortest `reason` that overrides the duplicate gate. "n/a" is not a reason.
MIN_OVERRIDE_REASON_CHARS = 10

log = logging.getLogger("fleet.mcp.gitea")

#: Largest file `gitea.attach` will upload. Screenshots of a 1440x900 viewport
#: are a few hundred kilobytes; this is a ceiling on a mistake, not a budget.
MAX_ATTACH_BYTES = 8 * 1024 * 1024


def _plain(obj: Any) -> Any:
    """A pydantic model / dataclass / mapping as a JSON-able dict."""
    if obj is None:
        return None
    dump = getattr(obj, "model_dump", None)
    if callable(dump):
        return dump(mode="json")
    if isinstance(obj, Mapping):
        return dict(obj)
    if hasattr(obj, "__dict__"):
        return {k: v for k, v in vars(obj).items() if not k.startswith("_")}
    return obj


def _issue_number(ctx: ToolContext) -> int:
    if not ctx.issue:
        raise ToolError("unavailable: no issue in scope (set FLEET_ISSUE)")
    return ctx.issue


def _target_issue(ctx: ToolContext, args: Mapping[str, Any]) -> int:
    """The issue a comment/label call acts on: `issue` if given, else the run's.

    A report-shaped run (docs/AUTOMATIONS.md §3) works *on other issues* — the
    triage pod's whole job is to label the issues its batch lists — so the
    target has to be addressable. Omitting `issue` keeps the pre-existing
    behaviour exactly: every code-shaped pod still writes only to its own issue.
    """
    raw = args.get("issue")
    if raw is None or raw == "":
        return _issue_number(ctx)
    try:
        number = int(raw)
    except (TypeError, ValueError):
        raise ToolError(f"issue must be an issue number, got {raw!r}") from None
    if number <= 0:
        raise ToolError(f"issue must be a positive issue number, got {number}")
    return number


async def _issue_create_count(ctx: ToolContext) -> int:
    """How many child issues this attempt has already filed (spec §6: 5/attempt).

    Counted on `issue` — the number the handler recorded — not on the call's
    `ok`. A call made while the attempt is paused files its issue and *then*
    reports `ok=false` (§4.4 enforces the pause after the handler runs), so
    counting `ok` let a paused attempt file issues without limit: the one state
    in which nobody is watching it.
    """
    events = await ctx.store.list_events(ctx.attempt_id, kind=EventKind.TOOL_CALL, limit=500)
    return sum(
        1 for e in events if e.payload.get("tool") == "gitea.issue.create" and e.payload.get("issue") is not None
    )


async def _duplicate_candidates(ctx: ToolContext, client: Any, title: str, body: str, labels: Sequence[str]) -> list:
    """Likely duplicates of the issue about to be filed, from one listing of the forge.

    One fetch per call — open issues plus those touched in the last week —
    is affordable because `max_child_issues` already bounds calls per
    attempt. A client that cannot list, or a listing that fails, does not
    block the filing: the gate is hygiene, and a forge that is half-down is
    exactly when a pod has something to report. The skip is noted on the
    event so the ledger shows the check did not happen.
    """
    lister = getattr(client, "list_issues", None)
    if lister is None:
        ctx.note(dedup_skipped="client cannot list issues")
        return []
    now = datetime.now(UTC)
    since = (now - CLOSED_WINDOW).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        pool = [*await lister(ctx.repo, state="open"), *await lister(ctx.repo, state="closed", since=since)]
    except Exception as exc:  # a Gitea 5xx must not turn into a lost report
        log.warning("duplicate check skipped for %s: %s: %s", ctx.repo, type(exc).__name__, exc)
        ctx.note(dedup_skipped=f"{type(exc).__name__}: {exc}"[:200])
        return []
    exclude = [ctx.issue] if ctx.issue else []
    return find_duplicates(title, body, labels, pool, now=now, exclude=exclude)


async def create_child_issue(
    ctx: ToolContext,
    title: str,
    body: str,
    labels: Sequence[str] = (),
    *,
    not_duplicate_of: Sequence[int] = (),
    reason: str = "",
) -> Any:
    """File one issue as the agent. Shared by `gitea.issue.create` and `partial`.

    Refuses when the repo already has a likely duplicate open (or closed in the
    last week): five pods filed one CI outage on 2026-09-17 because nothing
    here looked. The refusal names the candidates so the pod can comment on the
    right one instead. To file anyway, the caller names *every* candidate in
    `not_duplicate_of` and gives a `reason`; the reason lands in a footer on
    the issue and on the `tool.call` event, so a human can audit the override
    where it happened.
    """
    client = ctx.require_gitea()
    wanted = list(dict.fromkeys([*labels, AGENT_LABEL]))
    title = title.strip()[:200]
    candidates = await _duplicate_candidates(ctx, client, title, body, wanted)
    if candidates:
        now = datetime.now(UTC)
        cleared = {int(n) for n in not_duplicate_of if not isinstance(n, bool)}
        unnamed = [c["number"] for c in candidates if c["number"] not in cleared]
        reason = str(reason or "").strip()
        if unnamed or len(reason) < MIN_OVERRIDE_REASON_CHARS:
            numbers = ", ".join(str(c["number"]) for c in candidates)
            problem = ""
            if cleared or reason:
                if unnamed:
                    problem = (
                        " not_duplicate_of must name every candidate; missing "
                        + ", ".join(f"#{n}" for n in unnamed)
                        + "."
                    )
                else:
                    problem = f" reason must be at least {MIN_OVERRIDE_REASON_CHARS} characters."
            raise ToolError(
                f"gitea.issue.create refused: {len(candidates)} likely duplicate(s) already open — "
                f"{describe(candidates, now)}. Comment on the matching issue with gitea.comment instead, "
                f"or re-call with not_duplicate_of=[{numbers}] and a one-line reason.{problem}"
            )
        body = body.rstrip() + "\n\n" + override_footer(candidates, reason) + "\n"
        ctx.note(dedup_candidates=[c["number"] for c in candidates], dedup_override=reason)
    return await client.create_issue(ctx.repo, title=title, body=body, labels=wanted)


# ----------------------------------------------------------------------- tools


async def gitea_comment(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    body = str(args.get("body") or "").strip()
    if not body:
        raise ToolError("gitea.comment needs a body")
    client = ctx.require_gitea()
    target = _target_issue(ctx, args)
    comment = await client.comment(ctx.repo, target, strip_closes(body), marker=ctx.marker)
    ctx.note(target=target)
    return {"ok": True, "comment": _plain(comment), "marker": ctx.marker, "target": target}


async def gitea_label(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    add = [str(x) for x in (args.get("add") or [])]
    remove = [str(x) for x in (args.get("remove") or [])]
    if not add and not remove:
        raise ToolError("gitea.label needs add or remove")
    client = ctx.require_gitea()
    target = _target_issue(ctx, args)
    labels = await client.set_labels(ctx.repo, target, add=add, remove=remove)
    ctx.note(target=target)
    return {"ok": True, "labels": list(labels), "target": target}


async def gitea_pr_open(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Open or update this branch's PR. The body has to be a PR body (#201).

    corner#1474 and corner#1484 opened with a transcript fragment — "Let me
    check the remaining pieces…" — which is not a description of a change, and
    a reviewer reading it learns nothing about what to check. The refusal here
    is deliberately *before* the PR exists: an opened PR with a bad body has
    already been seen, and editing it after the fact is a second thing to
    remember. `fleet.gates.render_pr_body` is the shape that passes.
    """
    title = str(args.get("title") or "").strip()
    body = str(args.get("body") or "")
    if not title:
        raise ToolError("gitea.pr.open needs a title")
    if not ctx.branch:
        raise ToolError("gitea.pr.open needs a branch (set FLEET_BRANCH)")
    body += "\n\n" + render_plan(await ctx.store.acceptance_plan(ctx.run_id))

    body_ok, why = validate_pr_body(body)
    if not body_ok:
        raise ToolError(f"gitea.pr.open refused: {why}")
    client = ctx.require_gitea()
    body = strip_closes(body)
    pr = await client.open_or_update_pr(ctx.repo, head=ctx.branch, base=ctx.base, title=strip_closes(title), body=body)
    number = getattr(pr, "number", None)
    ctx.note(pr=number)
    await ctx.record_evidence(
        GATE_PR_BODY, True, None, pr=number, body_sha256=hashlib.sha256(body.encode()).hexdigest()
    )
    return {"ok": True, "pr": _plain(pr), "number": number}


async def gitea_pr_close(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Close a PR this one replaces, unmerged, saying why (§201 `supersede`).

    The `reason` is required and is posted as a comment before the close: a PR
    that vanishes with no explanation is worse than one left open, because the
    next person cannot tell whether the work survived somewhere.
    """
    number = args.get("number")
    reason = str(args.get("reason") or "").strip()
    if not isinstance(number, int) and not (isinstance(number, str) and str(number).isdigit()):
        raise ToolError("gitea.pr.close needs the PR number to close")
    if not reason:
        raise ToolError("gitea.pr.close needs a reason — say what supersedes it")
    client = ctx.require_gitea()
    closer = getattr(client, "close_pr", None)
    if closer is None:
        raise ToolError("unavailable: this Gitea client cannot close pull requests")
    pr_number = int(number)
    closed = await closer(ctx.repo, pr_number, comment=strip_closes(reason))
    ctx.note(closed_pr=pr_number, closed=bool(closed))
    if not closed:
        raise ToolError(f"gitea.pr.close: #{pr_number} is not an open pull request in {ctx.repo}")
    return {"ok": True, "number": pr_number, "closed": True}


#: A commit a pod may name as `fixed_in`: an abbreviated or full hex sha.
_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")


async def _merged_commit_messages(ctx: ToolContext, merge_sha: str) -> list[str]:
    """The messages of the commits a merge brought in (the squash commit itself for a squash).

    `sha^1..sha` is the squash commit alone for a squash merge and every PR
    commit for a merge commit. A checkout that cannot answer yields nothing,
    which only removes one way of proving the link — never adds one.
    """
    result = await ctx.git("log", "--format=%B%x00", f"{merge_sha}^1..{merge_sha}")
    if not result.ok:
        result = await ctx.git("log", "-1", "--format=%B%x00", merge_sha)
    if not result.ok:
        return []
    return [m.strip() for m in result.out.split("\x00") if m.strip()]


async def gitea_issue_resolve(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Close only this run's issue, with evidence of a fix already on its base.

    Two kinds of evidence, both verified here rather than taken from the pod:

    * `merged_pr` — a PR merged into the base that is this issue's own run's
      PR, superseded this issue's PR, or names the issue with a verb in its
      body, title or merged commits. `refs #N` counts: the sentinel rewrites
      every agent `closes #N` to `refs #N`, so demanding a closing keyword
      made the tool unusable for anything an agent landed.
    * `fixed_in` — a commit already on the base, for a fix that landed without
      naming this issue (it predates the report, or it came from a sibling).

    Either way the fixing commit must be an ancestor of the current base head
    and the attempt must have a passing `tests.run against=base` recorded at
    that exact head. No evidence, no close.
    """
    from fleet.resolution import complete_issue_run, merged_pr_resolves_issue

    issue_number = _issue_number(ctx)
    run = await ctx.store.get_run(ctx.run_id)
    attempt = await ctx.store.get_attempt(ctx.attempt_id)
    if run is None or attempt is None or run.repo != ctx.repo or run.issue != issue_number:
        raise ToolError("resolution must address this run's own issue")
    reason = str(args.get("reason") or "").strip()
    if not reason or len(reason) > 8000:
        raise ToolError("give a resolution reason (1–8000 characters) covering the whole issue")
    client = ctx.require_gitea()
    issue = await client.get_issue(ctx.repo, issue_number)
    if issue.state == "closed":
        await complete_issue_run(ctx.store, run, attempt, "issue already closed at the forge")
        return {"ok": True, "issue": issue_number, "already_closed": True}
    if attempt.state is not State.RUNNING:
        raise ToolError("only the active attempt may resolve an open issue")
    number = args.get("merged_pr")
    fixed_in = str(args.get("fixed_in") or "").strip().lower()
    has_pr = isinstance(number, int) and not isinstance(number, bool) and number > 0
    if number not in (None, "", 0) and not has_pr:
        raise ToolError("merged_pr must be a positive PR number")
    if has_pr and fixed_in:
        raise ToolError("give merged_pr or fixed_in, not both")
    if not has_pr and not fixed_in:
        raise ToolError(
            "an open issue needs evidence: merged_pr (a merged PR for this issue) or "
            "fixed_in (the commit on the base that already fixes it)"
        )
    if has_pr:
        pr = await client.get_pr(ctx.repo, number)
        if not pr.merged or pr.base_branch != ctx.base or not pr.merge_commit_sha:
            raise ToolError("resolution needs a merged PR into this run's base branch")
        messages = await _merged_commit_messages(ctx, pr.merge_commit_sha)
        # Run ownership and supersession first; PR prose and commits second. A
        # local `#N` is scoped to this repository: `#N0` and `other/repo#N` miss.
        if not await merged_pr_resolves_issue(
            store=ctx.store, client=client, run=run, pr=pr, issue=issue_number, commit_messages=messages
        ):
            raise ToolError(
                "the merged PR must explicitly reference this issue (refs/fixes #N in its body, title or "
                "commits) or be this issue's own or superseding PR; for a fix that landed without naming "
                "this issue, pass fixed_in=<the fixing commit on the base> instead"
            )
        landed = pr.merge_commit_sha
    else:
        if not _SHA_RE.match(fixed_in):
            raise ToolError("fixed_in must be a commit sha (7–40 hex characters)")
        resolved = await ctx.git("rev-parse", "--verify", "--quiet", f"{fixed_in}^{{commit}}")
        if not resolved.ok or not resolved.out.strip():
            raise ToolError("fixed_in is not a commit in this checkout; fetch the base first")
        landed = resolved.out.strip()
    base_sha = await client.branch_sha(ctx.repo, ctx.base)
    if not base_sha:
        raise ToolError("could not verify the current base head")
    ancestry = await ctx.git("merge-base", "--is-ancestor", landed, base_sha)
    if not ancestry.ok:
        raise ToolError("the merged fix is not verified in the current base; fetch it first")
    tested = None
    for event in await ctx.store.list_events(ctx.attempt_id, kind=EventKind.TOOL_CALL, limit=500):
        p = event.payload
        if p.get("tool") == "tests.run" and p.get("against") == "base":
            tested = p
            break
    if not tested or not tested.get("ok") or not tested.get("passed") or tested.get("tested_base_sha") != base_sha:
        raise ToolError("run the issue's regression tests against=base on the current base head before resolving")
    if has_pr:
        evidence = f"Resolved by already-merged PR #{number} (merge commit `{landed}`)."
        summary = f"issue resolved by merged PR #{number}"
    else:
        evidence = f"Already fixed on `{ctx.base}` by commit `{landed}`."
        summary = f"issue resolved: already fixed on {ctx.base} by {landed[:12]}"
    body = (
        "**[bug-fix-agent · status]**\n\n"
        f"{evidence}\n\n"
        f"{strip_closes(reason)}\n\n"
        f"Verified on `{ctx.base}` at `{base_sha}` (the fix is an ancestor of the base head); "
        f"base regression log: `{tested.get('log', '')}`.\n\n"
        f"Run `{run.id}`, attempt {attempt.n}. Reopen this issue if the fix is incomplete; "
        "the fleet treats a reopen after a verified closure as new work."
    )
    await client.comment(ctx.repo, issue_number, body, marker=f"fleet:resolution={ctx.attempt_id}")
    await client.close_issue(ctx.repo, issue_number)
    if (await client.get_issue(ctx.repo, issue_number)).state != "closed":
        raise ToolError("the forge did not confirm the issue closure")
    await complete_issue_run(ctx.store, run, attempt, f"{summary}: {reason}")
    if has_pr:
        ctx.note(resolved_issue=issue_number, merged_pr=number, tested_base_sha=base_sha)
        return {"ok": True, "issue": issue_number, "merged_pr": number, "closed": True}
    ctx.note(resolved_issue=issue_number, fixed_in=landed, tested_base_sha=base_sha)
    return {"ok": True, "issue": issue_number, "fixed_in": landed, "closed": True}


async def gitea_issue_create(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    title = str(args.get("title") or "").strip()
    if not title:
        raise ToolError("gitea.issue.create needs a title")
    filed = await _issue_create_count(ctx)
    if filed >= ctx.max_child_issues:
        raise ToolError(f"rate_limited: {ctx.max_child_issues} issues already filed by this attempt")
    raw_cleared = args.get("not_duplicate_of") or []
    if not isinstance(raw_cleared, list | tuple):
        raise ToolError("gitea.issue.create: not_duplicate_of must be a list of issue numbers")
    try:
        cleared = [int(n) for n in raw_cleared]
    except (TypeError, ValueError):
        raise ToolError("gitea.issue.create: not_duplicate_of must be a list of issue numbers") from None
    issue = await create_child_issue(
        ctx,
        title,
        str(args.get("body") or ""),
        args.get("labels") or [],
        not_duplicate_of=cleared,
        reason=str(args.get("reason") or ""),
    )
    number = getattr(issue, "number", None)
    ctx.note(issue=number)
    return {"ok": True, "issue": _plain(issue), "number": number}


#: What `gitea.search` may look at. `pulls` is a separate call on the client,
#: because Gitea's issue list and PR list are different endpoints.
SEARCH_KINDS = ("issues", "pulls", "comments")

#: Rows one search returns. A report pod summarising a day does not need more,
#: and a tool result a model has to read is not a database cursor.
SEARCH_LIMIT = 50

#: Hard cap on `limit`, whatever the caller asks for.
SEARCH_MAX = 200

# Keep whole comments and an ID cursor: a caller must never mistake a shortened
# review for its complete decision. One oversized comment is returned intact.
COMMENT_TARGET_BYTES = 32 * 1024


async def _search_comments(ctx: ToolContext, repo: str, args: Mapping[str, Any]) -> dict[str, Any]:
    number = args.get("number")
    if isinstance(number, bool) or not isinstance(number, int) or number <= 0:
        raise ToolError("gitea.search: comments need a positive issue or PR number")
    after_id = args.get("after_id")
    if after_id is None:
        after_id = 0
    if isinstance(after_id, bool) or not isinstance(after_id, int) or after_id < 0:
        raise ToolError("gitea.search: after_id must be a nonnegative integer")
    limit = args.get("limit", SEARCH_LIMIT)
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ToolError("gitea.search: comment limit must be a positive integer")
    limit = min(limit, SEARCH_LIMIT)
    since = None
    if args.get("since"):
        try:
            since = datetime.fromisoformat(str(args["since"]))
        except ValueError:
            raise ToolError("gitea.search: comment since must be an ISO timestamp with a timezone") from None
        if since.tzinfo is None:
            raise ToolError("gitea.search: comment since must include a timezone")
    rows = await ctx.require_gitea().list_comments(repo, number, since=since)
    items = sorted((_plain(row) for row in rows), key=lambda row: row["id"])
    items = [item for item in items if item["id"] > after_id]
    page: list[dict[str, Any]] = []
    size = 0
    for item in items[:limit]:
        item = {**item, "body": mask(str(item.get("body") or ""))}
        item_size = len(json.dumps(item, ensure_ascii=False).encode("utf-8"))
        if page and size + item_size > COMMENT_TARGET_BYTES:
            break
        page.append(item)
        size += item_size
    truncated = len(page) < len(items)
    ctx.note(repo=repo, kind="comments", number=number, after_id=after_id, results=len(page))
    return {
        "ok": True,
        "repo": repo,
        "kind": "comments",
        "number": number,
        "after_id": after_id,
        "count": len(page),
        "results": page,
        "truncated": truncated,
        "next_after_id": page[-1]["id"] if truncated else None,
    }


async def gitea_search(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Read one issue/PR by number, or filter a listing (docs/AUTOMATIONS.md §3).

    Deliberately not "search" in Gitea's full-text sense: `recap` and `triage`
    need *which issues carry these labels, in this state, since this time*, and
    that is a filter over a listing. Text search would hand a pod a way to pull
    arbitrary repository content into its context on the strength of a string it
    composed; a label filter cannot.

    `repo` defaults to the attempt's own, and any repo the caller names has to be
    one the client can reach — the token's scope is the boundary, as everywhere
    else in this module.
    """
    client = ctx.require_gitea()
    repo = str(args.get("repo") or ctx.repo or "").strip()
    if not repo:
        raise ToolError("gitea.search needs a repo (and this attempt has none in scope)")
    kind = str(args.get("kind") or "issues").strip().lower()
    if kind not in SEARCH_KINDS:
        raise ToolError(f"gitea.search: kind must be one of {', '.join(SEARCH_KINDS)}, not {kind!r}")
    if kind == "comments":
        return await _search_comments(ctx, repo, args)
    if args.get("after_id") is not None:
        raise ToolError("gitea.search: after_id is only for kind=comments")
    number = args.get("number")
    if number is not None:
        if isinstance(number, bool) or not isinstance(number, int) or number <= 0:
            raise ToolError("gitea.search: number must be a positive integer")
        row = await (client.get_pr(repo, number) if kind == "pulls" else client.get_issue(repo, number))
        ctx.note(repo=repo, kind=kind, number=number, results=1)
        return {
            "ok": True,
            "repo": repo,
            "kind": kind,
            "number": number,
            "count": 1,
            "results": [_plain(row)],
            "truncated": False,
        }
    state = str(args.get("state") or "open").strip().lower()
    if state not in ("open", "closed", "all"):
        raise ToolError("gitea.search: state must be open, closed or all")
    labels = [str(x) for x in (args.get("labels") or []) if str(x).strip()]
    since = str(args.get("since") or "").strip() or None
    try:
        limit = min(int(args.get("limit") or SEARCH_LIMIT), SEARCH_MAX)
    except (TypeError, ValueError):
        raise ToolError("gitea.search: limit must be a number") from None

    if kind == "pulls":
        rows = await client.list_pulls(repo, state=state)
    else:
        rows = await client.list_issues(repo, labels=labels or None, state=state)
    items = [_plain(row) for row in rows]
    if labels and kind == "pulls":
        items = [i for i in items if set(labels) <= set(i.get("labels") or [])]
    if since:
        items = [i for i in items if str(i.get("updated_at") or "") >= since]
    ctx.note(repo=repo, kind=kind, results=len(items))
    return {
        "ok": True,
        "repo": repo,
        "kind": kind,
        "state": state,
        "labels": labels,
        "since": since,
        "count": min(len(items), limit),
        "results": items[:limit],
        "truncated": len(items) > limit,
    }


async def gitea_attach(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Attach a file from the workspace to an issue, and return its URL.

    The `ui` change class is satisfied by `screenshot` evidence, and a UI bug
    filed by the `uitest` pod is read by a human who was not there: without the
    image the issue is a paragraph about something the reader cannot see. So the
    pod photographs the failure and hands the file here, and the URL this
    returns goes in the issue body as `![](url)`.

    Reads are confined to the workspace for the same reason writes are. An
    attachment is *published* — to a repo other people read — so a path that
    escapes the workspace is not a mess, it is exfiltration with a URL.
    """
    raw = str(args.get("path") or "").strip()
    if not raw:
        raise ToolError("gitea.attach needs a path")
    candidate = Path(raw)
    target = candidate if candidate.is_absolute() else ctx.workdir / candidate
    if not ctx.inside_workdir(target):
        raise ToolError(f"forbidden_path: {raw} is outside the workspace, and an attachment is published")
    if not target.is_file():
        raise ToolError(f"gitea.attach: {raw} is not a file in the workspace")
    size = target.stat().st_size
    if size > MAX_ATTACH_BYTES:
        raise ToolError(f"gitea.attach: {raw} is {size} bytes, over the {MAX_ATTACH_BYTES} byte ceiling")
    client = ctx.require_gitea()
    upload = getattr(client, "attach_to_issue", None)
    if upload is None:
        raise ToolError("unavailable: this gitea client cannot upload attachments")
    number = int(args.get("issue") or 0) or _issue_number(ctx)
    url = await upload(ctx.repo, number, target)
    ctx.note(issue=number, bytes=size, url=url)
    return {"ok": True, "issue": number, "url": url, "bytes": size, "markdown": f"![{target.name}]({url})"}


async def ci_status(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    client = ctx.require_gitea()
    sha = (await ctx.git("rev-parse", "HEAD")).out.strip()
    if not sha:
        raise ToolError("ci.status: no HEAD commit in the workspace")
    status = await client.combined_status(ctx.repo, sha)
    state = getattr(status, "state", None) or "unknown"
    contexts = dict(getattr(status, "contexts", {}) or {})
    ctx.note(state=state)
    diagnostics = await client.ci_diagnostics(ctx.repo, sha)
    return {"ok": True, "sha": sha, "state": state, "contexts": contexts, "diagnostics": diagnostics}


async def ci_logs(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    sha = (await ctx.git("rev-parse", "HEAD")).out.strip()
    if not sha:
        raise ToolError("ci.logs: no HEAD commit in the workspace")
    job_id = int(args.get("job_id") or 0)
    if job_id <= 0:
        raise ToolError("ci.logs: positive job_id required")
    excerpt = await ctx.require_gitea().job_log(ctx.repo, job_id, sha=sha)
    return {"ok": True, "sha": sha, "job_id": job_id, "log_excerpt": excerpt}


HANDLERS = {
    "gitea.comment": gitea_comment,
    "gitea.label": gitea_label,
    "gitea.pr.open": gitea_pr_open,
    "gitea.pr.close": gitea_pr_close,
    "gitea.issue.create": gitea_issue_create,
    "gitea.issue.resolve": gitea_issue_resolve,
    "gitea.search": gitea_search,
    "gitea.attach": gitea_attach,
    "ci.status": ci_status,
    "ci.logs": ci_logs,
}

__all__ = [
    "AGENT_LABEL",
    "HANDLERS",
    "MAX_ATTACH_BYTES",
    "MIN_OVERRIDE_REASON_CHARS",
    "SEARCH_KINDS",
    "SEARCH_LIMIT",
    "SEARCH_MAX",
    "create_child_issue",
]
