"""Durable completion of an issue without manufacturing another code change."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from fleet.model import Attempt, EventKind, Outcome, Run, State
from fleet.store import Store

#: The stamp every PR the fleet opens carries in its body (`Reconcile._open_pr`
#: writes it) and the run id it names. A PR is the fleet's only when it carries
#: this stamp: a human PR that merely references an issue is never the fleet's
#: to continue or supersede.
FLEET_PR_MARKER = "<!-- fleet:run="
FLEET_RUN_ID_RE = re.compile(r"<!--\s*fleet:run=([0-9a-f]{4})\s*-->")

#: Verbs that name an issue as this PR's subject. `refs:` is what `strip_closes`
#: writes; `fixes`/`closes`/`resolves` are what a human PR still carries.
_REF_VERBS = r"(?:refs?|fix(?:es|ed)?|clos(?:es|ed)|resolv(?:es|ed)?)"
_PR_NUMBER_RE = re.compile(r"#(\d+)\b")


def fleet_run_id(text: str | None) -> str | None:
    """The run id stamped in a fleet PR body, or None when the body is not ours."""
    match = FLEET_RUN_ID_RE.search(text or "")
    return match.group(1) if match else None


def _issue_ref_pattern(issue: int, repo: str, *, verbs: bool) -> str:
    """A local `#N` or same-repo `owner/repo#N`, never `#N0` and never `other/repo#N`."""
    n = int(issue)
    if verbs:
        return rf"(?<![\w/]){_REF_VERBS}\s*:?\s*(?:{re.escape(repo)})?#{n}\b"
    qualified = rf"(?<![\w/]){re.escape(repo)}#{n}\b"
    bare = rf"(?<![\w/])#{n}\b"
    return rf"(?:{qualified}|{bare})"


#: One issue token in a reference list: `#12` or `owner/repo#12`.
_REF_TOKEN = r"(?:[\w.-]+/[\w.-]+)?#\d+"
#: A verb followed by a *list* of issue tokens: `refs #1, #2 and owner/repo#3`.
#: Bundle PRs write exactly this (corner#2657: `refs #842, #2461, #212, #2498`),
#: and matching only the first token left every later issue unresolvable.
_REF_LIST_RE = re.compile(
    rf"(?<![\w/]){_REF_VERBS}\s*:?\s*({_REF_TOKEN}(?:\s*(?:,|&|\band\b)?\s*{_REF_TOKEN})*)",
    re.IGNORECASE,
)
_TOKEN_RE = re.compile(r"(?:([\w.-]+/[\w.-]+))?#(\d+)")
#: A one-line parenthetical, dropped from a second reading so an aside inside a
#: list (`#2498 (#2509), #2347`) does not end the list early.
_PAREN_RE = re.compile(r"\([^()\n]*\)")


def referenced_issues(text: str | None, *, repo: str) -> set[int]:
    """Every same-repo issue a verb (`refs`, `fixes`, `closes`, `resolves`) names in `text`.

    A verb covers the whole list that follows it. Foreign `other/repo#N`
    tokens are skipped, and numbers compare exactly, so `#120` is not `#12`.
    """
    raw = text or ""
    found: set[int] = set()
    for variant in (raw, _PAREN_RE.sub("", raw)):
        for match in _REF_LIST_RE.finditer(variant):
            for token in _TOKEN_RE.finditer(match.group(1)):
                owner = token.group(1)
                if owner and owner.lower() != repo.lower():
                    continue
                found.add(int(token.group(2)))
    return found


def verb_prefixed_issue_ref(text: str | None, issue: int, *, repo: str) -> bool:
    """True when `text` has `refs #N`, `refs: #N`, `refs owner/repo#N`, or a close-verb equivalent.

    `refs #1, #N` counts too: a verb names every issue in the list after it.
    """
    if re.search(_issue_ref_pattern(issue, repo, verbs=True), text or "", re.I) is not None:
        return True
    return int(issue) in referenced_issues(text, repo=repo)


def commits_reference_issue(messages: Sequence[str], issue: int, *, repo: str) -> bool:
    """Whether any merged commit message names `issue` with a verb (`refs #N`, `fixes #N`)."""
    return any(verb_prefixed_issue_ref(message, issue, repo=repo) for message in messages)


def issue_mentioned(text: str | None, issue: int, *, repo: str) -> bool:
    """True when `text` names this issue, including a bare `#N` in fleet prose."""
    return re.search(_issue_ref_pattern(issue, repo, verbs=False), text or "") is not None


def pr_text_supports_resolution(
    title: str | None,
    body: str | None,
    issue: int,
    *,
    repo: str,
    fleet: bool,
) -> bool:
    """Whether the PR's own text is enough to treat it as the resolution of `issue`.

    Verb-prefixed body references always count. A fleet-stamped PR may also
    name the issue in prose (`Both #2307 and #2308 are resolved by this merge`).
    Title references are a fallback, not the gate.
    """
    if verb_prefixed_issue_ref(body, issue, repo=repo):
        return True
    if fleet and issue_mentioned(body, issue, repo=repo):
        return True
    if verb_prefixed_issue_ref(title, issue, repo=repo):
        return True
    return bool(fleet and issue_mentioned(title, issue, repo=repo))


def _mentions_pr(text: str | None, number: int) -> bool:
    want = int(number)
    return any(int(match.group(1)) == want for match in _PR_NUMBER_RE.finditer(text or ""))


def _comment_body(comment: Any) -> str:
    body = getattr(comment, "body", None)
    if body is None and isinstance(comment, dict):
        body = comment.get("body")
    return str(body or "")


async def _prs_opened_by_run(store: Store, run: Run) -> set[int]:
    """PR numbers this run published, from push events and `gitea.pr.open`."""
    found: set[int] = set()
    for attempt in await store.list_attempts(run_id=run.id):
        events = await store.list_events(
            attempt.id, kind=[EventKind.PUSH, EventKind.TOOL_CALL], limit=500
        )
        for event in events:
            payload = event.payload
            if event.kind == EventKind.PUSH:
                raw = payload.get("pr")
            elif payload.get("tool") == "gitea.pr.open":
                raw = payload.get("pr") if payload.get("pr") is not None else payload.get("number")
            else:
                continue
            if isinstance(raw, int) and not isinstance(raw, bool) and raw > 0:
                found.add(raw)
    return found


async def _issue_runs_support_pr(store: Store, client: Any, repo: str, issue: int, merged_pr: int) -> bool:
    """True when a run for this issue opened `merged_pr`, or had its PR superseded by it."""
    get_pr = getattr(client, "get_pr", None)
    list_comments = getattr(client, "list_comments", None)
    for run in await store.list_runs_for_issue(repo, issue):
        opened = await _prs_opened_by_run(store, run)
        if merged_pr in opened:
            return True
        if get_pr is None:
            continue
        for number in opened:
            try:
                other = await get_pr(repo, number)
            except Exception:
                continue
            if other is None or getattr(other, "merged", False) or getattr(other, "state", "") != "closed":
                continue
            if list_comments is None:
                continue
            try:
                comments = await list_comments(repo, number)
            except Exception:
                continue
            if any(_mentions_pr(_comment_body(comment), merged_pr) for comment in comments):
                return True
    return False


async def merged_pr_resolves_issue(
    *,
    store: Store,
    client: Any,
    run: Run,
    pr: Any,
    issue: int,
    commit_messages: Sequence[str] = (),
) -> bool:
    """Whether merged PR `pr` is the resolution of this run's issue.

    Priority: the run that opened the PR, then supersession of this issue's
    own PR, then the PR's text, then the messages of the commits it merged
    (the sentinel writes `refs #N` there, never a closing keyword). The pod
    can only name this run's issue, so a looser body match does not close
    anyone else's ticket.
    """
    body = getattr(pr, "body", None) or ""
    title = getattr(pr, "title", None) or ""
    number = getattr(pr, "number", None)
    if not isinstance(number, int) or isinstance(number, bool) or number <= 0:
        return False
    opener_id = fleet_run_id(body)
    if opener_id:
        opener = await store.get_run(opener_id)
        if opener is not None and opener.repo == run.repo and opener.issue == issue:
            return True
    if await _issue_runs_support_pr(store, client, run.repo, issue, number):
        return True
    if pr_text_supports_resolution(title, body, issue, repo=run.repo, fleet=opener_id is not None):
        return True
    return commits_reference_issue(commit_messages, issue, repo=run.repo)


async def complete_issue_run(store: Store, run: Run, attempt: Attempt, reason: str) -> None:
    """Record issue completion without claiming a new PR, merge or model credit."""
    async with store.transaction():
        current = await store.get_attempt(attempt.id)
        if current is not None and current.state is State.DONE:
            return
        await store.add_event(attempt.id, "issue.resolved", {"repo": run.repo, "issue": run.issue, "reason": reason})
        await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE, reason=reason)
        await store.set_run_state(run.id, State.DONE)
