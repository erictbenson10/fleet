"""Gitea API adapter for the fleet control plane.

Provides :class:`GiteaClient` (async, ``httpx``-backed, talks to the Gitea v1
REST API) and :class:`FakeGitea` (in-memory, same async surface) for tests.

The models in this module are *fleet's* shapes, not Gitea's wire shapes: Gitea
returns labels as objects, users as objects, and a PR's branch/sha nested under
``head``. The ``_*_from_api`` helpers do that translation in one place.
"""

from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import json
import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
from pydantic import BaseModel, Field

log = logging.getLogger("fleet.gitea")

#: Number of retries (in addition to the initial attempt) for idempotent GETs.
_RETRIES = 3
#: Backoff before retry 1, 2, 3.
_BACKOFFS = (0.5, 1.0, 2.0)
#: Page size used by every paginating list call.
_PAGE_LIMIT = 50
#: Fail closed instead of retaining an unbounded response from a broken server.
_MAX_PAGES = 1000
_MAX_ITEMS = 50_000

#: Default number of Actions runs one `list_action_runs` call asks for. One
#: page, because the caller wants "what changed since the last poll", not
#: the repo's whole 484-run history.
_ACTION_RUN_LIMIT = 50


class GiteaError(Exception):
    """Raised when the Gitea API returns a non-2xx response.

    Carries the HTTP ``status`` and a ``message``. The API token is never
    included in the message and is never logged.
    """

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Gitea {status}: {message}")
        self.status = status
        self.message = message


MAX_ATTACHMENT_BYTES = 20 * 1024 * 1024


class Attachment(BaseModel):
    """Issue asset metadata; download by UUID through the configured Gitea host."""

    id: int
    uuid: str
    name: str
    size: int = 0
    browser_download_url: str = ""


class Issue(BaseModel):
    """A Gitea issue."""

    number: int
    title: str
    body: str
    labels: list[str]
    state: str
    comments: int
    updated_at: str
    assets: list[Attachment] = Field(default_factory=list)

    #: ISO-8601, as Gitea returns it. Defaulted so every existing construction
    #: site keeps working; triage sorts its batch oldest-first on this.
    created_at: str = ""
    #: The login that filed it. Shown in a triage batch so a human can see at a
    #: glance which producer left an issue unlabelled.
    user: str = ""
    #: Gitea returns pull requests from `/issues` unless the caller filters
    #: them out. An originator that proposes work for issues must know.
    is_pull: bool = False


class Comment(BaseModel):
    """A comment on a Gitea issue or PR."""

    id: int
    body: str
    user: str
    created_at: str
    #: The issue (or PR — Gitea numbers them together) this comment is on. Set
    #: from `issue_url` on the repo-wide listing; 0 when the caller already
    #: knew the number because it asked for one issue.
    issue: int = 0


class PullRequest(BaseModel):
    """A Gitea pull request.

    ``merge_base`` is the commit the head and the base share *now*. It is the
    only cheap way to ask "does this branch already contain the current base
    head?": when it equals the base branch's tip the PR is up to date, and when
    it lags, merging squashes a branch that was never tested against what is on
    master. Gitea omits it on some payloads (an older server, a PR listing), so
    it is ``""`` rather than absent.
    """

    number: int
    title: str
    body: str
    head_branch: str
    head_sha: str
    base_branch: str = ""
    #: Tip of the base branch as the PR payload reports it (``base.sha``). The
    #: diff read re-checks it on both sides of the files listing, because a
    #: base that moves mid-read means a different diff than the one read.
    base_sha: str = ""
    #: The PR's own count of changed files, from the same payload. The diff
    #: read is only authoritative when the files it lists match this number.
    changed_files: int = 0
    merge_base: str = ""
    state: str
    merged: bool
    html_url: str
    #: ISO-8601 merge time; empty when the PR is not merged.
    merged_at: str = ""
    merge_commit_sha: str = ""
    #: Login of the PR's author.
    user: str = ""
    #: Gitea's own verdict that the head and base do not conflict. `True` when
    #: the payload omits it (an older server, a PR listing) — a server that
    #: says "cannot be merged" is the only one this fleet ever acts on.
    mergeable: bool = True


class CIStatus(BaseModel):
    """Combined CI status for a commit.

    ``state`` is one of ``success | pending | failure | error | unknown``.
    ``contexts`` maps a status context name to its raw Gitea state (``skipped``
    is preserved here and only folded into ``success`` when reducing).
    """

    state: str
    contexts: dict[str, str]
    checks: list[dict[str, Any]] = Field(default_factory=list)


class ActionRun(BaseModel):
    """One Gitea Actions workflow run, in fleet's shape.

    Gitea does not return a workflow *name* on a run — it returns ``path``,
    ``"<file>@<ref>"`` (e.g. ``ci.yml@refs/heads/master``). ``workflow`` is the
    file's stem and ``branch`` is the ref, because ``head_branch`` is absent
    (JSON ``omitempty``) on pull-request runs — verified against
    ``git.example.internal`` 2026-09-04, where every ``refs/pull/N/head`` run
    came back with no ``head_branch`` key at all.
    """

    id: int
    run_number: int
    workflow: str
    branch: str | None
    event: str
    head_sha: str
    actor: str
    title: str
    status: str
    conclusion: str
    started_at: str | None
    completed_at: str | None
    html_url: str


class ActionJob(BaseModel):
    """One job inside an :class:`ActionRun`."""

    id: int
    run_id: int
    name: str
    status: str
    conclusion: str
    started_at: str | None
    completed_at: str | None
    html_url: str


def _login(user: Any) -> str:
    """The `login` out of a Gitea user object; `""` when there is not one."""
    return str(user.get("login") or "") if isinstance(user, dict) else ""


def _api_ts(raw: str | None) -> datetime | None:
    """An RFC-3339 timestamp from the API (or a fixture) as an aware datetime."""
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _rfc3339(when: datetime) -> str:
    """Gitea's `since` wants RFC3339; a naive datetime is read as UTC."""
    aware = when if when.tzinfo is not None else when.replace(tzinfo=UTC)
    return aware.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _normalize_title(title: str) -> str:
    """Lowercase, strip punctuation, and collapse whitespace in a title."""
    t = title.lower()
    t = re.sub(r"[^\w\s]", " ", t)
    t = t.replace("_", " ")
    return re.sub(r"\s+", " ", t).strip()


def _reduce_state(contexts: dict[str, str]) -> str:
    """Reduce per-context states to a single combined state.

    ``skipped`` counts as success; any failure/error wins; otherwise any
    pending wins; all success/skipped is success; no contexts at all is
    ``unknown``.
    """
    states = list(contexts.values())
    if not states:
        return "unknown"
    if "failure" in states:
        return "failure"
    if "error" in states:
        return "error"
    if any(s == "pending" for s in states):
        return "pending"
    if all(s in ("success", "skipped") for s in states):
        return "success"
    return "unknown"


def _stable_label_color(name: str) -> str:
    """A deterministic Gitea label colour (`#less` hex) for a label fleet creates.

    Derived from the name so a label deleted and re-created looks like the same
    label on every repo and every startup.
    """
    digest = hashlib.sha256(name.encode("utf-8")).digest()
    return f"{digest[0]:02x}{digest[1]:02x}{digest[2]:02x}"


def reduce_for_gating(
    contexts: dict[str, str], required: list[str] | None, skipped: set[str] | None = None
) -> CIStatus:
    """The combined state a gate should act on (cornerstone/fleet#111).

    `required`, when given, is the closed set of contexts the repo waits on:
    the state is reduced over them only, and a context outside the set — even a
    failing one — cannot hold the gate. When it is None, `skipped` — the
    context names the Actions run reports as skipped — is excluded instead,
    because a job Gitea skipped keeps its commit status at `pending` forever
    and is not a job it still owes. Either narrowing can only *remove*
    contexts from the reduction, never invent a green that was not reported.
    """
    if required is not None:
        kept = {c: contexts.get(c, "unknown") for c in required}
    elif skipped:
        kept = {c: s for c, s in contexts.items() if c not in skipped}
    else:
        kept = dict(contexts)
    return CIStatus(state=_reduce_state(kept), contexts=kept)


def _label_names(raw: Any) -> list[str]:
    """Extract label names from Gitea's label objects (or plain strings)."""
    names: list[str] = []
    for item in raw or []:
        if isinstance(item, dict):
            name = item.get("name")
            if name:
                names.append(str(name))
        elif item:
            names.append(str(item))
    return names


def _issue_from_api(data: dict[str, Any]) -> Issue:
    """Build an :class:`Issue` from a Gitea issue payload."""
    user = data.get("user") or {}
    login = user.get("login") if isinstance(user, dict) else str(user)
    return Issue(
        number=int(data["number"]),
        title=data.get("title") or "",
        body=data.get("body") or "",
        labels=_label_names(data.get("labels")),
        state=data.get("state") or "open",
        comments=int(data.get("comments") or 0),
        updated_at=data.get("updated_at") or "",
        assets=data.get("assets") or [],
        created_at=data.get("created_at") or "",
        user=login or "",
        is_pull=bool(data.get("pull_request")),
    )


#: The trailing number of a comment's `issue_url`
#: (`.../repos/o/r/issues/123`) — the only place the repo-wide comment listing
#: says which issue a comment is on.
_ISSUE_URL_RE = re.compile(r"/issues/(\d+)\s*$")


def _comment_from_api(data: dict[str, Any], *, issue: int = 0) -> Comment:
    """Build a :class:`Comment` from a Gitea comment payload."""
    user = data.get("user") or {}
    login = user.get("login") if isinstance(user, dict) else str(user)
    number = issue
    if not number:
        match = _ISSUE_URL_RE.search(str(data.get("issue_url") or ""))
        number = int(match.group(1)) if match else 0
    return Comment(
        id=int(data["id"]),
        body=data.get("body") or "",
        user=login or "",
        created_at=data.get("created_at") or "",
        issue=number,
    )


def _pr_from_api(data: dict[str, Any]) -> PullRequest:
    """Build a :class:`PullRequest` from a Gitea pull payload."""
    head = data.get("head") or {}
    if not isinstance(head, dict):
        head = {}
    base = data.get("base") or {}
    if not isinstance(base, dict):
        base = {}
    # The pulls *list* endpoint can leave `mergeable` null, the way it leaves
    # `merged` null (see below) — an absent or null value means "no verdict",
    # and only an explicit `false` is the "cannot be merged" the sweep acts on.
    mergeable = data.get("mergeable")
    return PullRequest(
        number=int(data["number"]),
        title=data.get("title") or "",
        body=data.get("body") or "",
        head_branch=head.get("ref") or data.get("head_branch") or "",
        head_sha=head.get("sha") or data.get("head_sha") or "",
        base_branch=base.get("ref") or data.get("base_branch") or "",
        base_sha=base.get("sha") or data.get("base_sha") or "",
        changed_files=int(data.get("changed_files") or 0),
        merge_base=data.get("merge_base") or "",
        state=data.get("state") or "open",
        # The pulls *list* endpoint leaves `merged` null on some Gitea versions
        # and fills only `merged_at`; either one means the PR merged.
        merged=bool(data.get("merged")) or bool(data.get("merged_at")),
        html_url=data.get("html_url") or "",
        merged_at=data.get("merged_at") or "",
        merge_commit_sha=data.get("merge_commit_sha") or "",
        user=_login(data.get("user")),
        mergeable=True if mergeable is None else bool(mergeable),
    )


@dataclass(frozen=True)
class PRDiff:
    """A fully validated read of one PR's current merge diff (#342).

    ``files`` is every file the diff touches — both sides of a rename —
    deduplicated and sorted. The read that produced it was taken against the
    head and base recorded here, re-checked on both sides of the files
    listing, and its file count matched the PR's own metadata, so a caller
    holding a ``PRDiff`` holds the diff that PR *has*, not a fragment of one.
    """

    number: int
    head_sha: str
    base_sha: str
    files: tuple[str, ...]


@dataclass(frozen=True)
class ComparedCommit:
    """One commit, as the single-commit and comparison reads return it.

    Line counts are commit-granular (`stats`): this Gitea reports no per-file
    additions/deletions, only the touched names. Authorship is the *git*
    author under `commit.author` — the top-level `author` is a forge User (or
    null) and never carries it. A commit whose parents did not parse reads as
    `()` and is therefore never mistaken for a single-parent agent commit by
    the authorship walk.
    """

    sha: str
    author_name: str
    author_email: str
    parents: tuple[str, ...]
    message: str
    additions: int
    deletions: int
    files: tuple[str, ...]

    @property
    def lines(self) -> int:
        return self.additions + self.deletions


@dataclass(frozen=True)
class CompareResult:
    """`base...head`: the commit walk between them, each with its stats.

    The comparison carries no net file list on this Gitea — only the commits —
    so the walk is what the park-churn sweep attributes: agent-authored
    single-parent commits are the attempt working, everything else is the base
    moving.
    """

    base: str
    head: str
    commits: tuple[ComparedCommit, ...]


def _count(value: Any) -> int:
    try:
        return max(int(value or 0), 0)
    except (TypeError, ValueError):
        return 0


def _compared_commit(item: dict[str, Any]) -> ComparedCommit | None:
    """Coerce one commit object; shaless entries are dropped (`None`)."""
    if not isinstance(item, dict):
        return None
    sha = item.get("sha") or item.get("id") or ""
    if not sha:
        return None
    nested = item.get("commit") or {}
    if not isinstance(nested, dict):
        nested = {}
    author = nested.get("author") or {}
    if not isinstance(author, dict):
        author = {}
    parents = tuple(
        parent.get("sha") or parent.get("id") or ""
        for parent in (item.get("parents") or [])
        if isinstance(parent, dict)
    )
    parents = tuple(p for p in parents if p)
    stats = item.get("stats") or {}
    if not isinstance(stats, dict):
        stats = {}
    files = tuple(
        entry.get("filename") or ""
        for entry in (item.get("files") or [])
        if isinstance(entry, dict)
    )
    files = tuple(name for name in files if name)
    return ComparedCommit(
        sha=sha,
        author_name=author.get("name") or "",
        author_email=author.get("email") or "",
        parents=parents,
        message=item.get("message") or nested.get("message") or "",
        additions=_count(stats.get("additions")),
        deletions=_count(stats.get("deletions")),
        files=files,
    )


def _compared_commits(items: list[dict[str, Any]]) -> list[ComparedCommit]:
    """Coerce a comparison `commits` listing; shaless entries are dropped."""
    out: list[ComparedCommit] = []
    for item in items or []:
        commit = _compared_commit(item) if isinstance(item, dict) else None
        if commit is not None:
            out.append(commit)
    return out


def validate_pr_diff(
    *,
    number: int,
    head_sha: str,
    base_sha: str,
    changed_files: int,
    items: list[dict[str, Any]],
    after_head_sha: str,
    after_base_sha: str,
) -> PRDiff:
    """Expand a fully read PR files listing into its changed paths, failing closed.

    This is the single place the fail-closed rules for a PR diff read live, so
    the real client and the test fake cannot drift (#342):

    * every identity must be present — the API parser defaults a missing
      ``head.sha``/``base.sha`` to an empty string, and equal blanks are not an
      unchanged PR, they are an uncertified one;
    * the PR must not have moved while the read was in flight — a new head or
      base means the listing describes a different diff than the one that
      would land;
    * the number of files read must equal the PR's own ``changed_files``
      metadata — Gitea computes both, and a disagreement is a stale or partial
      read, not a small diff. Metadata of zero on a non-empty listing is the
      same disagreement;
    * every entry must name a file — an entry without a ``filename`` is
      malformed, and the read fails rather than contributing nothing.

    A rename contributes both sides: the old path is the file the change
    rewrote, so a risk class anchored on it has to see it. Nothing here may
    return an empty file list for a read that was not completely
    authoritative — the empty diff is only ever the one that read cleanly
    *as* empty.
    """
    if not (head_sha and base_sha and after_head_sha and after_base_sha):
        raise GiteaError(
            502,
            f"PR #{number} identity is missing (head {head_sha!r}, base {base_sha!r}, "
            f"after head {after_head_sha!r}, after base {after_base_sha!r}); "
            "a diff read cannot be certified without it",
        )
    if (after_head_sha, after_base_sha) != (head_sha, base_sha):
        raise GiteaError(
            502,
            f"PR #{number} moved while its diff was being read "
            f"(head {head_sha[:12]} -> {after_head_sha[:12]}, base {base_sha[:12]} -> {after_base_sha[:12]})",
        )
    if len(items) != changed_files:
        raise GiteaError(
            502,
            f"PR #{number} reports {changed_files} changed files but its diff lists {len(items)}; "
            "the read is not authoritative",
        )
    paths: set[str] = set()
    for item in items:
        filename = item.get("filename")
        if not isinstance(filename, str) or not filename:
            raise GiteaError(502, f"PR #{number} diff entry is missing its filename: {item!r}")
        paths.add(filename)
        previous = item.get("previous_filename")
        if isinstance(previous, str) and previous:
            paths.add(previous)
    return PRDiff(number=number, head_sha=head_sha, base_sha=base_sha, files=tuple(sorted(paths)))


def _run_ref(path: str) -> str:
    """The ref half of a run's ``path`` (``ci.yml@refs/heads/master`` -> ``refs/heads/master``)."""
    return path.split("@", 1)[1] if "@" in path else ""


def _run_workflow(path: str) -> str:
    """The workflow half of a run's ``path``, without its extension (``ci.yml@...`` -> ``ci``)."""
    file = path.split("@", 1)[0]
    for ext in (".yml", ".yaml"):
        if file.endswith(ext):
            return file[: -len(ext)]
    return file


def _run_branch(data: dict[str, Any]) -> str | None:
    """The branch a run is on, or ``None`` when it is not a branch run.

    ``head_branch`` is the obvious field and is the one Gitea *omits* for
    pull-request runs, so the ref in ``path`` is read first: ``refs/heads/x``
    is branch ``x`` and ``refs/pull/N/head`` is no branch at all.
    """
    ref = _run_ref(str(data.get("path") or ""))
    if ref.startswith("refs/heads/"):
        return ref[len("refs/heads/") :] or None
    if ref.startswith("refs/pull/"):
        return None
    return str(data.get("head_branch") or "") or None


def _parse_ts(value: str | None) -> datetime | None:
    """Parse one of Gitea's ISO-8601 timestamps, or ``None`` if it is unusable.

    The Actions API mixes offsets (``2026-09-04T21:59:06-07:00`` on a run) and
    ``Z`` (``2026-09-05T04:59:05Z`` on a job); both are returned tz-aware.
    """
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _run_is_newer_than(run: ActionRun, since: datetime) -> bool:
    """Whether a run finished (or, failing that, started) after `since`.

    A run with neither timestamp is *kept*: dropping a run because Gitea did
    not tell us when it happened would silently lose failures.
    """
    when = _parse_ts(run.completed_at) or _parse_ts(run.started_at)
    return when is None or when > since


def _action_run_from_api(data: dict[str, Any]) -> ActionRun:
    """Translate one ``workflow_runs[]`` entry into fleet's :class:`ActionRun`."""
    path = str(data.get("path") or "")
    actor = data.get("actor") or data.get("trigger_actor") or {}
    return ActionRun(
        id=int(data.get("id") or 0),
        run_number=int(data.get("run_number") or 0),
        workflow=_run_workflow(path),
        branch=_run_branch(data),
        event=str(data.get("event") or ""),
        head_sha=str(data.get("head_sha") or ""),
        actor=str(actor.get("login") or actor.get("username") or ""),
        title=str(data.get("display_title") or ""),
        status=str(data.get("status") or ""),
        conclusion=str(data.get("conclusion") or ""),
        started_at=data.get("started_at"),
        completed_at=data.get("completed_at"),
        html_url=str(data.get("html_url") or ""),
    )


def _action_job_from_api(data: dict[str, Any]) -> ActionJob:
    """Translate one ``jobs[]`` entry into fleet's :class:`ActionJob`."""
    return ActionJob(
        id=int(data.get("id") or 0),
        run_id=int(data.get("run_id") or 0),
        name=str(data.get("name") or ""),
        status=str(data.get("status") or ""),
        conclusion=str(data.get("conclusion") or ""),
        started_at=data.get("started_at"),
        completed_at=data.get("completed_at"),
        html_url=str(data.get("html_url") or ""),
    )


class GiteaClient:
    """Async client for the Gitea v1 REST API.

    Only idempotent GETs are retried; writes are issued exactly once so a
    transport error never risks a duplicate comment, PR, or merge.
    """

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout: float = 20.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._timeout = timeout
        self._client = client or httpx.AsyncClient(timeout=timeout)
        self._owns_client = client is None
        self._label_cache: dict[str, dict[str, int]] = {}

    def with_token(self, token: str) -> GiteaClient:
        """The same Gitea, spoken to as whoever owns `token`.

        Fleet needs two identities on one server: the bot that authors the PR
        and the reviewer that approves it (Gitea refuses a self-approval, and
        corner's approvals whitelist names only the reviewer). The clone shares
        this instance's HTTP connection pool but never its token, and does not
        own the pool, so closing it leaves the original usable.
        """
        if not token.strip():
            raise ValueError("token must be nonempty")
        return GiteaClient(self._base_url, token, timeout=self._timeout, client=self._client)

    # -- plumbing -----------------------------------------------------------

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        retry: bool = False,
    ) -> httpx.Response:
        """Perform one HTTP request, retrying idempotent GETs on transport errors."""
        url = f"{self._base_url}/api/v1{path}"
        # Built per-request so an injected client never retains the token.
        headers = {"Authorization": f"token {self._token}", "Accept": "application/json"}

        for attempt in range(_RETRIES + 1):
            try:
                return await self._client.request(
                    method,
                    url,
                    headers=headers,
                    params=params,
                    json=json_body,
                )
            except httpx.TransportError:
                if not retry or attempt >= _RETRIES:
                    raise
                await asyncio.sleep(_BACKOFFS[attempt])
        raise AssertionError("unreachable")  # pragma: no cover

    @staticmethod
    def _error_text(resp: httpx.Response) -> str:
        """Best-effort human message from an error response (never the token)."""
        try:
            payload = resp.json()
        except ValueError:
            return resp.text.strip()[:500]
        if isinstance(payload, dict):
            for key in ("message", "error", "errors"):
                if payload.get(key):
                    return str(payload[key])[:500]
        return str(payload)[:500]

    def _check(self, resp: httpx.Response) -> httpx.Response:
        """Raise :class:`GiteaError` on a non-2xx response."""
        if resp.status_code >= 400:
            raise GiteaError(resp.status_code, self._error_text(resp))
        return resp

    async def _get(self, path: str, *, params: dict[str, Any] | None = None) -> httpx.Response:
        return self._check(await self._request("GET", path, params=params, retry=True))

    async def _post(
        self, path: str, *, params: dict[str, Any] | None = None, json_body: dict[str, Any] | None = None
    ) -> httpx.Response:
        return self._check(await self._request("POST", path, params=params, json_body=json_body))

    async def _patch(self, path: str, *, json_body: dict[str, Any] | None = None) -> httpx.Response:
        return self._check(await self._request("PATCH", path, json_body=json_body))

    async def _delete(self, path: str) -> httpx.Response:
        return self._check(await self._request("DELETE", path))

    async def _paginate(self, path: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        """Read a bounded listing, respecting server totals and smaller page caps.

        Some Gitea endpoints ignore pagination and return the entire collection.
        A short-page-only loop then fetches the same comments forever. Totals
        terminate those responses; identity deduplication and hard limits guard
        against missing/broken metadata without returning an incomplete listing.
        """
        out: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        for page in range(1, _MAX_PAGES + 1):
            resp = await self._get(path, params={**params, "limit": _PAGE_LIMIT, "page": page})
            batch = resp.json()
            if batch is None:
                batch = []
            if not isinstance(batch, list) or any(not isinstance(item, dict) for item in batch):
                raise GiteaError(502, f"invalid list response for {path}")
            try:
                total = int(resp.headers["X-Total-Count"])
            except (KeyError, ValueError):
                total = -1
            if not batch:
                if total > len(out) or "next" in resp.links:
                    raise GiteaError(502, f"pagination ended before all items were read for {path}")
                return out

            previous_count = len(out)
            for item in batch:
                if item.get("id") is not None:
                    key = ("id", str(item["id"]))
                elif item.get("number") is not None:
                    key = ("number", str(item["number"]))
                else:
                    key = ("content", hashlib.sha256(json.dumps(item, sort_keys=True).encode()).hexdigest())
                if key not in seen:
                    if len(out) >= _MAX_ITEMS:
                        raise GiteaError(502, f"pagination exceeded {_MAX_ITEMS} items for {path}")
                    seen.add(key)
                    out.append(item)
            if len(out) == previous_count:
                raise GiteaError(502, f"pagination made no progress at page {page} for {path}")
            if total >= 0:
                if len(out) >= total:
                    return out
                # A server-side cap can make a non-final page shorter than our limit.
                continue
            if "next" in resp.links:
                # Use our own path and increasing page; never forward credentials
                # to a URL supplied by a Link header.
                continue
            if resp.links or len(batch) < _PAGE_LIMIT:
                return out
        raise GiteaError(502, f"pagination exceeded {_MAX_PAGES} pages for {path}")

    # -- issues -------------------------------------------------------------

    async def list_issues(
        self,
        repo: str,
        *,
        labels: list[str] | None = None,
        state: str = "open",
        since: str | None = None,
    ) -> list[Issue]:
        """List issues (not pull requests) for a repo, paginating until a short page.

        `since` is Gitea's RFC-3339 *updated-since* filter. It is what makes
        `state="all"` affordable on a repo with a thousand closed issues, which
        is what a window query ("opened yesterday") needs; the caller still
        filters on `created_at`, because updated-since is a superset of it.
        """
        params: dict[str, Any] = {"state": state, "type": "issues"}
        if labels:
            params["labels"] = ",".join(labels)
        if since:
            params["since"] = since
        return [_issue_from_api(item) for item in await self._paginate(f"/repos/{repo}/issues", params)]

    async def list_pulls(self, repo: str, *, state: str = "open", limit: int = 0) -> list[PullRequest]:
        """List pull requests for a repo (`gitea.search kind=pulls`).

        Gitea keeps issues and PRs on different endpoints: `/issues` with
        `type=issues` deliberately excludes PRs, so a report pod asking "what
        merged today" has to come here.

        There is no "merged since" filter, so a caller wanting a window takes a
        bounded page — newest activity first — and filters on `merged_at`
        itself. `limit` (0 = every page) is the guard against a busy repo: the
        recap reads `closed` PRs every morning, and on corner that listing does
        not stop growing.
        """
        params: dict[str, Any] = {"state": state}
        if limit:
            params["sort"] = "recentupdate"
        raw = await self._paginate(f"/repos/{repo}/pulls", params)
        pulls = [_pr_from_api(item) for item in raw]
        return pulls[:limit] if limit else pulls

    async def get_issue(self, repo: str, number: int) -> Issue:
        """Fetch a single issue by number."""
        resp = await self._get(f"/repos/{repo}/issues/{number}")
        return _issue_from_api(resp.json())

    async def download_attachment(self, asset: Attachment, *, max_bytes: int = MAX_ATTACHMENT_BYTES) -> bytes:
        """Fetch an issue asset on the host, without giving pods a credential.

        Public browser URLs may be unreachable from the fleet VLAN. Only the
        validated UUID is used, so neither an asset URL nor a redirect can send
        the host credential to another origin. Bound the actual streamed body,
        not just Gitea's advertised size.
        """
        if not re.fullmatch(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", asset.uuid):
            raise GiteaError(400, "invalid attachment UUID")
        if asset.size > max_bytes:
            raise GiteaError(413, "attachment exceeds byte limit")
        url = f"{self._base_url}/attachments/{asset.uuid}"
        headers = {"Authorization": f"token {self._token}", "Accept": "application/octet-stream"}
        async with asyncio.timeout(self._timeout):
            async with self._client.stream("GET", url, headers=headers, follow_redirects=False) as resp:
                if resp.status_code != 200:
                    raise GiteaError(resp.status_code, "attachment download failed")
                if "text/html" in resp.headers.get("content-type", "").lower():
                    raise GiteaError(502, "attachment returned HTML instead of file bytes")
                body = bytearray()
                async for chunk in resp.aiter_bytes():
                    if len(body) + len(chunk) > max_bytes:
                        raise GiteaError(413, "attachment exceeds byte limit")
                    body.extend(chunk)
                if not body:
                    raise GiteaError(502, "attachment download was empty")
                return bytes(body)

    async def list_comments(self, repo: str, number: int, *, since: datetime | None = None) -> list[Comment]:
        """List comments on an issue in chronological order, newest-first cut at `since`."""
        params: dict[str, Any] = {}
        if since is not None:
            params["since"] = _rfc3339(since)
        raw = await self._paginate(f"/repos/{repo}/issues/{number}/comments", params)
        comments = [_comment_from_api(item, issue=number) for item in raw]
        comments.sort(key=lambda c: (c.created_at, c.id))
        return comments

    async def list_repo_comments(self, repo: str, *, since: datetime | None = None) -> list[Comment]:
        """Every issue **and PR** comment in a repo, oldest first, newer than `since`.

        One request per page instead of one per issue: the mention trigger polls
        every 60s across whole repos, and `N` issues × `N` polls is how a
        poller gets itself rate-limited. Gitea numbers PRs in the same sequence
        as issues and serves their comments from this same endpoint, so a
        `@fleet` on a pull request arrives here too — with the PR's number in
        `Comment.issue`.
        """
        params: dict[str, Any] = {}
        if since is not None:
            params["since"] = _rfc3339(since)
        raw = await self._paginate(f"/repos/{repo}/issues/comments", params)
        comments = [_comment_from_api(item) for item in raw]
        comments.sort(key=lambda c: (c.created_at, c.id))
        return comments

    async def get_pull(self, repo: str, number: int) -> PullRequest | None:
        """One pull request by number, or None when that number is not a PR."""
        try:
            resp = await self._get(f"/repos/{repo}/pulls/{number}")
        except GiteaError as exc:
            if exc.status == 404:
                return None
            raise
        return _pr_from_api(resp.json())

    async def comment(
        self,
        repo: str,
        number: int,
        body: str,
        *,
        marker: str | None = None,
    ) -> Comment:
        """Post a comment on an issue, optionally prefixed with an HTML marker."""
        if marker is not None:
            body = f"<!-- {marker} -->\n{body}"
        resp = await self._post(f"/repos/{repo}/issues/{number}/comments", json_body={"body": body})
        return _comment_from_api(resp.json())

    async def create_issue(
        self,
        repo: str,
        *,
        title: str,
        body: str,
        labels: list[str] = (),
    ) -> Issue:
        """Create an issue, deduplicating on normalized title among open issues."""
        normalized = _normalize_title(title)
        for issue in await self.list_issues(repo, state="open"):
            if _normalize_title(issue.title) == normalized:
                return issue

        json_body: dict[str, Any] = {"title": title, "body": body}
        if labels:
            json_body["labels"] = await self._label_ids(repo, list(labels))
        resp = await self._post(f"/repos/{repo}/issues", json_body=json_body)
        return _issue_from_api(resp.json())

    async def close_issue(self, repo: str, number: int) -> None:
        """Close an issue."""
        await self._patch(f"/repos/{repo}/issues/{number}", json_body={"state": "closed"})

    async def attach_to_issue(self, repo: str, number: int, path: str | Path, *, name: str = "") -> str:
        """Upload a file as an attachment on an issue, and return its browse URL.

        `POST /repos/{o}/{r}/issues/{n}/assets` is multipart, not JSON, so it
        does not go through `_post`. The Gitea reply's `browser_download_url` is
        what a markdown image reference needs, and returning it is the whole
        point: a UI bug filed without the screenshot is a paragraph of prose
        about something the reader cannot see.
        """
        file_path = Path(path)
        if not file_path.is_file():
            raise GiteaError(400, f"attachment {file_path} does not exist")
        url = f"{self._base_url}/api/v1/repos/{repo}/issues/{number}/assets"
        headers = {"Authorization": f"token {self._token}", "Accept": "application/json"}
        files = {"attachment": (name or file_path.name, file_path.read_bytes())}
        resp = self._check(await self._client.post(url, headers=headers, files=files))
        data = resp.json() if resp.content else {}
        return str(data.get("browser_download_url") or "")

    # -- labels -------------------------------------------------------------

    async def _label_map(self, repo: str, *, refresh: bool = False) -> dict[str, int]:
        """Fetch (and cache) the repo's label name -> id mapping."""
        if refresh or repo not in self._label_cache:
            raw = await self._paginate(f"/repos/{repo}/labels", {})
            self._label_cache[repo] = {item["name"]: int(item["id"]) for item in raw}
        return self._label_cache[repo]

    async def _label_ids(self, repo: str, names: list[str]) -> list[int]:
        """Resolve label names to ids, refreshing the cache once on a miss."""
        mapping = await self._label_map(repo)
        if any(name not in mapping for name in names):
            mapping = await self._label_map(repo, refresh=True)
        missing = [name for name in names if name not in mapping]
        if missing:
            raise GiteaError(404, f"unknown label(s) in {repo}: {', '.join(sorted(missing))}")
        return [mapping[name] for name in names]

    async def set_labels(
        self,
        repo: str,
        number: int,
        *,
        add: list[str] = (),
        remove: list[str] = (),
    ) -> list[str]:
        """Add and/or remove labels on an issue; return the final label names."""
        add = list(add)
        remove = list(remove)
        if add:
            await self._post(
                f"/repos/{repo}/issues/{number}/labels",
                json_body={"labels": await self._label_ids(repo, add)},
            )
        if remove:
            mapping = await self._label_map(repo)
            for name in remove:
                label_id = mapping.get(name)
                if label_id is None:
                    # Not a label this repo defines: nothing to remove.
                    continue
                try:
                    await self._delete(f"/repos/{repo}/issues/{number}/labels/{label_id}")
                except GiteaError as exc:
                    if exc.status != 404:
                        raise
        issue = await self.get_issue(repo, number)
        return issue.labels

    async def ensure_labels(self, repo: str, names: Sequence[str]) -> list[str]:
        """Create each label in ``names`` that ``repo`` does not have.

        One idempotent POST per missing label, after a single label listing, so
        re-running is a no-op — fleetd calls this on every configured repo at
        every startup, because ``set_labels`` 404s against a label the repo does
        not have (cornerstone/fleet#106: a park that cannot label is a park with
        no human signal). Returns the names that had to be created. A label
        whose creation fails (a token without write access on that repo) is
        skipped with a warning: the park that later needs it records
        ``labelled=false`` and `fleet held` shows it.
        """
        mapping = await self._label_map(repo, refresh=True)
        created: list[str] = []
        for name in dict.fromkeys(names):
            if not name or name in mapping:
                continue
            try:
                resp = await self._post(
                    f"/repos/{repo}/labels",
                    json_body={"name": name, "color": _stable_label_color(name), "description": "fleet-managed"},
                )
            except GiteaError as exc:
                log.warning("could not create label %s on %s: %s", name, repo, exc)
                continue
            mapping[name] = int(resp.json()["id"])
            created.append(name)
        return created

    # -- pull requests ------------------------------------------------------

    async def _open_prs_for_head(self, repo: str, head: str) -> list[PullRequest]:
        """List open PRs whose head branch is ``head``, across every page.

        The ``head`` query parameter is honoured by newer Gitea versions only
        (the deployed Gitea ignores it), so the result is filtered client-side
        against ``head.ref`` — and the listing is read in full, not just the
        first page: a fleet repo carries one open PR per parked run, so the
        PR for a retrying branch can sit past page one. A first-page-only read
        answered "no such PR" to a 409, the create error was re-raised, and
        the loop pushed into the same 409 over and over (cornerstone/fleet#280).
        """
        owner = repo.split("/")[0]
        items = await self._paginate(
            f"/repos/{repo}/pulls",
            {"state": "open", "head": f"{owner}:{head}"},
        )
        prs = [_pr_from_api(item) for item in items]
        return [pr for pr in prs if pr.head_branch == head]

    async def open_or_update_pr(
        self,
        repo: str,
        *,
        head: str,
        base: str,
        title: str,
        body: str,
    ) -> PullRequest:
        """Open a PR, or update the existing open PR for the same head branch."""
        try:
            resp = await self._post(
                f"/repos/{repo}/pulls",
                json_body={"head": head, "base": base, "title": title, "body": body},
            )
            return _pr_from_api(resp.json())
        except GiteaError as exc:
            if exc.status != 409:
                raise
            existing = await self._open_prs_for_head(repo, head)
            if not existing:
                raise
            patched = await self._patch(
                f"/repos/{repo}/pulls/{existing[0].number}",
                json_body={"title": title, "body": body},
            )
            return _pr_from_api(patched.json())

    async def get_pr_for_branch(self, repo: str, head: str) -> PullRequest | None:
        """Return the open PR for the given head branch, or None (404 is not an error)."""
        try:
            existing = await self._open_prs_for_head(repo, head)
        except GiteaError as exc:
            if exc.status == 404:
                return None
            raise
        return existing[0] if existing else None

    async def get_pr(self, repo: str, number: int) -> PullRequest:
        """Read an owned PR by identity, including externally closed/merged PRs."""
        return _pr_from_api((await self._get(f"/repos/{repo}/pulls/{number}")).json())

    async def pr_changed_files(self, repo: str, number: int) -> PRDiff:
        """The PR's complete current merge diff, validated before and after.

        The authoritative answer to "what will this PR change" (#342): head
        against base as they stand *now*, including changes the branch
        inherited from earlier commits and excluding everything the branch
        absorbed from master — which the run's own commit events cannot
        separate. The files listing is read in full (every page), and
        :func:`validate_pr_diff` refuses a result the PR's own metadata does
        not corroborate. A failed, partial or malformed read raises instead
        of returning a diff, so a lookup error can never read as "this PR
        touches nothing".
        """
        before = await self.get_pr(repo, number)
        items = await self._paginate(f"/repos/{repo}/pulls/{number}/files", {})
        after = await self.get_pr(repo, number)
        return validate_pr_diff(
            number=number,
            head_sha=before.head_sha,
            base_sha=before.base_sha,
            changed_files=before.changed_files,
            items=items,
            after_head_sha=after.head_sha,
            after_base_sha=after.base_sha,
        )

    async def get_commit(self, repo: str, sha: str) -> ComparedCommit:
        """One commit with its stats and touched files, from the single-commit read.

        Fail-closed: a commit without `stats` raises instead of reading as an
        empty change, so the park-churn sweep skips the branch rather than
        judging it on a fragment.
        """
        data = (await self._get(f"/repos/{repo}/git/commits/{sha}")).json() or {}
        if "stats" not in data:
            raise GiteaError(502, f"commit {sha} omitted stats")
        commit = _compared_commit(data)
        if commit is None:
            raise GiteaError(502, f"commit {sha} did not parse")
        return commit

    async def compare(self, repo: str, base: str, head: str) -> CompareResult:
        """`base...head`: the commit walk between them, each with its stats.

        Fail-closed like the PR diff read: a comparison that omits `commits`
        raises instead of returning a partial walk, so the park-churn sweep
        skips the branch rather than judging it on a fragment.
        """
        data = (await self._get(f"/repos/{repo}/compare/{base}...{head}")).json() or {}
        if "commits" not in data:
            raise GiteaError(502, f"compare {base}...{head} omitted commits")
        return CompareResult(
            base=base,
            head=head,
            commits=tuple(_compared_commits(data.get("commits") or [])),
        )

    async def file_content(self, repo: str, path: str, ref: str) -> bytes | None:
        """File bytes at `ref`, or `None` when the path does not exist there.

        A path that is not a plain file (dir, symlink, submodule) raises: the
        displacement diff needs exact bytes or no verdict at all.
        """
        try:
            data = (
                await self._get(f"/repos/{repo}/contents/{quote(path, safe='/')}", params={"ref": ref})
            ).json() or {}
        except GiteaError as exc:
            if exc.status == 404:
                return None
            raise
        if not isinstance(data, dict) or data.get("type") != "file":
            raise GiteaError(502, f"contents {path}@{ref} is not a file")
        if (data.get("encoding") or "") != "base64":
            raise GiteaError(502, f"contents {path}@{ref} has no base64 body")
        try:
            return base64.b64decode(data.get("content") or "")
        except (ValueError, TypeError) as exc:
            raise GiteaError(502, f"contents {path}@{ref} did not decode") from exc

    async def ci_diagnostics(self, repo: str, sha: str) -> dict[str, Any]:
        """Bounded Actions evidence for exactly this commit, newest run per workflow.

        These are the deployed Gitea Actions REST shapes (workflow_runs/jobs),
        not GitHub's check-run API. Missing capability is reported explicitly.
        """
        result: dict[str, Any] = {"sha": sha, "jobs": [], "errors": []}
        try:
            data = (await self._get(f"/repos/{repo}/actions/runs", params={"limit": 100})).json()
            runs = sorted(data.get("workflow_runs", []), key=lambda r: int(r["id"]), reverse=True)
            seen = set()
            for run in runs:
                if run.get("head_sha") != sha:
                    continue
                workflow = run.get("path") or run["id"]
                if workflow in seen:
                    continue
                seen.add(workflow)
                jobs = (await self._get(f"/repos/{repo}/actions/runs/{run['id']}/jobs", params={"limit": 100})).json()
                if jobs.get("total_count", 0) > len(jobs.get("jobs", [])):
                    result["errors"].append("Job listing truncated; inspect workflow run")
                for job in jobs.get("jobs", []):
                    if job.get("head_sha") != sha:
                        continue
                    detail = {
                        k: job.get(k)
                        for k in ("id", "name", "run_id", "status", "conclusion", "html_url", "steps", "run_attempt")
                    }
                    if (job.get("conclusion") or job.get("status")) in ("failure", "error", "cancelled"):
                        try:
                            detail["log_excerpt"] = await self.job_log(repo, int(job["id"]), sha=sha)
                        except GiteaError as exc:
                            detail["log_error"] = str(exc)
                    result["jobs"].append(detail)
        except GiteaError as exc:
            result["errors"].append(str(exc))
        return result

    async def retry_ci(self, repo: str, run_id: int, *, sha: str) -> None:
        run = (await self._get(f"/repos/{repo}/actions/runs/{run_id}")).json()
        if run.get("head_sha") != sha:
            raise GiteaError(403, "CI run does not belong to the current head")
        await self._post(f"/repos/{repo}/actions/runs/{run_id}/rerun-failed-jobs")

    async def job_log(self, repo: str, job_id: int, *, sha: str) -> str:
        """Fetch bounded logs only for a job on the worker's current head."""
        job = (await self._get(f"/repos/{repo}/actions/jobs/{job_id}")).json()
        if job.get("head_sha") != sha:
            raise GiteaError(403, "CI job does not belong to the current head")
        response = await self._get(f"/repos/{repo}/actions/jobs/{job_id}/logs")
        # Never follow a log URL supplied by a job/status payload with our token.
        return response.text[-12000:]

    async def submit_review(
        self,
        repo: str,
        number: int,
        *,
        event: str,
        body: str,
        commit_id: str | None = None,
    ) -> None:
        """Submit a PR review. `event` is APPROVED | REQUEST_CHANGES | COMMENT.

        `commit_id` binds the review to the head it actually read. corner's
        master sets `dismiss_stale_approvals`, so an approval posted without
        one — or against a superseded head — buys nothing.
        """
        payload: dict[str, Any] = {"event": event, "body": body}
        if commit_id is not None:
            payload["commit_id"] = commit_id
        await self._post(f"/repos/{repo}/pulls/{number}/reviews", json_body=payload)

    async def list_reviews(self, repo: str, number: int) -> list[dict[str, Any]]:
        """Every review on the PR, oldest first — Gitea's `GET …/pulls/{n}/reviews`.

        Each row carries `user` (with `login`), `state` (`approved`,
        `changes_requested`, `comment`, `dismissed`, `pending`) and the
        `commit_id` the review was submitted against. The stale-base sweep
        (#408) reads the fleet reviewer's approval off this list.
        """
        data = (await self._get(f"/repos/{repo}/pulls/{number}/reviews")).json()
        if not isinstance(data, list):
            return []
        return [review for review in data if isinstance(review, dict)]

    async def update_branch(self, repo: str, number: int, *, style: str = "rebase") -> None:
        """Bring a PR's head up to date with its base (`rebase` or `merge`).

        Branch protection can require the head to be up to date; after any
        other PR lands, every open PR is behind and Gitea answers the merge
        with 405 "The head branch is behind the base branch".
        """
        await self._post(f"/repos/{repo}/pulls/{number}/update", params={"style": style})

    async def list_prs(self, repo: str, state: str = "open") -> list[PullRequest]:
        """List the repo's PRs in the given state (`open` | `closed` | `all`)."""
        raw = await self._paginate(f"/repos/{repo}/pulls", {"state": state})
        return [_pr_from_api(item) for item in raw]

    async def close_pr(self, repo: str, number: int, *, comment: str | None = None) -> bool:
        """Close an open PR (its head branch and history are kept)."""
        if comment:
            await self.comment(repo, number, comment)
        await self._patch(f"/repos/{repo}/pulls/{number}", json_body={"state": "closed"})
        return True

    async def merge_pr(
        self,
        repo: str,
        number: int,
        *,
        style: str = "squash",
        title: str | None = None,
        expected_head: str | None = None,
    ) -> bool:
        """Merge a PR with the given style. True when Gitea accepted the merge."""
        body: dict[str, Any] = {"Do": style}
        if title is not None:
            body["MergeTitleField"] = title
        if expected_head is not None:
            if not expected_head.strip():
                raise ValueError("expected_head must be nonempty when supplied")
            # Gitea checks this SHA against its fetched tracking head while
            # preparing the merge, closing the gap after Fleet's last GET.
            body["head_commit_id"] = expected_head
        # The bool is not a signal: `_post` -> `_check` raises on every status
        # >= 400, so this can only ever return True. Every refusal Gitea has —
        # 405 "not mergeable", 405 "Does not have enough approvals", 405 "The
        # head branch is behind the base branch", 409 head-out-of-date — is a
        # `GiteaError`, and `_merge_locked` handles it there. The return value
        # is kept only so `FakeGitea` and the real client agree on a shape.
        resp = await self._post(f"/repos/{repo}/pulls/{number}/merge", json_body=body)
        return 200 <= resp.status_code < 300

    async def update_pr_branch(self, repo: str, number: int, *, style: str = "merge") -> bool:
        """Merge the base branch into the PR's head branch (Gitea's "Update branch").

        This is the server-side equivalent of `git merge master && git push` on
        the head branch, and it is what the fleet uses when a PR's head does not
        contain the current base head: the workspace that produced the branch is
        long gone by merge time, so the update has to happen where the branch
        lives. Returns False when Gitea says there is nothing to do (409) or the
        merge conflicts (422) — both are "the branch was not updated", and a
        conflict is a human's problem, not a retry.
        """
        try:
            await self._post(f"/repos/{repo}/pulls/{number}/update", json_body={"style": style})
        except GiteaError as exc:
            if exc.status in (409, 422):
                log.info("update of %s#%s branch refused (%s): %s", repo, number, exc.status, exc.message)
                return False
            raise
        return True

    # -- commits / branches -------------------------------------------------

    async def branch_sha(self, repo: str, branch: str) -> str:
        """The commit at the tip of `branch`, or `""` when there is no such branch."""
        try:
            resp = await self._get(f"/repos/{repo}/branches/{branch}")
        except GiteaError as exc:
            if exc.status == 404:
                return ""
            raise
        commit = (resp.json() or {}).get("commit") or {}
        return str(commit.get("id") or "") if isinstance(commit, dict) else ""

    async def combined_status(self, repo: str, sha: str) -> CIStatus:
        """Fetch the *combined* CI status for a commit SHA."""
        resp = await self._get(f"/repos/{repo}/commits/{sha}/status")
        data = resp.json() or {}
        contexts: dict[str, str] = {}
        for item in data.get("statuses") or []:
            context = item.get("context")
            if not context:
                continue
            # Gitea serializes CommitStatus.State under the key "status";
            # accept "state" too for forward/backward compatibility.
            if context not in contexts:
                contexts[context] = item.get("status") or item.get("state") or "unknown"
        return CIStatus(state=_reduce_state(contexts), contexts=contexts, checks=data.get("statuses") or [])

    async def skipped_status_contexts(self, repo: str, sha: str) -> set[str]:
        """Skipped jobs from the newest run of each workflow on exactly this SHA."""
        try:
            data = (await self._get(f"/repos/{repo}/actions/runs", params={"limit": 100})).json()
        except GiteaError as exc:
            if exc.status == 404:
                return set()
            raise
        states: dict[str, list[str]] = {}
        seen = set()
        for run in sorted(data.get("workflow_runs", []), key=lambda item: int(item["id"]), reverse=True):
            if run.get("head_sha") != sha:
                continue
            workflow = run.get("path") or run.get("name") or run["id"]
            if workflow in seen:
                continue
            seen.add(workflow)
            data = (await self._get(f"/repos/{repo}/actions/runs/{run['id']}/jobs", params={"limit": 100})).json()
            jobs = data.get("jobs", [])
            if data.get("total_count", 0) > len(jobs):
                raise GiteaError(502, "incomplete Actions job listing")
            for job in jobs:
                if job.get("head_sha", sha) != sha or not job.get("name"):
                    continue
                state = job.get("conclusion") or job.get("status") or "unknown"
                states.setdefault(job["name"], []).append(state)
                if run.get("name"):
                    states.setdefault(f"{run['name']} / {job['name']}", []).append(state)
        return {name for name, values in states.items() if values and set(values) == {"skipped"}}

    async def branch_exists(self, repo: str, branch: str) -> bool:
        """Whether a branch exists in the repo (404 is not an error)."""
        try:
            await self._get(f"/repos/{repo}/branches/{branch}")
        except GiteaError as exc:
            if exc.status == 404:
                return False
            raise
        return True

    # -- actions ------------------------------------------------------------

    async def list_action_runs(
        self,
        repo: str,
        *,
        status: str | None = None,
        branch: str | None = None,
        since: datetime | None = None,
        limit: int = _ACTION_RUN_LIMIT,
    ) -> list[ActionRun]:
        """The newest Actions runs for a repo, newest first.

        `status` is passed through (Gitea filters it server-side). `branch` and
        `since` are **not** server-side: verified 2026-09-04 against
        `git.example.internal`, `?head_branch=master` changed neither the page
        nor `total_count` (484 either way), so it is applied here. `since`
        compares against `completed_at` (falling back to `started_at`) so a run
        that *started* before the last poll and failed after it is still seen.
        """
        params: dict[str, Any] = {"limit": max(1, min(limit, _PAGE_LIMIT))}
        if status:
            params["status"] = status
        resp = await self._get(f"/repos/{repo}/actions/runs", params=params)
        payload = resp.json() or {}
        runs = [_action_run_from_api(item) for item in payload.get("workflow_runs") or []]
        if branch is not None:
            runs = [r for r in runs if r.branch == branch]
        if since is not None:
            runs = [r for r in runs if _run_is_newer_than(r, since)]
        return runs

    async def list_action_jobs(self, repo: str, run_id: int) -> list[ActionJob]:
        """Every job of one Actions run (`/actions/runs/{run}/jobs`)."""
        resp = await self._get(f"/repos/{repo}/actions/runs/{run_id}/jobs")
        payload = resp.json() or {}
        return [_action_job_from_api(item) for item in payload.get("jobs") or []]

    async def action_job_log_tail(self, repo: str, run_id: int, job_id: int, lines: int = 200) -> list[str]:
        """The last `lines` log lines of one job.

        Gitea serves the whole log as `text/plain` from
        `/repos/{repo}/actions/jobs/{job_id}/logs` — there is no run segment in
        that path and no server-side tail parameter (both checked against
        `git.example.internal` 2026-09-04; `/actions/runs/{run}/jobs/{job}/logs`
        is a 404), so `run_id` is carried for call-site legibility and the tail
        is taken here. Each line keeps the runner's leading RFC-3339 timestamp;
        stripping it is the caller's business.
        """
        resp = await self._get(f"/repos/{repo}/actions/jobs/{job_id}/logs")
        text = resp.text
        return text.splitlines()[-lines:] if lines > 0 else []

    async def head_sha(self, repo: str, branch: str = "master") -> str:
        """The commit a branch currently points at — what is deployed, for `master`."""
        resp = await self._get(f"/repos/{repo}/branches/{branch}")
        data = resp.json() or {}
        return str((data.get("commit") or {}).get("id") or "")

    async def dispatch_workflow(
        self,
        repo: str,
        workflow_id: str,
        *,
        ref: str = "master",
        inputs: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Fire a `workflow_dispatch` event and return the run it started.

        `workflow_id` is the file name (`rollback.yml`), which is what
        `GET /repos/{repo}/actions/workflows` calls the `id`. Verified against
        git.example.internal (Gitea 1.26.4): the endpoint is
        `POST /repos/{owner}/{repo}/actions/workflows/{workflow_id}/dispatches`
        with body `{"ref": ..., "inputs": {<string>: <string>}}`, and
        `?return_run_details=true` upgrades the 204 to a 200 carrying the run
        id and its html_url.

        The details are asked for on purpose: without them the only way to find
        the run you just started is to list runs and guess by timestamp, and a
        rollback is precisely the thing that must not be confused with someone
        else's concurrent run. Gitea versions that ignore the flag answer 204,
        so an empty dict is a valid — if less useful — result, not an error.

        Every input value is coerced to a string: the API's `inputs` is
        `map[string]string`, and a bool or an int silently 422s.
        """
        body: dict[str, Any] = {"ref": ref}
        if inputs:
            body["inputs"] = {str(k): "" if v is None else str(v) for k, v in inputs.items()}
        resp = await self._post(
            f"/repos/{repo}/actions/workflows/{workflow_id}/dispatches?return_run_details=true",
            json_body=body,
        )
        if resp.status_code == 204 or not (resp.content or b"").strip():
            return {}
        try:
            data = resp.json()
        except ValueError:
            return {}
        return data if isinstance(data, dict) else {}

    async def get_workflow_run(self, repo: str, run_id: int) -> dict[str, Any]:
        """One Actions run: `status` (queued/in_progress/…) and `conclusion`."""
        resp = await self._get(f"/repos/{repo}/actions/runs/{run_id}")
        data = resp.json() or {}
        return data if isinstance(data, dict) else {}

    async def list_releases(self, repo: str, *, limit: int = 100) -> list[dict[str, Any]]:
        """Releases for the repo, newest first (Gitea's own order).

        A release is the durable mark that its `target_commitish` deploy went
        green (cornerstone/fleet#138); the list is the "what could I update
        to?" question, and it is newest-first so `[0]` is the answer.
        """
        resp = await self._get(f"/repos/{repo}/releases", params={"limit": limit})
        data = resp.json()
        return data if isinstance(data, list) else []

    async def list_all_releases(self, repo: str) -> list[dict[str, Any]]:
        """Every release for the repo, newest-first, paginated past the page cap.

        `release-cut` needs the whole history, not one page: the next `fleet-vN`
        number is the max over ALL releases, and the idempotency check must see
        an already-cut SHA even when it is the oldest release. Gitea caps each
        listing page (observed 50), so `list_releases`' single `limit` read
        silently drops the tail — the collision behind cornerstone/fleet#382.
        `_paginate` walks the cap, terminates on `X-Total-Count`, and is bounded
        like every other listing.
        """
        return await self._paginate(f"/repos/{repo}/releases", {})

    async def create_release(
        self,
        repo: str,
        tag_name: str,
        name: str,
        body: str = "",
        *,
        target_commitish: str | None = None,
    ) -> dict[str, Any]:
        """Cut a release (and its tag) for a deployed commit.

        The tag means "this is what is running", not "this is what we tried":
        a rolled-back deploy never calls this. `target_commitish` pins the
        release to the deployed SHA so the tag survives rebases.
        """
        payload: dict[str, Any] = {"tag_name": tag_name, "name": name, "body": body}
        if target_commitish:
            payload["target_commitish"] = target_commitish
        resp = await self._post(f"/repos/{repo}/releases", json_body=payload)
        data = resp.json()
        return data if isinstance(data, dict) else {}

    async def aclose(self) -> None:
        """Close the underlying HTTP client if this instance created it."""
        if self._owns_client:
            await self._client.aclose()


def _after(comment: Comment, since: datetime | None) -> bool:
    """Is this fake comment newer than `since`? Unparseable timestamps are kept."""
    if since is None:
        return True
    try:
        ts = datetime.fromisoformat((comment.created_at or "").replace("Z", "+00:00"))
    except ValueError:
        return True
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    cut = since if since.tzinfo is not None else since.replace(tzinfo=UTC)
    return ts > cut


class FakeGitea:
    """In-memory Gitea implementation with the same async surface, for tests."""

    def __init__(self) -> None:
        self.bot_login = "claude-bot"
        self.head_for_branch: Callable[[str, str], str | None] | None = None
        self._issues: dict[str, dict[int, Issue]] = {}
        self._comments: dict[str, dict[int, list[Comment]]] = {}
        self._prs: dict[str, list[PullRequest]] = {}
        self._contexts: dict[str, dict[str, dict[str, str]]] = {}
        self._actions: dict[str, dict[str, list[dict[str, Any]]]] = {}
        self._branches: dict[str, set[str]] = {}
        self.attachment_bytes: dict[str, bytes] = {}

        self._runs: dict[str, list[ActionRun]] = {}
        self._jobs: dict[tuple[str, int], list[ActionJob]] = {}
        self._logs: dict[tuple[str, int], list[str]] = {}
        #: `(repo, number) -> raw file entries` for `pr_changed_files`, set by
        #: `set_pr_files`. A PR without an entry reads as a clean empty diff —
        #: the test must seed what the PR changes, exactly as the real API
        #: would list it.
        self._pr_files: dict[tuple[str, int], list[dict[str, Any]]] = {}
        #: `(repo, sha) -> raw commit object` for `get_commit`, set by
        #: `seed_commit`. An unseeded commit reads as touching nothing.
        self._commits: dict[tuple[str, str], dict[str, Any]] = {}
        #: `(repo, base, head) -> {"commits": [...]}` for `compare`, set by
        #: `seed_compare`. Unseeded, the walk reads empty — which the sweep
        #: refuses as incomplete, exactly as it refuses a partial real read.
        self._compares: dict[tuple[str, str, str], dict[str, Any]] = {}
        #: `(repo, path, ref) -> bytes` for `file_content`, set by
        #: `seed_file_content`. Unseeded, the path reads as missing there; a
        #: `{"type": ...}` marker forges a non-file read.
        self._contents: dict[tuple[str, str, str], bytes | dict[str, Any]] = {}

        self._releases: dict[str, list[dict[str, Any]]] = {}
        self._branch_shas: dict[tuple[str, str], str] = {}
        self._next_comment_id = 1
        self._next_pr_number = 1
        self._next_release_id = 1
        self._fail: dict[str, BaseException] = {}
        self.calls: dict[str, int] = {}
        #: `(repo, names)` per `ensure_labels` call — the daemon's startup
        #: guarantee is invisible in the fake otherwise, and tests assert it.
        self.ensure_calls: list[tuple[str, tuple[str, ...]]] = []
        #: Reviews submitted per `(repo, number)`, newest last.
        self.reviews: dict[tuple[str, int], list[dict[str, Any]]] = {}
        #: `token_logins[token]` is the login that token speaks as — how
        #: `list_reviews` renders the `user.login` a recorded review came from.
        self.token_logins: dict[str, str] = {}
        #: `(repo, number)` pairs whose head is behind base — `merge_pr` then
        #: refuses exactly as protected Gitea does, and `update_branch` clears
        #: the mark and moves the head on.
        self.behind: set[tuple[str, int]] = set()
        #: Token this fake is speaking as, so a test can assert *who* approved.
        self.token: str | None = None
        #: Merge and rebase calls with the token that made them, so a test can
        #: assert *who* landed the PR — a merge whitelist cares (#247).
        self.merges: list[dict[str, Any]] = []
        self.rebases: list[dict[str, Any]] = []
        #: `(repo, branch) -> new sha` for `update_branch`. Tests that drive the
        #: real sentinel over a real git origin must move the *real* branch, or
        #: the critic's next reviewed sha and the PR's head disagree forever.
        #: Unset, the fake synthesizes a sha, which is enough on its own.
        self.rebase_branch: Callable[[str, str], str | None] | None = None
        #: Called mid `pr_changed_files` read, between the two PR identity
        #: checks — a push or base merge landing while the diff is being read,
        #: exactly the race the real server has. Receives the stored PR.
        self.pr_files_race: Callable[[PullRequest], None] | None = None

        #: `(repo, issue, filename, bytes)` per `attach_to_issue` call.
        self.attachments: list[tuple[str, int, str, int]] = []

        #: Every `dispatch_workflow` call, in order — a rollback is the one
        #: thing a test has to be able to prove did *not* happen.
        self.dispatches: list[dict[str, Any]] = []
        self._action_runs: dict[int, dict[str, Any]] = {}
        self._heads: dict[tuple[str, str], str] = {}
        self._next_action_run = 1000

    # -- test helpers -------------------------------------------------------

    def fail(self, method: str, exc: BaseException | None = None) -> None:
        """Make `method` raise, as the real Gitea does when it is unwell.

        Without this there is no way to write the tests that matter most: what
        the reconcile loop does when Gitea 5xxes *during* a merge, a close, a
        label listing or a CI poll. `GiteaClient` raises `GiteaError` on every
        non-2xx (`_check`), so "it returned a falsy value" is not the failure
        production actually sees — an exception is.
        """
        self._fail[method] = exc or GiteaError(502, f"{method}: bad gateway")

    def heal(self, method: str) -> None:
        """Stop failing `method`."""
        self._fail.pop(method, None)

    def _gate(self, method: str) -> None:
        """Count the call, and raise if the test asked this method to fail."""
        self.calls[method] = self.calls.get(method, 0) + 1
        exc = self._fail.get(method)
        if exc is not None:
            raise exc

    def seed_issue(
        self,
        repo: str,
        number: int,
        title: str,
        body: str = "",
        labels: list[str] = (),
        assets: Sequence[Attachment] = (),
        created_at: str = "2025-01-01T00:00:00Z",
        updated_at: str | None = None,
        user: str = "",
        is_pull: bool = False,
        state: str = "open",
    ) -> Issue:
        """Insert an issue into the fake store (open, and human-authored, unless told otherwise)."""
        issue = Issue(
            number=number,
            title=title,
            body=body,
            labels=list(labels),
            state=state,
            comments=0,
            updated_at=updated_at or created_at,
            created_at=created_at,
            user=user,
            is_pull=is_pull,
            assets=[a.model_copy(deep=True) for a in assets],
        )
        self._issues.setdefault(repo, {})[number] = issue
        self._comments.setdefault(repo, {}).setdefault(number, [])
        return issue.model_copy(deep=True)

    def seed_comment(
        self, repo: str, number: int, body: str, user: str = "operator", *, created_at: str = ""
    ) -> Comment:
        """Insert a comment written by `user` — the shape the mention trigger reads.

        Deliberately does not require an *issue* to exist: a PR carries comments
        under the same number space, and `seed_pr` is the other way to make one.
        """
        created = Comment(
            id=self._next_comment_id,
            body=body,
            user=user,
            created_at=created_at or "2025-01-01T00:00:00Z",
            issue=number,
        )
        self._next_comment_id += 1
        self._comments.setdefault(repo, {}).setdefault(number, []).append(created)
        return created.model_copy(deep=True)

    def with_token(self, token: str) -> FakeGitea:
        """A view of this same fake bound to another identity's token.

        State is shared deliberately: the reviewer and the author are two
        identities against *one* server, and a test asserting that a review
        landed must be able to read it off the client it seeded.
        """
        if not token.strip():
            raise ValueError("token must be nonempty")
        clone = copy.copy(self)
        clone.token = token
        return clone

    def seed_pr(
        self,
        repo: str,
        number: int,
        title: str = "",
        *,
        body: str = "",
        user: str = "claude-bot",
        merged_at: str = "",
        state: str = "open",
        head_branch: str = "",
        base_branch: str = "",
        merge_commit_sha: str = "",
    ) -> PullRequest:
        """Insert a PR into the fake store; a `merged_at` makes it a merged one.

        A base branch is seeded at its current tip so the PR carries a base
        identity: ``validate_pr_diff`` refuses to certify a diff for a PR
        whose base sha is missing, and the fake must not hand one out.
        """
        if base_branch:
            self.seed_branch(repo, base_branch)
        pr = PullRequest(
            number=number,
            title=title,
            body=body,
            head_branch=head_branch or f"fix/{number}",
            head_sha=f"sha-{number}",
            base_branch=base_branch,
            base_sha=self._branch_shas[(repo, base_branch)] if base_branch else "",
            merge_commit_sha=merge_commit_sha,
            state="closed" if merged_at else state,
            merged=bool(merged_at),
            html_url=f"https://gitea.test/{repo}/pulls/{number}",
            merged_at=merged_at,
            user=user,
        )
        self._prs.setdefault(repo, []).append(pr)
        self._comments.setdefault(repo, {}).setdefault(number, [])
        self._next_pr_number = max(self._next_pr_number, number + 1)
        return pr.model_copy(deep=True)

    def seed_branch(self, repo: str, branch: str, sha: str | None = None) -> None:
        """Make ``branch_exists`` report True for this branch, at tip ``sha``."""
        self._branches.setdefault(repo, set()).add(branch)
        self._branch_shas[(repo, branch)] = sha or self._branch_shas.get((repo, branch)) or f"{branch}-sha"

    def advance_branch(self, repo: str, branch: str, sha: str) -> None:
        """Move a branch's tip — someone else merged. Open PRs on it become stale."""
        self.seed_branch(repo, branch, sha)

    def seed_release(
        self, repo: str, tag_name: str, target_commitish: str, name: str = "", body: str = ""
    ) -> dict[str, Any]:
        """Insert a release; newest-seeded first, as the real API lists them."""
        release = {
            "id": self._next_release_id,
            "tag_name": tag_name,
            "name": name or tag_name,
            "body": body,
            "target_commitish": target_commitish,
        }
        self._next_release_id += 1
        self._releases.setdefault(repo, []).insert(0, release)
        return dict(release)

    def created_releases(self, repo: str) -> list[dict[str, Any]]:
        """Releases created through the API surface, oldest first."""
        return [dict(r) for r in reversed(self._releases.get(repo, []))]

    def set_pr_head(self, repo: str, head: str, sha: str) -> None:
        """Move the open PR's head SHA for ``head`` — a push, or the absence of one.

        Verdicts are pinned to the head they reviewed (#197), so a test about
        that pin has to be able to say whether the branch moved.
        """
        for pr in self._prs.get(repo, []):
            if pr.head_branch == head and pr.state == "open":
                pr.head_sha = sha

    def set_pr_files(self, repo: str, number: int, files: Sequence[Any], *, changed_files: int | None = None) -> None:
        """Set the open PR's diff: each entry is a path, or `(old, new)` for a rename.

        The PR's ``changed_files`` metadata follows the entry count unless
        ``changed_files`` says otherwise — that override is how a test forges
        the stale or partial metadata the validated read must refuse.
        """
        pr = self._pr(repo, number)
        items: list[dict[str, Any]] = []
        for entry in files:
            if isinstance(entry, tuple):
                old, new = entry
                items.append({"filename": new, "previous_filename": old, "status": "renamed"})
            else:
                items.append({"filename": str(entry), "status": "modified"})
        self._pr_files[(repo, number)] = items
        pr.changed_files = len(items) if changed_files is None else changed_files

    @staticmethod
    def _commit_object(entry: dict[str, Any]) -> dict[str, Any]:
        """Normalize a seeded commit to the API shape the shared parser reads.

        Seeds are flat (`sha`, `author_name`, `author_email`, `parents` as SHAs,
        `message`, `additions`, `deletions`, `files` as names); the wire nests
        the author under `commit` and counts under `stats`.
        """
        seed = dict(entry)
        return {
            "sha": seed.get("sha") or "",
            "commit": {
                "author": {
                    "name": seed.get("author_name") or "",
                    "email": seed.get("author_email") or "",
                },
                "message": seed.get("message") or "",
            },
            "author": None,
            "parents": [{"sha": p} for p in (seed.get("parents") or [])],
            "message": seed.get("message") or "",
            "stats": {
                "additions": seed.get("additions") or 0,
                "deletions": seed.get("deletions") or 0,
            },
            "files": [{"filename": name, "status": "modified"} for name in (seed.get("files") or [])],
        }

    def seed_commit(self, repo: str, commit: dict[str, Any]) -> None:
        """Set one commit for `get_commit` (flat shape, see `_commit_object`)."""
        self._commits[(repo, commit["sha"])] = self._commit_object(commit)

    def seed_compare(
        self,
        repo: str,
        base: str,
        head: str,
        commits: Sequence[dict[str, Any]] | None,
    ) -> None:
        """Set a `base...head` walk for `compare` (flat commit dicts).

        `commits=None` forges the partial comparison the real client refuses.
        """
        self._compares[(repo, base, head)] = {
            "commits": None if commits is None else [self._commit_object(c) for c in commits]
        }

    def seed_file_content(
        self, repo: str, path: str, ref: str, content: bytes | str | dict[str, Any]
    ) -> None:
        """Set path bytes at a ref for `file_content`; a `{"type": ...}` dict
        forges a non-file read, and an unseeded path reads as missing."""
        if isinstance(content, dict):
            self._contents[(repo, path, ref)] = dict(content)
        else:
            self._contents[(repo, path, ref)] = content if isinstance(content, bytes) else content.encode()

    def set_ci(self, repo: str, sha: str, state: str, contexts: dict[str, str] | None = None) -> None:
        """Set CI contexts for a SHA.

        When ``contexts`` is omitted a single ``default`` context is recorded
        with ``state``. The combined state is always *derived* from the
        contexts, exactly as the real client derives it.
        """
        self._contexts.setdefault(repo, {})[sha] = dict(contexts) if contexts is not None else {"default": state}

    def seed_action_run(
        self,
        repo: str,
        run_id: int,
        *,
        workflow: str = "ci",
        branch: str | None = "master",
        conclusion: str = "failure",
        head_sha: str = "0" * 40,
        actor: str = "someone",
        title: str = "a commit",
        event: str = "push",
        run_number: int = 1,
        started_at: str | None = "2026-09-04T00:00:00Z",
        completed_at: str | None = "2026-09-04T00:10:00Z",
    ) -> ActionRun:
        """Insert an Actions run. Runs are returned newest-first by `id`."""
        run = ActionRun(
            id=run_id,
            run_number=run_number,
            workflow=workflow,
            branch=branch,
            event=event,
            head_sha=head_sha,
            actor=actor,
            title=title,
            status="completed",
            conclusion=conclusion,
            started_at=started_at,
            completed_at=completed_at,
            html_url=f"https://gitea.test/{repo}/actions/runs/{run_id}",
        )
        self._runs.setdefault(repo, []).append(run)
        return run.model_copy(deep=True)

    def seed_action_job(
        self,
        repo: str,
        run_id: int,
        job_id: int,
        name: str,
        *,
        conclusion: str = "failure",
        log: Sequence[str] = (),
    ) -> ActionJob:
        """Insert a job on a seeded run, with the log `action_job_log_tail` will serve."""
        job = ActionJob(
            id=job_id,
            run_id=run_id,
            name=name,
            status="completed",
            conclusion=conclusion,
            started_at="2026-09-04T00:00:00Z",
            completed_at="2026-09-04T00:10:00Z",
            html_url=f"https://gitea.test/{repo}/actions/runs/{run_id}/jobs/{job_id}",
        )
        self._jobs.setdefault((repo, run_id), []).append(job)
        self._logs[(repo, job_id)] = list(log)
        return job.model_copy(deep=True)

    def seed_actions(self, repo: str, sha: str, workflow: str, jobs: dict[str, str]) -> None:
        """Record an Actions run of `workflow` for `sha`; `jobs` maps job name -> conclusion.

        The conclusion is the only record that Gitea *skipped* a job rather
        than still owes it — its commit status says `pending` either way
        (cornerstone/fleet#111).
        """
        self._actions.setdefault(repo, {}).setdefault(sha, []).append({"name": workflow, "jobs": dict(jobs)})

    @property
    def prs(self) -> dict[str, list[PullRequest]]:
        """All PRs keyed by repo."""
        return self._prs

    def comments_for(self, repo: str, number: int) -> list[Comment]:
        """Comments recorded for an issue."""
        return [c.model_copy(deep=True) for c in self._comments.get(repo, {}).get(number, [])]

    def labels_for(self, repo: str, number: int) -> list[str]:
        """Label names currently on an issue."""
        issue = self._issues.get(repo, {}).get(number)
        return list(issue.labels) if issue is not None else []

    def _issue(self, repo: str, number: int) -> Issue:
        """Return the stored (mutable) issue or raise a 404 GiteaError."""
        issue = self._issues.get(repo, {}).get(number)
        if issue is None:
            raise GiteaError(404, f"issue {number} not found in {repo}")
        return issue

    def _pr(self, repo: str, number: int) -> PullRequest:
        """Return the stored (mutable) PR or raise a 404 GiteaError."""
        for pr in self._prs.get(repo, []):
            if pr.number == number:
                return pr
        raise GiteaError(404, f"PR {number} not found in {repo}")

    # -- GiteaClient-compatible interface -----------------------------------

    async def list_issues(
        self,
        repo: str,
        *,
        labels: list[str] | None = None,
        state: str = "open",
        since: str | None = None,
    ) -> list[Issue]:
        """List issues, optionally filtered by state, by *all* given labels, and by `since`."""
        self._gate("list_issues")
        result = [i for i in self._issues.get(repo, {}).values() if state == "all" or i.state == state]
        if labels:
            result = [i for i in result if all(name in i.labels for name in labels)]
        floor = _api_ts(since)
        if floor is not None:
            result = [i for i in result if (_api_ts(i.updated_at or i.created_at) or floor) >= floor]
        return [i.model_copy(deep=True) for i in sorted(result, key=lambda i: i.number)]

    async def list_pulls(self, repo: str, *, state: str = "open", limit: int = 0) -> list[PullRequest]:
        """List PRs, optionally filtered by state (`all` returns every one) and capped."""
        self._gate("list_pulls")
        rows = [pr for pr in self._prs.get(repo, []) if state == "all" or pr.state == state]
        rows = sorted(rows, key=lambda p: p.number)
        if limit:
            rows = rows[-limit:]
        return [pr.model_copy(deep=True) for pr in rows]

    async def get_issue(self, repo: str, number: int) -> Issue:
        """Fetch a single issue."""
        self._gate("get_issue")
        return self._issue(repo, number).model_copy(deep=True)

    async def download_attachment(self, asset: Attachment, *, max_bytes: int = MAX_ATTACHMENT_BYTES) -> bytes:
        self._gate("download_attachment")
        body = self.attachment_bytes.get(asset.uuid)
        if body is None:
            raise GiteaError(404, "attachment not found")
        if len(body) > max_bytes or asset.size > max_bytes:
            raise GiteaError(413, "attachment exceeds byte limit")
        return body

    async def list_comments(self, repo: str, number: int, *, since: datetime | None = None) -> list[Comment]:
        """List comments in chronological order, cut at `since`."""
        self._gate("list_comments")
        if number not in self._issues.get(repo, {}) and any(p.number == number for p in self._prs.get(repo, [])):
            return self.comments_for(repo, number)
        self._issue(repo, number)
        return [c for c in self.comments_for(repo, number) if _after(c, since)]

    async def list_repo_comments(self, repo: str, *, since: datetime | None = None) -> list[Comment]:
        """Every comment in the repo, oldest first, newer than `since`."""
        self._gate("list_repo_comments")
        out: list[Comment] = []
        for number, comments in self._comments.get(repo, {}).items():
            out += [c.model_copy(deep=True, update={"issue": number}) for c in comments if _after(c, since)]
        out.sort(key=lambda c: (c.created_at, c.id))
        return out

    async def get_pull(self, repo: str, number: int) -> PullRequest | None:
        """One PR by number, or None when the number is not a PR."""
        self._gate("get_pull")
        for pr in self._prs.get(repo, []):
            if pr.number == number:
                return pr.model_copy(deep=True)
        return None

    async def comment(
        self,
        repo: str,
        number: int,
        body: str,
        *,
        marker: str | None = None,
    ) -> Comment:
        """Post a comment, optionally prefixed with an HTML marker.

        A PR number is an issue number in Gitea, so a PR that was never seeded
        as an issue takes comments the same way.
        """
        self._gate("comment")
        issue = self._issues.get(repo, {}).get(number)
        if issue is None and not any(pr.number == number for pr in self._prs.get(repo, [])):
            raise GiteaError(404, f"issue {number} not found in {repo}")
        if marker is not None:
            body = f"<!-- {marker} -->\n{body}"
        created = Comment(
            id=self._next_comment_id,
            body=body,
            user="fleet-bot",
            created_at="2025-01-01T00:00:00Z",
        )
        self._next_comment_id += 1
        self._comments.setdefault(repo, {}).setdefault(number, []).append(created)
        if issue is not None:
            issue.comments = len(self._comments[repo][number])
        return created.model_copy(deep=True)

    async def set_labels(
        self,
        repo: str,
        number: int,
        *,
        add: list[str] = (),
        remove: list[str] = (),
    ) -> list[str]:
        """Add/remove labels (arbitrary names, no id resolution) and return the final set."""
        self._gate("set_labels")
        issue = self._issue(repo, number)
        current = set(issue.labels)
        current.update(add)
        current.difference_update(remove)
        issue.labels = sorted(current)
        return list(issue.labels)

    async def ensure_labels(self, repo: str, names: Sequence[str]) -> list[str]:
        """No-op: the fake applies any label name on demand, so nothing is missing.

        The call is still recorded (``ensure_calls``) so a test can assert the
        daemon makes it.
        """
        self._gate("ensure_labels")
        self.ensure_calls.append((repo, tuple(dict.fromkeys(names))))
        return []

    async def create_issue(
        self,
        repo: str,
        *,
        title: str,
        body: str,
        labels: list[str] = (),
    ) -> Issue:
        """Create an issue, deduplicating on normalized title among open issues."""
        self._gate("create_issue")
        normalized = _normalize_title(title)
        for issue in sorted(self._issues.get(repo, {}).values(), key=lambda i: i.number):
            if issue.state == "open" and _normalize_title(issue.title) == normalized:
                return issue.model_copy(deep=True)
        number = max(self._issues.get(repo, {}), default=0) + 1
        return self.seed_issue(repo, number, title, body=body, labels=labels)

    async def close_issue(self, repo: str, number: int) -> None:
        """Close an issue."""
        self._gate("close_issue")
        self._issue(repo, number).state = "closed"

    async def attach_to_issue(self, repo: str, number: int, path: str | Path, *, name: str = "") -> str:
        """Record an attachment and hand back a URL shaped like Gitea's."""
        self._gate("attach_to_issue")
        file_path = Path(path)
        if not file_path.is_file():
            raise GiteaError(400, f"attachment {file_path} does not exist")
        self._issue(repo, number)  # a 404 here is what the real API returns too
        filename = name or file_path.name
        url = f"https://gitea.invalid/attachments/{repo}/{number}/{filename}"
        self.attachments.append((repo, number, filename, file_path.stat().st_size))
        return url

    async def open_or_update_pr(
        self,
        repo: str,
        *,
        head: str,
        base: str,
        title: str,
        body: str,
    ) -> PullRequest:
        """Open a PR, or update the existing open PR for the same head branch."""
        self._gate("open_or_update_pr")
        for pr in self._prs.get(repo, []):
            if pr.head_branch == head and pr.state == "open":
                pr.title = title
                pr.body = body
                if self.head_for_branch:
                    pr.head_sha = self.head_for_branch(repo, head) or pr.head_sha
                return pr.model_copy(deep=True)
        number = self._next_pr_number
        self._next_pr_number += 1
        self.seed_branch(repo, base)
        created = PullRequest(
            number=number,
            title=title,
            body=body,
            head_branch=head,
            head_sha=(self.head_for_branch(repo, head) if self.head_for_branch else None) or f"{head}-sha",
            base_branch=base,
            # A branch is cut from the base as it stands, so a PR opens up to date.
            base_sha=self._branch_shas[(repo, base)],
            merge_base=self._branch_shas[(repo, base)],
            state="open",
            merged=False,
            user=self.bot_login,
            html_url=f"https://gitea.test/{repo}/pulls/{number}",
        )
        self._prs.setdefault(repo, []).append(created)
        self.seed_branch(repo, head)
        return created.model_copy(deep=True)

    async def get_pr_for_branch(self, repo: str, head: str) -> PullRequest | None:
        """Return the open PR for a head branch, or None."""
        self._gate("get_pr_for_branch")
        for pr in self._prs.get(repo, []):
            if pr.head_branch == head and pr.state == "open":
                return pr.model_copy(deep=True)
        return None

    async def get_pr(self, repo: str, number: int) -> PullRequest:
        """One PR by number (the payload that carries `merge_base`)."""
        self._gate("get_pr")
        for pr in self._prs.get(repo, []):
            if pr.number == number:
                return pr.model_copy(deep=True)
        raise GiteaError(404, "PR not found")

    async def pr_changed_files(self, repo: str, number: int) -> PRDiff:
        """The seeded PR diff, through the same validated read as the real client.

        Identity is checked before and after the files snapshot, and
        ``validate_pr_diff`` applies the same fail-closed rules, so a test
        against the fake cannot drift from what the API boundary enforces.
        """
        self._gate("pr_changed_files")
        before = await self.get_pr(repo, number)
        if self.pr_files_race is not None:
            self.pr_files_race(self._pr(repo, number))
        items = [dict(item) for item in self._pr_files.get((repo, number), [])]
        after = await self.get_pr(repo, number)
        return validate_pr_diff(
            number=number,
            head_sha=before.head_sha,
            base_sha=before.base_sha,
            changed_files=before.changed_files,
            items=items,
            after_head_sha=after.head_sha,
            after_base_sha=after.base_sha,
        )

    async def get_commit(self, repo: str, sha: str) -> ComparedCommit:
        """The seeded commit, through the shared parser like the real read."""
        self._gate("get_commit")
        data = self._commits.get((repo, sha))
        if data is None:
            return ComparedCommit(
                sha=sha,
                author_name="",
                author_email="",
                parents=(),
                message="",
                additions=0,
                deletions=0,
                files=(),
            )
        commit = _compared_commit(dict(data))
        if commit is None:  # pragma: no cover - the seeder always writes a sha
            raise GiteaError(502, f"commit {sha} did not parse")
        return commit

    async def compare(self, repo: str, base: str, head: str) -> CompareResult:
        """The seeded walk, refusing the partial seed exactly as the real client refuses a partial read."""
        self._gate("compare")
        seeded = self._compares.get((repo, base, head))
        if seeded is None:
            return CompareResult(base=base, head=head, commits=())
        if seeded.get("commits") is None:
            raise GiteaError(502, f"compare {base}...{head} omitted commits")
        return CompareResult(
            base=base,
            head=head,
            commits=tuple(_compared_commits([dict(c) for c in seeded.get("commits") or []])),
        )

    async def file_content(self, repo: str, path: str, ref: str) -> bytes | None:
        """Seeded path bytes at a ref; unseeded reads as missing, a `type`
        marker reads as the non-file the real client refuses."""
        self._gate("file_content")
        seeded = self._contents.get((repo, path, ref))
        if seeded is None:
            return None
        if isinstance(seeded, dict):
            raise GiteaError(502, f"contents {path}@{ref} is not a file")
        return bytes(seeded)

    async def ci_diagnostics(self, repo: str, sha: str) -> dict[str, Any]:
        self._gate("ci_diagnostics")
        return getattr(self, "diagnostics", {}).get((repo, sha), {"sha": sha, "jobs": [], "errors": []})

    async def retry_ci(self, repo: str, run_id: int, *, sha: str) -> None:
        self._gate("retry_ci")

    async def job_log(self, repo: str, job_id: int, *, sha: str) -> str:
        self._gate("job_log")
        for job in (await self.ci_diagnostics(repo, sha))["jobs"]:
            if job["id"] == job_id:
                return job.get("log_excerpt", "")
        raise GiteaError(403, "CI job does not belong to the current head")

    async def submit_review(
        self,
        repo: str,
        number: int,
        *,
        event: str,
        body: str,
        commit_id: str | None = None,
    ) -> None:
        """Record a review, keyed by `(repo, number)`."""
        self._gate("submit_review")
        self.reviews.setdefault((repo, number), []).append(
            {"event": event, "body": body, "commit_id": commit_id, "token": self.token}
        )

    async def list_reviews(self, repo: str, number: int) -> list[dict[str, Any]]:
        """Recorded reviews in Gitea's shape, oldest first.

        `user.login` comes from `token_logins` — a test that approves as the
        reviewer seeds both the token and its login, exactly as the real
        server answers with the account that posted the review.
        """
        self._gate("list_reviews")
        rows = []
        for i, review in enumerate(self.reviews.get((repo, number), []), start=1):
            rows.append(
                {
                    "id": i,
                    "user": {"login": self.token_logins.get(review.get("token") or "", "unknown")},
                    "content": review.get("body", ""),
                    "commit_id": review.get("commit_id"),
                    "state": str(review.get("event", "")).lower(),
                }
            )
        return rows

    async def update_branch(self, repo: str, number: int, *, style: str = "rebase") -> None:
        """Move the PR's head onto a fresh sha and clear the behind mark."""
        self.rebases.append({"repo": repo, "number": number, "style": style, "token": self.token})
        self._gate("update_branch")
        for pr in self._prs.get(repo, []):
            if pr.number == number and pr.state == "open":
                moved = self.rebase_branch(repo, pr.head_branch) if self.rebase_branch else None
                pr.head_sha = moved or hashlib.sha1(f"{repo}#{number}:{style}:{pr.head_sha}".encode()).hexdigest()
                pr.merge_base = self._branch_shas.get((repo, pr.base_branch), pr.merge_base)
                self.behind.discard((repo, number))
                return
        raise GiteaError(404, "pull request does not exist")

    async def list_prs(self, repo: str, state: str = "open") -> list[PullRequest]:
        """List PRs, optionally filtered by state."""
        self._gate("list_prs")
        result = [pr for pr in self._prs.get(repo, []) if state == "all" or pr.state == state]
        return [pr.model_copy(deep=True) for pr in result]

    async def close_pr(self, repo: str, number: int, *, comment: str | None = None) -> bool:
        """Close an open PR; a 404 when there is no such open PR, like the real client."""
        self._gate("close_pr")
        for pr in self._prs.get(repo, []):
            if pr.number == number and pr.state == "open":
                if comment:
                    await self.comment(repo, number, comment)
                pr.state = "closed"
                return True
        raise GiteaError(404, f"no open PR #{number} in {repo}")

    async def update_pr_branch(self, repo: str, number: int, *, style: str = "merge") -> bool:
        """Merge the base into the head: a new head sha, and `merge_base` catches up.

        A merge-style update keeps every approval on the old head valid — the
        approved commit stays an ancestor of the new head — which is why the
        fleet updates with `style=merge` and never rebase when an approval is
        riding on the head (#408; a rebase rewrites the commit and orphans
        the approval). `update_branch` above deliberately does not rebind.
        """
        self._gate("update_pr_branch")
        for pr in self._prs.get(repo, []):
            if pr.number != number or pr.state != "open":
                continue
            base_sha = self._branch_shas.get((repo, pr.base_branch), "")
            if base_sha and pr.merge_base == base_sha:
                return False  # nothing to update, as Gitea 409s
            old_head = pr.head_sha
            pr.merge_base = base_sha
            moved = self.rebase_branch(repo, pr.head_branch) if self.rebase_branch else None
            pr.head_sha = moved or f"{pr.head_branch}-sha+{base_sha}"
            for review in self.reviews.get((repo, number), []):
                if review.get("commit_id") == old_head:
                    review["commit_id"] = pr.head_sha
            return True
        return False

    async def merge_pr(
        self,
        repo: str,
        number: int,
        *,
        style: str = "squash",
        title: str | None = None,
        expected_head: str | None = None,
    ) -> bool:
        """Merge a PR; False if there is no such open PR."""
        self.merges.append({"repo": repo, "number": number, "style": style, "token": self.token})
        self._gate("merge_pr")
        if expected_head is not None and not expected_head.strip():
            raise ValueError("expected_head must be nonempty when supplied")
        if (repo, number) in self.behind:
            raise GiteaError(405, "The head branch is behind the base branch")
        for pr in self._prs.get(repo, []):
            if pr.number == number and pr.state == "open":
                if expected_head is not None and pr.head_sha != expected_head:
                    raise GiteaError(409, "head out of date")
                pr.state = "closed"
                pr.merged = True
                if pr.base_branch:
                    self.seed_branch(repo, pr.base_branch, f"merge-{number}-sha")
                return True
        return False

    async def combined_status(self, repo: str, sha: str) -> CIStatus:
        """Reduce the stored contexts for a SHA exactly as the real client does."""
        self._gate("combined_status")
        contexts = dict(self._contexts.get(repo, {}).get(sha, {}))
        return CIStatus(state=_reduce_state(contexts), contexts=contexts)

    async def skipped_status_contexts(self, repo: str, sha: str) -> set[str]:
        """The context names of the jobs the seeded Actions run marked `skipped`."""
        self._gate("skipped_status_contexts")
        out: set[str] = set()
        for run in self._actions.get(repo, {}).get(sha, []):
            for job, conclusion in run["jobs"].items():
                if conclusion == "skipped":
                    out.add(job)
                    out.add(f"{run['name']} / {job}")
        return out

    async def branch_exists(self, repo: str, branch: str) -> bool:
        """Whether a branch was seeded (or created by open_or_update_pr)."""
        self._gate("branch_exists")
        return branch in self._branches.get(repo, set())

    async def branch_sha(self, repo: str, branch: str) -> str:
        """The seeded tip of a branch, or `""` when it does not exist."""
        self._gate("branch_sha")
        return self._branch_shas.get((repo, branch), "")

    async def list_action_runs(
        self,
        repo: str,
        *,
        status: str | None = None,
        branch: str | None = None,
        since: datetime | None = None,
        limit: int = _ACTION_RUN_LIMIT,
    ) -> list[ActionRun]:
        """Seeded runs, newest `id` first, filtered exactly as the real client filters."""
        self._gate("list_action_runs")
        runs = sorted(self._runs.get(repo, []), key=lambda r: r.id, reverse=True)
        if status:
            runs = [r for r in runs if r.conclusion == status or r.status == status]
        if branch is not None:
            runs = [r for r in runs if r.branch == branch]
        if since is not None:
            runs = [r for r in runs if _run_is_newer_than(r, since)]
        return [r.model_copy(deep=True) for r in runs[: max(0, limit)]]

    async def list_action_jobs(self, repo: str, run_id: int) -> list[ActionJob]:
        """Seeded jobs for one run."""
        self._gate("list_action_jobs")
        return [j.model_copy(deep=True) for j in self._jobs.get((repo, run_id), [])]

    async def action_job_log_tail(self, repo: str, run_id: int, job_id: int, lines: int = 200) -> list[str]:
        """The last `lines` seeded log lines for one job."""
        self._gate("action_job_log_tail")
        self._gate(f"action_job_log_tail:{job_id}")
        log = self._logs.get((repo, job_id), [])
        return list(log[-lines:]) if lines > 0 else []

    async def head_sha(self, repo: str, branch: str = "master") -> str:
        """The seeded head sha for a branch (`seed_head_sha`), or a stable stub."""
        self._gate("head_sha")
        return self._heads.get((repo, branch), "0" * 40)

    async def dispatch_workflow(
        self,
        repo: str,
        workflow_id: str,
        *,
        ref: str = "master",
        inputs: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Record the dispatch verbatim and hand back a run whose id increments."""
        self._gate("dispatch_workflow")
        coerced = {str(k): "" if v is None else str(v) for k, v in (inputs or {}).items()}
        self.dispatches.append({"repo": repo, "workflow_id": workflow_id, "ref": ref, "inputs": coerced})
        run_id = self._next_action_run
        self._next_action_run += 1
        run = {
            "id": run_id,
            "status": "queued",
            "conclusion": "",
            "html_url": f"https://gitea.test/{repo}/actions/runs/{run_id}",
        }
        self._action_runs[run_id] = dict(run)
        return run

    def set_workflow_run(self, run_id: int, *, status: str, conclusion: str = "") -> None:
        """Test helper: move a dispatched run along, as the runner would."""
        self._action_runs.setdefault(run_id, {"id": run_id})
        self._action_runs[run_id].update({"status": status, "conclusion": conclusion})

    def seed_head_sha(self, repo: str, branch: str, sha: str) -> None:
        """Test helper: what `head_sha` reports for a branch."""
        self._heads[(repo, branch)] = sha

    async def get_workflow_run(self, repo: str, run_id: int) -> dict[str, Any]:
        """The stored state of a dispatched run."""
        self._gate("get_workflow_run")
        return dict(self._action_runs.get(run_id) or {})

    async def list_releases(self, repo: str, *, limit: int = 100) -> list[dict[str, Any]]:
        """Newest first, as the real API orders them."""
        self._gate("list_releases")
        return [dict(r) for r in self._releases.get(repo, [])[:limit]]

    async def list_all_releases(self, repo: str) -> list[dict[str, Any]]:
        """Full history, newest-first, with no page cap — as the real client reads it."""
        self._gate("list_all_releases")
        return [dict(r) for r in self._releases.get(repo, [])]

    async def create_release(
        self,
        repo: str,
        tag_name: str,
        name: str,
        body: str = "",
        *,
        target_commitish: str | None = None,
    ) -> dict[str, Any]:
        """Create a release; a duplicate tag is a 409, as on the real API."""
        self._gate("create_release")
        for existing in self._releases.get(repo, []):
            if existing["tag_name"] == tag_name:
                raise GiteaError(409, f"Release with tag {tag_name} already exists")
        return self.seed_release(repo, tag_name, target_commitish or "", name=name, body=body)

    async def aclose(self) -> None:
        """No-op, for parity with :class:`GiteaClient`."""
