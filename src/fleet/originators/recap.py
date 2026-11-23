"""`recap` — the morning brief (AUTOMATIONS.md §5.3).

Fires at 07:00 America/Denver and files one `fleet:recap` issue whose body is
**the facts, already gathered**: runs that moved, PRs that merged, issues that
were opened and by what, questions still waiting, tokens spent, prod health.
The pod that picks that issue up writes prose over those tables and nothing
else, which is the whole design — a model asked to both gather and summarise
gathers badly and then summarises its own mistakes confidently.

Everything here is host-side and read-only. One exception is deliberate and
narrow: the rolling "Daily recaps" issue is *ensured* (found, else created) so
the day's body can name its number. It is infrastructure for the proposal
rather than work, and it must never carry a trigger label — which is exactly
what filing it as a `Proposal` would do.
"""

from __future__ import annotations

import logging
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from fleet.model import EventKind
from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

log = logging.getLogger("fleet.originators.recap")

#: The window a recap covers, in hours, when `params.window_h` says nothing.
DEFAULT_WINDOW_H = 24

#: Most `attempt.end`/`merge` events one recap reads back. A fleet that closed
#: more than this in a day has a bigger problem than an incomplete recap, and
#: the body says the cap was hit rather than quietly under-reporting.
DEFAULT_MAX_EVENTS = 2000

#: Most PRs pulled per repo before filtering on `merged_at`.
DEFAULT_PR_LIMIT = 100

#: The rolling issue every day's brief is also posted to.
ROLLUP_TITLE = "Daily recaps"

#: The day's own issue. Kept as a format string because the originator files it
#: and `gather_issues` has to recognise it again the next morning.
TITLE_FMT = "Fleet recap {date}"
_TITLE_RE = re.compile(r"^Fleet recap \d{4}-\d{2}-\d{2}$")

#: Where the recap issue lands when the automation names no repo. The fleet's
#: own repo, not corner's: a recap is fleet bookkeeping, and filing it in the
#: product repo puts a daily non-bug in the product backlog.
DEFAULT_REPO = "cornerstone/fleet"

#: Marker the loop writes into an originator-filed issue body (§2.2). It is the
#: primary way a recap tells "the fleet found this" from "a human filed this".
ORIGIN_MARKER_RE = re.compile(r"<!--\s*fleet:origin\s+(\S+)\s+(\S+?)\s*-->")

#: Fallback classification for issues filed before the marker existed, or by an
#: originator whose proposal did not carry one: the labels §5.1/§5.2/§5.4/§5.6
#: say each originator sets.
ORIGINATOR_LABELS: dict[str, str] = {
    "ci-failure": "ci-failure",
    "source:telemetry": "logsweep",
    "source:uitest": "uitest",
    "source:triage": "triage",
}

#: Where a route name hides in a corner log line, best effort, in order.
ROUTE_RES = (
    re.compile(r"\broute=([^\s\"]+)"),
    re.compile(r"\bpath=([^\s\"]+)"),
    re.compile(r"\"(?:GET|POST|PUT|PATCH|DELETE|HEAD) (\S+)"),
)

#: The prod streams §5.2 fixed on. Overridable per automation (`params.loki_selector`).
DEFAULT_LOKI_SELECTOR = '{host="corn3r-ingest", unit=~"corner-client.service|corner-mcp.service|dagster.*"}'
_LOKI_5XX = r"status=5\\d\\d"
_LOKI_ERROR = r"(?i)error|traceback|exception"


# --------------------------------------------------------------------- facts


@dataclass
class RunFact:
    run_id: str
    repo: str
    issue: int
    workflow: str
    state: str
    opened: bool
    merged: bool
    note: str = ""


@dataclass
class PrFact:
    repo: str
    number: int
    title: str
    author: str
    merged_at: str


@dataclass
class IssueFact:
    repo: str
    number: int
    title: str
    #: The originator that filed it, or `""` when a human did.
    originator: str
    author: str


@dataclass
class QuestionFact:
    qid: str
    summary: str
    asked_at: str
    ttl_h: float
    overdue: bool


@dataclass
class Health:
    """Prod health for the window, or why there is none."""

    available: bool
    reason: str = ""
    lines_5xx: int = 0
    lines_error: int = 0
    top_route: str = ""
    top_route_hits: int = 0


@dataclass
class RecapFacts:
    date: str
    since: datetime
    until: datetime
    timezone: str
    repos: list[str] = field(default_factory=list)
    runs: list[RunFact] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    prs: list[PrFact] = field(default_factory=list)
    issues: list[IssueFact] = field(default_factory=list)
    questions: list[QuestionFact] = field(default_factory=list)
    tokens: list[dict[str, Any]] = field(default_factory=list)
    health: Health = field(default_factory=lambda: Health(available=False, reason="not queried"))
    rollup_issue: int | None = None
    truncated: list[str] = field(default_factory=list)
    gaps: list[str] = field(default_factory=list)


# --------------------------------------------------------------------- helpers


def window(now: datetime, hours: int, tz: ZoneInfo) -> tuple[datetime, datetime]:
    """`[since, until)` — the `hours` ending at `now`, expressed in `tz`.

    The window is pinned to `now` rather than to the last firing on purpose: a
    recap that silently covers three days because fleetd was down reads exactly
    like a recap of one, and nobody re-checks the header. A missed firing shows
    up as a `gaps` line instead.
    """
    until = now.astimezone(tz)
    return until - timedelta(hours=hours), until


def _parse_ts(raw: str | None) -> datetime | None:
    """A Gitea ISO-8601 string as an aware datetime, or None."""
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _in_window(ts: datetime | None, since: datetime, until: datetime) -> bool:
    return ts is not None and since <= ts < until


def _one_line(text: str | None, limit: int = 140) -> str:
    """A reason as one table cell: no newlines, no pipes, bounded."""
    flat = " ".join(str(text or "").split()).replace("|", "/")
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _issue_url(base: str, repo: str, number: int) -> str:
    return f"{base.rstrip('/')}/{repo}/issues/{number}"


def classify_issue(body: str, labels: list[str]) -> str:
    """Which originator filed this issue; `""` for a human.

    The `<!-- fleet:origin … -->` marker is the authority because it is written
    by the loop and cannot be applied by hand in passing; labels are the
    fallback for issues filed before it, and a human who happens to label an
    issue `ci-failure` is a rare and harmless misread.
    """
    match = ORIGIN_MARKER_RE.search(body or "")
    if match:
        return match.group(1)
    for label in labels or []:
        if label in ORIGINATOR_LABELS:
            return ORIGINATOR_LABELS[label]
        if label.startswith("fleet:"):
            return label.split(":", 1)[1]
    return ""


def is_recap_bookkeeping(title: str) -> bool:
    """Is this issue the recap's own paperwork rather than something found?

    Yesterday's recap and the rolling log are issues the recap itself opened,
    and they turn up in tomorrow's "issues opened" window like any other. Left
    in, the brief's *Found* block reports the fleet as having found a recap.
    """
    name = (title or "").strip()
    return name == ROLLUP_TITLE or bool(_TITLE_RE.match(name))


# --------------------------------------------------------------------- gathering


async def gather_runs(
    ctx: OriginateContext, since: datetime, until: datetime, max_events: int
) -> tuple[list[RunFact], dict[str, int], list[str]]:
    """Runs that moved in the window, their final state, and one-line reasons."""
    truncated: list[str] = []
    runs = await ctx.store.list_runs_window(since, until)
    events = await ctx.store.list_events(kind=[EventKind.ATTEMPT_END, EventKind.MERGE], since=since, limit=max_events)
    if len(events) >= max_events:
        truncated.append(f"run events capped at {max_events}")

    merged_runs: set[str] = set()
    rejected_runs: set[str] = set()
    notes: dict[str, str] = {}
    for ev in events:  # newest first, so the first note per run wins
        if ev.ts >= until:
            continue
        run_id = str(ev.payload.get("run") or "")
        if not run_id:
            continue
        if ev.kind == EventKind.MERGE:
            merged_runs.add(run_id)
            continue
        if str(ev.payload.get("outcome") or "") == "rejected":
            rejected_runs.add(run_id)
        notes.setdefault(run_id, _one_line(ev.payload.get("reason")))

    facts: list[RunFact] = []
    counts: Counter[str] = Counter()
    for run in runs:
        opened = _in_window(run.created_at, since, until)
        closed = _in_window(run.closed_at, since, until)
        state = "rejected" if run.id in rejected_runs else str(run.state)
        facts.append(
            RunFact(
                run_id=run.id,
                repo=run.repo,
                issue=run.issue,
                workflow=run.workflow,
                state=state,
                opened=opened,
                merged=run.id in merged_runs,
                note=notes.get(run.id, ""),
            )
        )
        if opened:
            counts["opened"] += 1
        if closed or state == "rejected":
            counts[state] += 1
    counts["merged"] = len(merged_runs)
    return facts, dict(counts), truncated


async def gather_prs(
    ctx: OriginateContext, repos: list[str], since: datetime, until: datetime, limit: int
) -> tuple[list[PrFact], list[str]]:
    """PRs merged in the window, per repo. A repo that errors is named, not dropped."""
    out: list[PrFact] = []
    gaps: list[str] = []
    for repo in repos:
        try:
            pulls = await ctx.gitea.list_pulls(repo, state="closed", limit=limit)
        except Exception as exc:  # noqa: BLE001 - one bad repo must not lose the recap
            gaps.append(f"merged PRs for {repo}: {type(exc).__name__}: {exc}")
            continue
        for pr in pulls:
            merged_at = _parse_ts(pr.merged_at)
            if not pr.merged or not _in_window(merged_at, since, until):
                continue
            out.append(
                PrFact(
                    repo=repo,
                    number=pr.number,
                    title=_one_line(pr.title),
                    author=pr.user or "unknown",
                    merged_at=pr.merged_at,
                )
            )
    out.sort(key=lambda p: p.merged_at, reverse=True)
    return out, gaps


async def gather_issues(
    ctx: OriginateContext, repos: list[str], since: datetime, until: datetime
) -> tuple[list[IssueFact], list[str]]:
    """Issues opened in the window, tagged with the originator that filed them."""
    out: list[IssueFact] = []
    gaps: list[str] = []
    for repo in repos:
        try:
            floor = since.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            issues = await ctx.gitea.list_issues(repo, state="all", since=floor)
        except TypeError:
            # A Gitea implementation without the `since` filter (pre-#162 fakes).
            issues = await ctx.gitea.list_issues(repo, state="all")
        except Exception as exc:  # noqa: BLE001
            gaps.append(f"issues for {repo}: {type(exc).__name__}: {exc}")
            continue
        for issue in issues:
            if not _in_window(_parse_ts(issue.created_at), since, until):
                continue
            if is_recap_bookkeeping(issue.title):
                continue
            out.append(
                IssueFact(
                    repo=repo,
                    number=issue.number,
                    title=_one_line(issue.title),
                    originator=classify_issue(issue.body, issue.labels),
                    author=issue.user or "unknown",
                )
            )
    return out, gaps


async def gather_questions(ctx: OriginateContext, now: datetime) -> list[QuestionFact]:
    """Every question still waiting on a human, newest first, with its TTL."""
    out: list[QuestionFact] = []
    for q in await ctx.store.list_open_questions():
        deadline = q.ts + timedelta(seconds=int(q.ttl_s or 0))
        remaining = (deadline - now).total_seconds()
        out.append(
            QuestionFact(
                qid=q.qid,
                summary=_one_line(q.summary),
                asked_at=q.ts.astimezone(now.tzinfo).strftime("%Y-%m-%d %H:%M"),
                ttl_h=round(remaining / 3600, 1),
                overdue=remaining <= 0,
            )
        )
    return out


async def gather_health(ctx: OriginateContext, since: datetime, until: datetime) -> Health:
    """Prod 5xx/error counts and the worst route, from Loki.

    Telemetry is the one fact source the recap does not own, so it is also the
    only one allowed to be missing: any failure degrades to `unavailable` with
    the reason attached, and the pod is told to say so rather than to infer
    that prod was quiet.

    WP-C2 lands `fleet.loki.LokiClient` and the `loki.query` tool; when it does,
    this becomes a call into that client. Until then it is one bounded httpx
    query per number, which is exactly what the client will wrap.
    """
    url = (ctx.cfg.telemetry.loki_url or "").strip()
    if not url:
        return Health(available=False, reason="telemetry.loki_url is not configured")
    params = ctx.params
    selector = str(params.get("loki_selector") or DEFAULT_LOKI_SELECTOR)
    max_lines = int(params.get("loki_max_lines") or ctx.cfg.telemetry.max_lines)
    span = max(1, int((until - since).total_seconds()))
    try:
        async with httpx.AsyncClient(timeout=ctx.cfg.telemetry.timeout_s) as client:
            n_5xx = await _loki_count(client, url, f'sum(count_over_time({selector} |~ "{_LOKI_5XX}"[{span}s]))', until)
            n_err = await _loki_count(
                client, url, f'sum(count_over_time({selector} |~ "{_LOKI_ERROR}"[{span}s]))', until
            )
            lines = await _loki_lines(client, url, f'{selector} |~ "{_LOKI_5XX}"', since, until, max_lines)
    except Exception as exc:  # noqa: BLE001 - prod health is never worth a failed recap
        log.warning("recap: loki unavailable: %s", exc)
        return Health(available=False, reason=f"{type(exc).__name__}: {exc}"[:200])
    route, hits = top_route(lines)
    return Health(available=True, lines_5xx=n_5xx, lines_error=n_err, top_route=route, top_route_hits=hits)


async def _loki_count(client: httpx.AsyncClient, base: str, query: str, at: datetime) -> int:
    resp = await client.get(
        f"{base.rstrip('/')}/loki/api/v1/query",
        params={"query": query, "time": str(int(at.timestamp() * 1e9))},
    )
    resp.raise_for_status()
    result = ((resp.json() or {}).get("data") or {}).get("result") or []
    total = 0.0
    for series in result:
        value = series.get("value") or []
        if len(value) == 2:
            total += float(value[1])
    return int(total)


async def _loki_lines(
    client: httpx.AsyncClient, base: str, query: str, since: datetime, until: datetime, limit: int
) -> list[str]:
    resp = await client.get(
        f"{base.rstrip('/')}/loki/api/v1/query_range",
        params={
            "query": query,
            "start": str(int(since.timestamp() * 1e9)),
            "end": str(int(until.timestamp() * 1e9)),
            "limit": str(limit),
            "direction": "backward",
        },
    )
    resp.raise_for_status()
    out: list[str] = []
    for stream in ((resp.json() or {}).get("data") or {}).get("result") or []:
        for entry in stream.get("values") or []:
            if len(entry) == 2:
                out.append(str(entry[1]))
    return out


def top_route(lines: list[str]) -> tuple[str, int]:
    """The route appearing in most of `lines`, and how often. `("", 0)` for none."""
    counter: Counter[str] = Counter()
    for line in lines:
        for pattern in ROUTE_RES:
            match = pattern.search(line)
            if match:
                counter[match.group(1)] += 1
                break
    if not counter:
        return "", 0
    route, hits = counter.most_common(1)[0]
    return route, hits


async def ensure_rollup(ctx: OriginateContext, repo: str) -> int | None:
    """The number of the open rolling "Daily recaps" issue, creating it once.

    `create_issue` dedups on normalised title among open issues, and this looks
    first anyway, so a fleet that restarts mid-firing does not get a second one.
    A configured `params.rollup_issue` wins and skips the lookup entirely.
    """
    configured = ctx.params.get("rollup_issue")
    if configured:
        return int(configured)
    try:
        for issue in await ctx.gitea.list_issues(repo, state="open"):
            if issue.title.strip().lower() == ROLLUP_TITLE.lower():
                return issue.number
        created = await ctx.gitea.create_issue(
            repo,
            title=ROLLUP_TITLE,
            body=(
                "Rolling log of the fleet's morning recaps (AUTOMATIONS.md §5.3).\n\n"
                "Each day's brief is posted here as a comment as well as on that "
                "day's own `fleet:recap` issue. Deliberately carries no trigger "
                "label: this issue is a place to write, not work to do."
            ),
        )
    except Exception as exc:  # noqa: BLE001 - a missing rollup is a degraded recap, not a failed one
        log.warning("recap: could not ensure the rollup issue in %s: %s", repo, exc)
        return None
    return created.number


# --------------------------------------------------------------------- rendering


def _table(header: list[str], rows: list[list[str]], empty: str) -> list[str]:
    if not rows:
        return [f"_{empty}_", ""]
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(row) + " |" for row in rows]
    out.append("")
    return out


def render(facts: RecapFacts, gitea_url: str) -> str:
    """The issue body: every claim the pod may make, as a row it can point at."""
    fmt = "%Y-%m-%d %H:%M"
    rollup = (
        f"#{facts.rollup_issue}"
        if facts.rollup_issue
        else f"none — find or open the issue titled {ROLLUP_TITLE!r}"
    )
    lines = [
        f"<!-- fleet:recap {facts.date} -->",
        f"Window: {facts.since.strftime(fmt)} → {facts.until.strftime(fmt)} {facts.timezone}.",
        f"Repos: {', '.join(facts.repos) or 'none configured'}.",
        f"Rollup issue: {rollup}.",
        "",
        "These tables are the whole record for the window. Write the brief from them and from nothing else.",
        "",
        "## Runs",
        "",
    ]
    order = ["opened", "done", "merged", "parked", "declined", "rejected", "escalated"]
    tally = " · ".join(f"{k} {facts.counts.get(k, 0)}" for k in order)
    lines += [tally, ""]
    lines += _table(
        ["run", "issue", "workflow", "state", "note"],
        [
            [
                f"`{r.run_id}`",
                f"[{r.repo}#{r.issue}]({_issue_url(gitea_url, r.repo, r.issue)})",
                r.workflow,
                r.state + (" (merged)" if r.merged and r.state != "merged" else ""),
                r.note or "—",
            ]
            for r in facts.runs
        ],
        "No run moved in this window.",
    )

    lines += ["## PRs merged", ""]
    lines += _table(
        ["repo", "PR", "title", "author"],
        [[p.repo, f"#{p.number}", p.title, p.author] for p in facts.prs],
        "No PR merged in this window.",
    )

    by_fleet = [i for i in facts.issues if i.originator]
    by_human = [i for i in facts.issues if not i.originator]
    lines += ["## Issues opened", ""]
    lines += [f"by the fleet {len(by_fleet)} · by humans {len(by_human)}", ""]
    lines += _table(
        ["repo", "issue", "title", "opened by"],
        [
            [
                i.repo,
                f"[#{i.number}]({_issue_url(gitea_url, i.repo, i.number)})",
                i.title,
                f"originator `{i.originator}`" if i.originator else f"human `{i.author}`",
            ]
            for i in facts.issues
        ],
        "No issue opened in this window.",
    )

    lines += ["## Questions waiting", ""]
    lines += _table(
        ["qid", "asked", "ttl left", "summary"],
        [
            [f"`{q.qid}`", q.asked_at, "overdue" if q.overdue else f"{q.ttl_h}h", q.summary or "—"]
            for q in facts.questions
        ],
        "No question is waiting.",
    )

    lines += ["## Tokens", ""]
    rows = []
    for row in facts.tokens:
        cost = row.get("cost_usd")
        rows.append(
            [
                str(row["tier"]),
                f"{row['in']:,}",
                f"{row['out']:,}",
                f"{row['cache']:,}",
                f"{row['total']:,}",
                f"${cost:,.2f}" if cost is not None else "not recorded",
            ]
        )
    lines += _table(["tier", "in", "out", "cache", "total", "cost"], rows, "No tokens were spent.")

    lines += ["## Prod health", ""]
    if facts.health.available:
        top = (
            f"{facts.health.top_route} ({facts.health.top_route_hits})" if facts.health.top_route else "none identified"
        )
        lines += [
            f"5xx lines {facts.health.lines_5xx:,} · error lines {facts.health.lines_error:,} · "
            f"top failing route {top}",
            "",
        ]
    else:
        lines += [f"telemetry: unavailable — {facts.health.reason}", ""]

    if facts.truncated or facts.gaps:
        lines += ["## Gaps in this recap", ""]
        lines += [f"- {g}" for g in facts.truncated + facts.gaps]
        lines += [""]
    return "\n".join(lines).rstrip() + "\n"


# --------------------------------------------------------------------- originator


@register("recap")
class RecapOriginator:
    """Files one `Fleet recap <date>` issue per day, facts already in the body."""

    name = "recap"

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        params = ctx.params
        tz = ctx.cfg.tzinfo
        hours = int(params.get("window_h") or DEFAULT_WINDOW_H)
        since, until = window(ctx.now, hours, tz)
        repo = ctx.repo or DEFAULT_REPO
        repos = ctx.repos or ctx.cfg.repo_names or [repo]

        facts = RecapFacts(
            date=until.strftime("%Y-%m-%d"),
            since=since,
            until=until,
            timezone=ctx.cfg.timezone,
            repos=repos,
        )
        facts.runs, facts.counts, facts.truncated = await gather_runs(
            ctx, since, until, int(params.get("max_events") or DEFAULT_MAX_EVENTS)
        )
        facts.prs, pr_gaps = await gather_prs(ctx, repos, since, until, int(params.get("pr_limit") or DEFAULT_PR_LIMIT))
        facts.issues, issue_gaps = await gather_issues(ctx, repos, since, until)
        facts.questions = await gather_questions(ctx, until)
        facts.tokens = await ctx.store.budget_by_tier(since, until)
        facts.health = await gather_health(ctx, since, until)
        facts.rollup_issue = await ensure_rollup(ctx, repo)
        facts.gaps = pr_gaps + issue_gaps
        if ctx.since is not None and ctx.since < since:
            facts.gaps.append(
                f"the previous firing was {ctx.since.astimezone(tz):%Y-%m-%d %H:%M} — "
                f"anything between then and the window start is in no recap"
            )

        return [
            Proposal(
                title=TITLE_FMT.format(date=facts.date),
                body=render(facts, ctx.cfg.gitea.url),
                labels=["fleet:recap"],
                key=f"recap:{facts.date}",
                repo=repo,
                on_duplicate="ignore",
            )
        ]


__all__ = [
    "DEFAULT_LOKI_SELECTOR",
    "DEFAULT_REPO",
    "DEFAULT_MAX_EVENTS",
    "DEFAULT_PR_LIMIT",
    "DEFAULT_WINDOW_H",
    "Health",
    "IssueFact",
    "PrFact",
    "QuestionFact",
    "ROLLUP_TITLE",
    "TITLE_FMT",
    "RecapFacts",
    "RecapOriginator",
    "RunFact",
    "classify_issue",
    "ensure_rollup",
    "gather_health",
    "gather_issues",
    "gather_prs",
    "gather_questions",
    "gather_runs",
    "is_recap_bookkeeping",
    "render",
    "top_route",
    "window",
]
