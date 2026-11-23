"""`ci-failure`: a failed CI run on the default branch becomes a prioritised bug.

docs/AUTOMATIONS.md §5.1. Poll-shaped (every `poll_s`, 120s by default): list
the repo's failed Actions runs, keep the ones on `master` newer than the last
firing, read the tail of each failed job's log, and propose one issue per
distinct failure.

Two rules carry the whole design:

- **Only the default branch.** A PR-branch failure already has an owner — the
  person who opened the PR — and filing a bug for it would turn every red
  push on every feature branch into fleet work. Gitea makes this easy to get
  wrong: it omits `head_branch` entirely on pull-request runs, so a naive
  `run["head_branch"] == "master"` check is right by accident and a naive
  `!= ` check is wrong. `gitea._run_branch` reads the ref out of `path`.
- **The fingerprint, not the run, is the identity.** `sha1(workflow | job |
  normalised first error line)[:12]` is stable across runs, so the same
  failing assertion on ten consecutive merges is one issue with a count, not
  ten issues. That is what makes a two-minute poll safe to leave running.

This originator never writes to Gitea (§2.4): `Reconcile.originate` files,
dedups against `fleet.origins`, and posts the `on_duplicate` comment.
"""

from __future__ import annotations

import hashlib
import re
from datetime import timedelta
from typing import Any

from fleet.gitea import ActionJob, ActionRun
from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

# --------------------------------------------------------------------------- defaults
# Every one of these is a `params:` key. The defaults are also written into
# docs/FLEET_ALGORITHM.md § ci-failure; change them in both places.

#: The only branch whose failures are filed.
DEFAULT_BRANCH = "master"
#: How far back the *first* firing looks, when `schedules.last_fired_at` is NULL.
DEFAULT_LOOKBACK_H = 24
#: Log lines fetched per failed job. The error has to be inside this window.
DEFAULT_LOG_LINES = 200
#: Failed runs pulled per repo per firing (one Gitea page).
DEFAULT_RUN_LIMIT = 50
#: Proposals per firing, across every repo. A firing that wants more is a
#: symptom (a broken runner, not fifty distinct bugs); the excess is logged.
DEFAULT_MAX_PROPOSALS = 10
#: Title budget for the error line, before the ellipsis.
DEFAULT_TITLE_ERROR_CHARS = 80
#: Excerpt window around the first error line, in lines.
DEFAULT_EXCERPT_BEFORE = 5
DEFAULT_EXCERPT_AFTER = 15
#: Labels every proposal carries.
DEFAULT_LABELS = ("bug", "ci-failure", "priority:high", "area:ci")

# --------------------------------------------------------------------------- patterns

#: A line that looks like the failure. Deliberately broad: a miss falls back to
#: the last non-empty line, which is worse but never empty.
_ERROR_RE = re.compile(r"error|Error|FAILED|failed|Traceback|✖|npm ERR|assert")

#: `##[group]` / `##[endgroup]` fold markers. They routinely contain the word
#: "error" (a group *named* "Run tests (errors)") and are never the failure.
_GROUP_RE = re.compile(r"^##\[(?:group|endgroup)\]")

#: Any other `##[...]` annotation — `##[error]`, `##[warning]`. The marker is
#: stripped and the rest of the line is judged on its merits.
_ANNOTATION_RE = re.compile(r"^##\[[a-z]+\]\s*")

#: The RFC-3339 stamp act_runner prefixes to every log line. Left on the wire
#: by `action_job_log_tail` and stripped here, or every title would be a date.
_LOG_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\s")

#: ANSI colour, which act_runner emits freely and which would otherwise end up
#: inside a fingerprint.
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")

# Normalisation, applied in this order. Timestamps first because they contain
# both digit runs and colons; paths before hex/digits because a path is one
# token; hex before digits because a 40-hex sha is also a digit run.
_NORM_TIMESTAMP_RE = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?")
_NORM_PATH_RE = re.compile(r"(?:/tmp|/home)/[^\s'\"]*")
_NORM_HEX_RE = re.compile(r"\b[0-9a-fA-F]{8,}\b")
_NORM_DIGITS_RE = re.compile(r"\d{3,}")

#: Token shapes masked out of every excerpt and title. Anything that reaches a
#: Gitea issue body has left the fleet's control, and act_runner logs echo
#: `git push https://oauth2:<token>@...` on a failed push.
_MASKS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bghp_[A-Za-z0-9]{8,}"), "ghp_***"),
    (re.compile(r"oauth2:[^@\s/]+"), "oauth2:***"),
    # `Authorization: token <t>` / `Authorization: Bearer <t>` — the exact
    # header shape that shows up when a curl in a workflow is logged with -v.
    (re.compile(r"(?i)\bauthorization\s*:\s*(?:token|bearer)?\s*\S+"), "Authorization: ***"),
    (re.compile(r"(?i)\b(api[_-]?key|secret|password|token)(\s*[=:]\s*)\S+"), r"\1\2***"),
    (re.compile(r"\b[0-9a-f]{40}\b"), "***"),
)


def _param(ctx: OriginateContext, key: str, default: Any) -> Any:
    """One `params:` value, falling back to the module default."""
    value = ctx.params.get(key)
    return default if value is None else value


def mask(text: str) -> str:
    """Blank out anything token-shaped. Applied to every line that leaves here."""
    for pattern, replacement in _MASKS:
        text = pattern.sub(replacement, text)
    return text


def clean_line(line: str) -> str:
    """One raw log line as a human would read it: no timestamp, no ANSI, no fold marker."""
    line = _LOG_TS_RE.sub("", line)
    line = _ANSI_RE.sub("", line)
    return line.rstrip()


def normalise(line: str) -> str:
    """Strip everything that differs between two occurrences of the same failure.

    Digit runs of 3+ become `N`, hex ids of 8+ become `H`, ISO timestamps
    become `T`, and `/tmp/...` / `/home/...` paths become `P` — the four things
    that change every run (a port, a container id, a clock, a workspace dir)
    and that would otherwise give one bug a new fingerprint every merge.
    """
    text = _NORM_TIMESTAMP_RE.sub("T", line)
    text = _NORM_PATH_RE.sub("P", text)
    text = _NORM_HEX_RE.sub("H", text)
    text = _NORM_DIGITS_RE.sub("N", text)
    return re.sub(r"\s+", " ", text).strip()


def is_error_line(line: str) -> bool:
    """Whether `first_error_line` would pick `line` on its merits, not as the fallback.

    `first_error_line` never returns empty for a non-empty log: with no
    error-looking line it hands back the last one. A caller comparing two logs
    by their error line (`fleet.issue_dedup`) has to know which case it got,
    or two unrelated bodies that end in the same boilerplate would match.
    """
    return bool(_ERROR_RE.search(line))


def first_error_line(lines: list[str]) -> tuple[str, int]:
    """The first error-looking line in the tail, and its index.

    Falls back to the last non-empty line, which is what a human scrolls to
    when nothing matches. Returns `("", -1)` for an empty log.
    """
    cleaned = [clean_line(line) for line in lines]
    for index, line in enumerate(cleaned):
        if not line.strip() or _GROUP_RE.match(line.strip()):
            continue
        candidate = _ANNOTATION_RE.sub("", line.strip())
        if candidate and _ERROR_RE.search(candidate):
            return candidate, index
    for index in range(len(cleaned) - 1, -1, -1):
        if cleaned[index].strip():
            return cleaned[index].strip(), index
    return "", -1


def fingerprint(workflow: str, job: str, error: str) -> str:
    """`sha1(workflow | job | normalised error)[:12]` — the dedup key."""
    raw = f"{workflow}|{job}|{normalise(error)}"
    return hashlib.sha1(raw.encode("utf-8", "replace")).hexdigest()[:12]


def _ellipsis(text: str, limit: int) -> str:
    """`text` cut to `limit` characters, with a trailing ellipsis when it was cut."""
    return text if len(text) <= limit else text[: max(0, limit - 1)].rstrip() + "…"


def _excerpt(lines: list[str], index: int, before: int, after: int) -> str:
    """The masked log window around the error line, oldest first."""
    cleaned = [clean_line(line) for line in lines]
    if index < 0:
        window = cleaned[-(before + after + 1) :]
    else:
        window = cleaned[max(0, index - before) : index + after + 1]
    return "\n".join(mask(line) for line in window).strip()


@register("ci_failure")
class CIFailureOriginator:
    """Failed `master` CI runs -> one prioritised bug per distinct failure."""

    name = "ci_failure"

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        """Every distinct failure seen since `ctx.since`, newest first, capped."""
        branch = str(_param(ctx, "branch", DEFAULT_BRANCH))
        lookback_h = int(_param(ctx, "lookback_h", DEFAULT_LOOKBACK_H))
        max_proposals = int(_param(ctx, "max_proposals", DEFAULT_MAX_PROPOSALS))
        since = ctx.since if ctx.since is not None else ctx.now - timedelta(hours=lookback_h)

        proposals: list[Proposal] = []
        seen: set[str] = set()
        for repo in ctx.repos:
            try:
                found = await self._repo_failures(ctx, repo, branch=branch, since=since)
            except Exception as exc:  # one sick repo must not silence the others
                ctx.log.warning("ci_failure: %s: listing runs failed: %s", repo, exc)
                continue
            for proposal in found:
                if proposal.key in seen:
                    continue
                seen.add(proposal.key)
                proposals.append(proposal)

        if len(proposals) > max_proposals:
            ctx.log.warning(
                "ci_failure: %d distinct failures, filing the newest %d (max_proposals)",
                len(proposals),
                max_proposals,
            )
            proposals = proposals[:max_proposals]
        return proposals

    async def _repo_failures(
        self,
        ctx: OriginateContext,
        repo: str,
        *,
        branch: str,
        since: Any,
    ) -> list[Proposal]:
        """Proposals for one repo, newest run first."""
        runs = await ctx.gitea.list_action_runs(
            repo,
            status="failure",
            branch=branch,
            since=since,
            limit=int(_param(ctx, "run_limit", DEFAULT_RUN_LIMIT)),
        )
        out: list[Proposal] = []
        for run in runs:
            try:
                jobs = await ctx.gitea.list_action_jobs(repo, run.id)
            except Exception as exc:
                ctx.log.warning("ci_failure: %s run %s: listing jobs failed: %s", repo, run.id, exc)
                continue
            for job in jobs:
                if job.conclusion != "failure":
                    continue
                try:
                    proposal = await self._job_proposal(ctx, repo, run, job)
                except Exception as exc:
                    # A single unreadable log is not worth losing the other
                    # failed jobs of the same run, let alone the other runs.
                    ctx.log.warning(
                        "ci_failure: %s run %s job %s (%s): log unreadable: %s", repo, run.id, job.id, job.name, exc
                    )
                    continue
                out.append(proposal)
        return out

    async def _job_proposal(
        self,
        ctx: OriginateContext,
        repo: str,
        run: ActionRun,
        job: ActionJob,
    ) -> Proposal:
        """One failed job -> one :class:`Proposal`."""
        lines = await ctx.gitea.action_job_log_tail(
            repo, run.id, job.id, int(_param(ctx, "log_lines", DEFAULT_LOG_LINES))
        )
        error, index = first_error_line(list(lines))
        key = fingerprint(run.workflow, job.name, error)
        masked_error = mask(error)
        title_chars = int(_param(ctx, "title_error_chars", DEFAULT_TITLE_ERROR_CHARS))
        title = (
            f"CI: {run.workflow}/{job.name} failed on {run.branch or '?'}"
            f" — {_ellipsis(masked_error, title_chars) or 'no error line in the log tail'}"
        )
        excerpt = _excerpt(
            list(lines),
            index,
            int(_param(ctx, "excerpt_before", DEFAULT_EXCERPT_BEFORE)),
            int(_param(ctx, "excerpt_after", DEFAULT_EXCERPT_AFTER)),
        )
        labels = list(_param(ctx, "labels", list(DEFAULT_LABELS)))
        return Proposal(
            title=title,
            body=self._body(ctx, repo, run, job, key=key, error=masked_error, excerpt=excerpt),
            labels=labels,
            key=key,
            repo=repo,
            on_duplicate="comment",
            comment=f"Failed again: {run.html_url} (commit `{run.head_sha[:8]}`)",
        )

    @staticmethod
    def _body(
        ctx: OriginateContext,
        repo: str,
        run: ActionRun,
        job: ActionJob,
        *,
        key: str,
        error: str,
        excerpt: str,
    ) -> str:
        """The issue body: where it failed, on what commit, and what it said."""
        base = str(getattr(ctx.cfg.gitea, "url", "") or "").rstrip("/")
        commit_url = f"{base}/{repo}/commit/{run.head_sha}" if base and run.head_sha else ""
        commit = f"[`{run.head_sha[:8]}`]({commit_url})" if commit_url else f"`{run.head_sha[:8]}`"
        seen = ctx.now.isoformat(timespec="seconds")
        return "\n".join(
            [
                f"CI failed on `{run.branch or '?'}` in `{repo}`.",
                "",
                f"- **Run**: {run.html_url} (run #{run.run_number}, event `{run.event}`)",
                f"- **Job**: `{run.workflow}` / `{job.name}` — {job.html_url}",
                f"- **Commit**: {commit} — {run.title}",
                f"- **Author**: `{run.actor or 'unknown'}`",
                f"- **First error line**: `{error or '(none — fell through to the log tail)'}`",
                f"- **Fingerprint**: `{key}`",
                f"- **First seen**: {seen} · **Last seen**: {seen} · **Count**: 1",
                "",
                "Log excerpt (tail of the failed job, secrets masked):",
                "",
                "```text",
                excerpt or "(the job produced no log output)",
                "```",
                "",
                "<sub>Filed by the fleet `ci-failure` originator. Repeat failures with this "
                "fingerprint bump the count and comment here instead of opening a new issue.</sub>",
            ]
        )


__all__ = [
    "CIFailureOriginator",
    "clean_line",
    "fingerprint",
    "first_error_line",
    "is_error_line",
    "mask",
    "normalise",
]
