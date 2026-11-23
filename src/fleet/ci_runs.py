"""Reading an Actions run the way a human reads it: which jobs really failed, and what they said.

Two questions live here, and both are answered from *jobs*, never from the
combined commit status:

- **Is this run green?** Gitea folds a run into one commit status, and that
  status reads `failure` when any job did not succeed — including a job that
  was *cancelled* because an earlier gate skipped it. On 2026-09-06 that made
  green corner PRs look red: `deploy-staging` and `deploy-prod` are cancelled
  by design on a PR run, and the combined status inherited it (corner#1574 fixed
  the cause; this reader stays robust against it). So a failure whose only
  failing jobs are cancelled `deploy-*` / `rollback-*` jobs is a green run.
- **What broke?** `log_excerpt` is the sixty lines a human would scroll to: the
  window around the *last* `FAIL|Error|exitcode` line in the job's log tail.
  During the 2026-09-06 sweep that excerpt was the whole diagnosis every time,
  which is why it is fed to the fixer's prompt rather than left in a web UI.
- **Is this run about the branch at all?** Only a `push` run says whether the
  base is green. On 2026-09-17 corner's master carried a green push run (4538)
  and a failed `schedule` run (4539) on the *same* sha, and the red-master gate
  read the schedule run: `MERGES WITHHELD` for hours over a probe that never
  gates a merge. `is_push_run` is the filter the merge watch applies.
- **Is the code proven even though the release is not?** On 2026-09-23 corner's
  `release-complete` job exited 3 on master runs 6732 and 6739 because
  `deploy-prod` reported `dagster_result=deferred`: `deploy-dagster.sh` refused
  to restart Dagster while the nightly business-web crawl was in flight. Every
  test and build job was green and `deploy-prod` itself succeeded, yet the
  red-master gate withheld every merge for hours. A run whose only failing jobs
  are release-completion gates (`RELEASE_GATE_JOB_RE`), with every `deploy-*`
  job a success, is green for the base gate. A failed deploy or any other failed
  job still reds it. And the documented recovery lever — a `workflow_dispatch`
  of the same workflow on the base branch, which runs the full pipeline
  including deploys — could never clear the gate, because only `push` runs were
  read. `is_base_verdict_run` accepts that dispatch (never a `schedule`) for the
  red-base refresh.

Secrets are masked on the way out (`mask`): everything here ends up in a Gitea
comment or a pod's context pack, both outside the fleet's control.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from typing import Any

#: Jobs whose *cancellation* never means the run failed. A deploy job that was
#: cancelled ran no code and changed nothing; a deploy job that genuinely
#: `failure`s still reds the run.
DEPLOY_JOB_RE = re.compile(r"^(deploy|rollback)[-_]", re.IGNORECASE)

#: Release-completion gate jobs: they fail when the deploy succeeded but the
#: release is not finished (corner's `release-complete` exits 3 on a deferred
#: Dagster reload, 2026-09-23). Their failure alone does not red the base when
#: every `deploy-*` job succeeded — the code is proven, only the rollout waits.
RELEASE_GATE_JOB_RE = re.compile(r"^release[-_]complete$", re.IGNORECASE)

#: The deploy jobs proper (not `rollback-*`) whose success proves the release ran.
_DEPLOY_ONLY_RE = re.compile(r"^deploy[-_]", re.IGNORECASE)

#: Conclusions that are not a failure on any job.
OK_CONCLUSIONS = frozenset({"success", "skipped", "neutral"})

#: What a failing line looks like. Deliberately three anchors and no more:
#: the issue that asked for this named them (`FAIL|Error|exitcode`), and a
#: broader pattern matches the runner's own chatter.
ERROR_RE = re.compile(r"FAIL|Error|error:|exitcode|exit code", re.IGNORECASE)

#: Lines kept after the matched error line, inside the `limit` budget. A test
#: runner prints the assertion first and the summary after, so the window is
#: mostly *before* the match but never only before it.
EXCERPT_AFTER = 10

#: Default excerpt size (issue #200: "the last 60 lines around FAIL|Error|exitcode").
DEFAULT_EXCERPT_LINES = 60

_LOG_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\s")
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_GROUP_RE = re.compile(r"^##\[(?:group|endgroup)\]")

#: Token shapes blanked out of anything that leaves this module. act_runner
#: echoes `git push https://oauth2:<token>@…` on a failed push.
_MASKS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bghp_[A-Za-z0-9]{8,}"), "ghp_***"),
    (re.compile(r"oauth2:[^@\s/]+"), "oauth2:***"),
    (re.compile(r"(?i)\bauthorization\s*:\s*(?:token|bearer)?\s*\S+"), "Authorization: ***"),
    (re.compile(r"(?i)\b(api[_-]?key|secret|password|token)(\s*[=:]\s*)\S+"), r"\1\2***"),
)


def mask(text: str) -> str:
    """Blank out anything token-shaped."""
    for pattern, replacement in _MASKS:
        text = pattern.sub(replacement, text)
    return text


def clean_line(line: str) -> str:
    """One raw log line as a human would read it: no runner timestamp, no ANSI."""
    return _ANSI_RE.sub("", _LOG_TS_RE.sub("", line)).rstrip()


def is_deploy_job(name: str) -> bool:
    """Is this one of the `deploy-*` / `rollback-*` jobs a PR run cancels by design?"""
    return bool(DEPLOY_JOB_RE.match(str(name or "").strip()))


def is_release_gate_job(name: str) -> bool:
    """Is this a release-completion gate (`release-complete`), not a test or deploy?"""
    return bool(RELEASE_GATE_JOB_RE.match(str(name or "").strip()))


#: The one Actions event whose run is the verdict on a *merge*. A `schedule`
#: run (llm-path-probe, deploy-test on corner) runs a different workflow, often
#: on the same sha, and its verdict says nothing about the code that was just
#: merged.
PUSH_EVENT = "push"

#: A manual dispatch on the base branch: corner's documented recovery lever,
#: which runs the full CI *including deploys* on the tip (2026-09-23).
DISPATCH_EVENT = "workflow_dispatch"


def _event(run: Any) -> str:
    return str(getattr(run, "event", "") or "").lower()


def is_push_run(run: Any) -> bool:
    """Is this the run that a push to the branch produced, not a schedule or dispatch?"""
    return _event(run) == PUSH_EVENT


def is_base_verdict_run(run: Any, workflows: Iterable[str] | None = None) -> bool:
    """May this run clear a red base? A push run, or a dispatch of the base's own workflow.

    `workflows` names the workflows whose dispatch counts (the red push run's
    `ci`): a dispatch of some *other* workflow — a probe, a rollback — says
    nothing about the base. With `workflows` omitted any dispatch counts. A
    `schedule` run never does (2026-09-17).
    """
    event = _event(run)
    if event == PUSH_EVENT:
        return True
    if event != DISPATCH_EVENT:
        return False
    if workflows is None:
        return True
    return str(getattr(run, "workflow", "") or "") in set(workflows)


def job_failed(job: Any) -> bool:
    """Did this job really fail?

    A cancelled `deploy-*` / `rollback-*` job did not: nothing ran. Everything
    else that is neither success, skipped nor neutral did.
    """
    conclusion = str(getattr(job, "conclusion", "") or "").lower()
    if conclusion in OK_CONCLUSIONS:
        return False
    if conclusion == "cancelled" and is_deploy_job(getattr(job, "name", "")):
        return False
    return True


def _conclusion(job: Any) -> str:
    return str(getattr(job, "conclusion", "") or "").lower()


def release_only_failure(jobs: Iterable[Any]) -> bool:
    """Did only release-completion gates fail, with every `deploy-*` job a success?

    The 2026-09-23 shape: `release-complete` exits 3 on a deferred Dagster
    reload after `deploy-prod` succeeded. Narrow on purpose — a run with no
    successful deploy job at all (a PR run, where deploys are skipped or
    cancelled) never qualifies, nor does one where any `deploy-*` job failed or
    was cancelled, nor one with any other failure.
    """
    jobs = list(jobs)
    failed = [j for j in jobs if job_failed(j)]
    if not failed or not all(is_release_gate_job(getattr(j, "name", "")) for j in failed):
        return False
    deploys = [_conclusion(j) for j in jobs if _DEPLOY_ONLY_RE.match(str(getattr(j, "name", "") or "").strip())]
    # `skipped` is allowed for jobs like `deploy-failure-page`, which only run
    # when a deploy failed; `cancelled` is not — the release did not run.
    return "success" in deploys and all(c in ("success", "skipped") for c in deploys)


def run_state(jobs: Iterable[Any]) -> str:
    """`success | failure | pending | unknown` for one run, from its jobs.

    A run with no jobs at all is `unknown` — "the runner has not picked it up"
    is not "it passed", and the caller must not read it as one. A run whose
    only failure is a release gate after successful deploys is `success`
    (`release_only_failure`, 2026-09-23).
    """
    jobs = list(jobs)
    if not jobs:
        return "unknown"
    if any(str(getattr(j, "status", "") or "").lower() not in ("completed", "") for j in jobs):
        return "pending"
    return "failure" if failing_jobs(jobs) else "success"


def failing_jobs(jobs: Iterable[Any]) -> list[Any]:
    """The jobs that really failed, in the order the run reported them.

    Empty when only release gates failed after successful deploys
    (`release_only_failure`): the code is proven, only the release waits.
    """
    jobs = list(jobs)
    if release_only_failure(jobs):
        return []
    return [j for j in jobs if job_failed(j)]


def log_excerpt(lines: Sequence[str], limit: int = DEFAULT_EXCERPT_LINES, *, after: int = EXCERPT_AFTER) -> str:
    """The `limit` log lines around the last failing line, masked, oldest first.

    The *last* match, not the first: a job log routinely mentions "error" in a
    step name or a warning long before the thing that actually killed it, and
    what a human scrolls to is the end. With no match at all the tail is
    returned, which is worse but never empty.
    """
    cleaned = [clean_line(line) for line in lines]
    if limit <= 0 or not cleaned:
        return ""
    index = -1
    for i in range(len(cleaned) - 1, -1, -1):
        text = cleaned[i].strip()
        if not text or _GROUP_RE.match(text):
            continue
        if ERROR_RE.search(text):
            index = i
            break
    if index < 0:
        window = cleaned[-limit:]
    else:
        end = min(len(cleaned), index + after + 1)
        window = cleaned[max(0, end - limit) : end]
    return "\n".join(mask(line) for line in window).strip()


__all__ = [
    "DEFAULT_EXCERPT_LINES",
    "DEPLOY_JOB_RE",
    "DISPATCH_EVENT",
    "ERROR_RE",
    "PUSH_EVENT",
    "RELEASE_GATE_JOB_RE",
    "clean_line",
    "failing_jobs",
    "is_base_verdict_run",
    "is_deploy_job",
    "is_push_run",
    "is_release_gate_job",
    "job_failed",
    "log_excerpt",
    "mask",
    "release_only_failure",
    "run_state",
]
