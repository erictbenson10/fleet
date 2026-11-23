"""The reconcile loop (spec §9).

One tick is one pass over the world. Every step is idempotent, so a tick that
dies half way through changes nothing a later tick cannot re-derive — the
database is the truth and the in-process tasks are disposable.

The loop never holds state that matters. A harness runs as an asyncio task; if
the daemon is killed, the attempt stays `running` with a lease that stops being
renewed, and the next daemon's first tick re-queues it at the **same** `n`,
keeping its branch. That is the whole restart story, and it is why nothing here
counts an attempt for a failure that was ours.
"""

from __future__ import annotations

import asyncio
import contextlib
import difflib
import fnmatch
import hashlib
import json
import logging
import os
import re
import shutil
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar

from fleet import checklist as gates
from fleet.acceptance import PLAN_TOOL, render_plan
from fleet.actions import notify as _notify_actions  # noqa: F401  (registers `notify.recap`)
from fleet.actions import register as register_action
from fleet.actions import resolve_action
from fleet.actions.release import UNCONFIGURED
from fleet.admit import Lookups, admit, node_gate, probe_ok_cached
from fleet.advice import expire_advice, finish_advice
from fleet.ci import classify_ci
from fleet.ci_runs import failing_jobs, is_base_verdict_run, is_push_run, log_excerpt, run_state
from fleet.config import AutomationConfig, Config
from fleet.crew import accept_task, crew_blocker, queue_crew, reconcile_crews, task_workflow
from fleet.evidence import evidence_gaps
from fleet.fences import fence_hit
from fleet.findings import SOURCE_HUMAN, SOURCE_REVIEW, blocking, parse_findings, unaddressed
from fleet.gates import GateResult, run_gates
from fleet.gates import failures as gate_failures
from fleet.gitea import CIStatus, GiteaError, reduce_for_gating
from fleet.harness.base import Harness
from fleet.harness.claude_code import ClaudeCodeHarness
from fleet.harness.dsh import DshHarness
from fleet.harness.fake import FakeHarness
from fleet.harness.runner import EntryStage, RunnerHarness, artifacts_dir
from fleet.lease import Lease
from fleet.mcp_tools.coord_ops import globs_overlap
from fleet.model import (
    NON_CONSUMING_FAILURES,
    TERMINAL_STATES,
    Admission,
    Attempt,
    Event,
    EventKind,
    FailureClass,
    Outcome,
    Policy,
    Route,
    Run,
    State,
    Verdict,
    slugify,
)
from fleet.notify import Notifier
from fleet.originators import OriginateContext, Proposal, load_originator
from fleet.progress import ReconcileProgress
from fleet.queue import QueueError, queue_run, queue_subject_runs
from fleet.resolution import FLEET_PR_MARKER, FLEET_RUN_ID_RE
from fleet.schedule import automation_rows, due_now, next_poll_fire
from fleet.sentinel import (
    ALREADY_FIXED_REASON,
    ASKED_IN_PROSE_REASON,
    REPORT_DELIVERABLE,
    REPORT_EVIDENCE,
    SESSION_LOG_DIRNAME,
    TTL_ANSWER_BY,
    WIP_CARRIED_EVENT,
    WORKSPACE_MAX_AGE_S,
    LeaseLost,
    Sentinel,
    SentinelResult,
    branch_name,
    protected_workspaces,
    prune_session_logs,
    prune_workspaces,
    strip_closes,
    workdir_usage,
    workspace_owners,
)
from fleet.store import (
    ADMISSION_KEY,
    AUTOMATIONS_KEY,
    BASE_RED_PREFIX,
    BASE_WATCH_PREFIX,
    TICK_ERROR_KEY,
    TICK_KEY,
    TICK_REPORT_KEY,
    WORKDIR_USAGE_KEY,
    AlreadyAnswered,
    ConflictError,
    QuestionArchived,
    Store,
    base_red_key,
    base_watch_key,
)
from fleet.workflow import PodSpec, Stage, WorkflowSpec, load_workflows, prompt_version

log = logging.getLogger("fleet.reconcile")

#: One warning per process when no reviewer token is provisioned (#247).
_REVIEWER_TOKEN_WARNED = False

#: One warning per process when no merger token is provisioned (#247).
_MERGER_TOKEN_WARNED = False

#: Backoff before retrying the same `n` after an infra/harness failure.
#: The primary source is `cfg.retry_backoff_s`; the env var still overrides.
DEFAULT_RETRY_BACKOFF_S = 30
RETRY_BACKOFF_ENV = "FLEET_RETRY_BACKOFF_S"

#: How many times one attempt `n` may be re-admitted after a non-consuming
#: (infra/harness) failure before the run is parked instead.
#:
#: `infra` and `harness` deliberately never consume an attempt, which means a
#: *misclassification* is an unbounded loop: fleet-testbed#34 re-ran the same
#: finished attempt seven times because a completed dsh turn was read as a
#: crashed harness, and the fingerprint-twice guard could not fire because the
#: reason was the model's prose and differed every time. The retry rule is
#: right; it just needs a floor under it, so a bug in classification costs a
#: bounded number of pods and then asks for a human.
DEFAULT_MAX_SAME_N_RETRIES = 3
MAX_SAME_N_RETRIES_ENV = "FLEET_MAX_SAME_N_RETRIES"

#: Scripted steps for the fake harness when `harness.ic: fake` (tests, dev).
FAKE_SCRIPT_ENV = "FLEET_FAKE_SCRIPT"

#: Workflow a configured trigger label routes to when no workflow file claims
#: it — including a daemon with no `workflows/` directory at all.
DEFAULT_WORKFLOW = "bugfix"

#: The change class whose `evidence:` list names the files an extract run's
#: artifact must contain before `deliver` hands it over (#222).
EXTRACT_CHANGE_CLASS = "data-shaped"

#: Risk labels that make an issue human-owned no matter what else it carries.
HUMAN_ONLY_RISK = ("migration", "security", "money", "pii")

#: The stage id of the adversarial re-review (#199), and the `merge`
#: requirement it satisfies.
ADVERSARY_STAGE_ID = "adversarial-review"
ADVERSARY_REQUIREMENT = "adversary_approved"

#: Risk names that put a route through `adversarial-review` on their own,
#: whatever the diff touches. Matched the same tolerant way as the UI label, so
#: a repo that namespaces its taxonomy (`area:auth`) is still caught.
ADVERSARY_RISK = ("migration", "deploy", "auth", "money", "pii", "security")

#: The adversary's verdict is its own event kind. It must not land on
#: `EventKind.VERDICT`: `_require_approved` reads the newest verdict event and
#: would then be answering about the adversary's pass instead of the critic's,
#: which is how a second reviewer silently *replaces* the first one.
ADVERSARY_VERDICT_EVENT = "adversary_verdict"


def is_ui_label(label: str) -> bool:
    """Is this risk label the UI one, under whatever taxonomy the repo uses?

    Matching a bare `"ui"` was a silent no-op against every repo that
    namespaces its labels: corner's is `area:ui`, so the UI class never fired
    and every UI bug was routed `code-shaped` — fixed with no screenshot ever
    required, which is exactly the gap this predicate closes. Accept the bare
    name and any `<prefix>:ui` form so the rule survives a taxonomy rename.
    """
    return label == "ui" or label.rsplit(":", 1)[-1] == "ui"


def is_api_label(label: str) -> bool:
    """The API risk label, under whatever taxonomy the repo uses (#201).

    Same shape as `is_ui_label`, and for the same reason: `api` and `area:api`
    are the same class, and a UI or API change is where "the tests pass but
    nobody ever called it" hides — both classes require `real-run` evidence.
    """
    tail = label.rsplit(":", 1)[-1]
    return label in ("api", "external-api") or tail in ("api", "external-api")


def matches_risk(label: str, names: Sequence[str]) -> str | None:
    """The risk name `label` carries, or None — namespace-tolerant like `is_ui_label`.

    `migration`, `area:auth` and `risk:pii` all name the risk they end in. The
    same lesson as #97: a bare-name match against a namespaced taxonomy is a
    rule that never fires and never errors.
    """
    tail = str(label).rsplit(":", 1)[-1]
    for name in names:
        if label == name or tail == name:
            return name
    return None


#: The label the v1 review step leaves behind, and its comment marker prefix.
ADVISORY_LABEL = "review:advisory"
HELD_LABEL = "review:held"
#: How long an unchanged-head evidence replay that closed nothing is not
#: repeated (`Reconcile._replayed_recently`).
EVIDENCE_REPLAY_COOLDOWN_S = 900
#: Blocked runs whose issue/PR resolution `sweep_resolved_blocked` reads per
#: tick, and how long before it reads the same run again.
RESOLVED_SWEEP_PER_TICK = 20
RESOLVED_RECHECK_S = 3600
#: Unworked trigger-labelled issues `_settle_unworked` may act on per tick (a
#: close or a label retire each costs a few Gitea writes), and how long before
#: it looks at the same issue again.
UNWORKED_SETTLE_PER_TICK = 5
UNWORKED_RECHECK_S = 3600
#: The run event recorded when the fleet closes an issue because the run's own
#: PR landed. Its presence means "closed once already": an issue that is open
#: again after it is a human's reopen and is never re-closed from this run.
ISSUE_CLOSED_EVENT = "issue.closed"
#: The critic's structured line (prompts/critic.md): whether the change fixes
#: the *whole* issue. An outside merge closes the issue only on `yes`.
FIXES_ISSUE_RE = re.compile(r"Fixes the issue:\s*(yes|partial|no)\b", re.IGNORECASE)
#: What a retired declined issue carries instead of its trigger label, so a
#: human can still find everything the fleet declined in one filter.
DECLINED_LABEL = "fleet:declined"
#: A park nobody but a human can clear — a missing credential, an unreachable
#: relay. It is in `labels.skip` in the shipped config, so the issue also
#: stops being picked up until someone acts on it.
NEEDS_HUMAN_LABEL = "needs-human"

#: The operator skip label a merge-time rebase CONFLICT parks the issue with.
#: It is the established pause label (in `labels.skip` by default), so the
#: label scan stops creating runs against a branch no pod can move — only a
#: human rebase, and the relabel that follows it, re-opens the issue. The
#: daemon guarantees it exists at startup (`MANAGED_LABELS`), because a park
#: that cannot label is a park with no human signal.
NEEDS_HUMAN_LABEL = "needs-human"

#: The park-reason prefix that marks a rebase-conflict park. `_requeue_due`
#: reads it off the latest attempt to keep the scan from re-opening a run
#: whose only exit is a human rebase (cornerstone/fleet#265). It sits at the
#: *start* of the reason, so it survives the 500-char truncation that
#: `update_attempt_state` applies to reasons.
HUMAN_REBASE_MARKER = "rebase conflict (human rebase required)"


def _rebase_is_conflict(error: BaseException) -> bool:
    """Whether a failed `update_branch` rebase CONFLICTED, versus Gitea being unwell.

    Gitea's server-side rebase surfaces git's own output in the error when a
    hunk it cannot auto-resolve blocks it ("CONFLICT (content) ...",
    "could not apply ..."); a 5xx, timeout, or refused push carries no git
    rebase output at all. Misclassifying a blip as standing costs one human
    look; never signalling a standing conflict is the reported bug — the run
    parks, re-dispatches, parks again, and spends attempts on a wall no pod
    can cross.
    """
    text = str(error).lower()
    return "conflict" in text or "could not apply" in text


#: Labels fleet puts on issues itself. They are invisible to the label diff:
#: parking a run must not look like a human relabelling the issue, or the loop
#: would trigger itself forever.
FLEET_LABELS = frozenset({ADVISORY_LABEL, HELD_LABEL})
FLEET_LABEL_PREFIXES = ("fleet:", "review:")


#: Labels of the form `area:<name>` carry the merit ledger's area key (spec 13b).
AREA_LABEL_PREFIX = "area:"

#: `Store.add_event` takes `EventKind | str` and `events.kind` is a plain text
#: column, so a park gets its own durable kind without touching the frozen
#: WP1 enum. This is the one record of a park that does not depend on Gitea.
PARKED_EVENT = "parked"

#: One event per re-queue of a parked run by a human (#198). Its payload names
#: the comment (or label) that asked for it, which is what makes "exactly one
#: attempt per human comment" a property of the ledger rather than of a timer.
REQUEUE_EVENT = "requeue"

#: One event per park-churn verdict on a branch. Its payload carries the branch
#: and the trigger, which dedupes the sweep: it runs every tick and must park
#: each churning branch exactly once per attempt.
PARK_CHURN_EVENT = "park.churn"

#: The git authorship every attempt workspace stamps (`sentinel.provision`),
#: which is how the park-churn sweep attributes commits between two parks to
#: the agent rather than to master merges the branch absorbed.
GIT_AUTHOR_NAME = "fleet"
GIT_AUTHOR_EMAIL = "user@example.com"

#: Displacement reads at most this many content bytes per branch per tick; past
#: it the branch is skipped, not half-diffed. Blobs are the sweep's only
#: unbounded read, and a bulk touch must cost a skip, not a verdict.
MAX_DISPLACEMENT_BYTES = 4 * 1024 * 1024


def _diff_lines(before: bytes | None, after: bytes | None) -> int:
    """Added + deleted lines between two reads of one path (`None` = missing).

    A rename reads as a whole-file add — the old name is unknowable from the
    new one — which overcounts displacement and therefore biases away from a
    churn verdict. That is the safe direction: a lookup-shaped gap must never
    park live work.
    """
    matcher = difflib.SequenceMatcher(
        None, (before or b"").splitlines(), (after or b"").splitlines(), autojunk=False
    )
    lines = 0
    for tag, old_start, old_end, new_start, new_end in matcher.get_opcodes():
        if tag == "delete":
            lines += old_end - old_start
        elif tag == "insert":
            lines += new_end - new_start
        elif tag == "replace":
            lines += (old_end - old_start) + (new_end - new_start)
    return lines

#: The label a human applies to ask a parked run for one more fix attempt. It
#: is inside `FLEET_LABEL_PREFIXES`, so applying it never looks like a relabel
#: to the label diff — and it is removed as soon as it is acted on, which is
#: what makes re-applying it the way to ask a second time.
REQUEUE_LABEL = "fleet:fix"

#: A human hold comment starts like a review ("**Review**: …", "**Review:
#: held**") or carries the verdict line itself. Anything else on a parked
#: issue is conversation, not an instruction to spend a pod.
REQUEUE_FIRST_LINE_RE = re.compile(r"^\s*(?:>?\s*)?\*{0,2}review\b", re.IGNORECASE)
REQUEUE_VERDICT_RE = re.compile(r"\bVERDICT:\s*held\b", re.IGNORECASE)

#: Logins that are never a human asking for a re-run: fleet's own identity
#: (`cfg.gitea.bot_login`) is added to this at scan time.
BOT_LOGINS = frozenset({"fleet", "fleet-bot", "fleetd", "bug-fix-agent", "pr-review-prep-agent", "pr-merge-agent"})

#: The verify gate that holds a re-attempt to the findings it was given (#198).
#: It is a *check*, not a piece of evidence, so `verify_gates` runs it rather
#: than looking it up in the evidence the pod recorded.
FINDINGS_GATE = "findings-addressed"

#: Gate name -> the `Reconcile` method that checks it.
CHECK_GATES = {FINDINGS_GATE: "_gate_findings_addressed"}

#: One event per re-admission of the same attempt `n`; counting them is what
#: caps the retry loop. Its own kind for the same reason `parked` has one: the
#: WP1 `EventKind` enum is frozen and `events.kind` is plain text.
RETRY_EVENT = "retry"

#: `runs.overrides.by` on a run whose current attempt was created by the reject
#: escalation (docs/AUTOMATIONS.md §4). It is the ladder's only rung: an
#: escalated attempt that rejects again parks instead of escalating, because
#: the tier above it is a human.
ESCALATION_BY = "fleet:escalation"

#: Comment marker for the rejection notice, and the label a rejection that
#: cannot escalate parks under. `needs-human` rather than `review:held`: nothing
#: was reviewed, and the ask is for a person, not for an approval.
REJECT_MARKER = "fleet:reject"
NEEDS_HUMAN_LABEL = "needs-human"

#: kv key for the paid tier's daily escalation counter, keyed by the local date
#: in `cfg.timezone`. A counter and not a query over the ledger: the cap is a
#: spend control, and it has to hold even when an escalated attempt was deleted,
#: re-run, or moved between runs.
ESCALATION_COUNT_KEY = "escalation:rejected:{day}"

#: One event per attempt row that *raised* inside the tick (admission, CI scan,
#: stage handler) instead of following its normal ending (#109). Counting them
#: is what caps the error loop before the run parks; `failure_class` is always
#: `harness` — the code around the attempt blew up, not the attempt's work.
ATTEMPT_ERROR_EVENT = "attempt.error"

#: kv key carrying the credit mint rate per tier (spec 13b): the daily token
#: budgets become the credit mint rate per namespace, published once a tick so
#: the `fleet.credits` view reads the configured rate, not the fallback.
MINT_RATE_KEY = "credits_mint_rate"


def _refs_issue(body: str, issue: int) -> bool:
    """Whether a PR body references exactly `issue` (`refs #7` — not `#70`)."""
    return re.search(rf"refs\s*#{int(issue)}\b", body) is not None


def human_labels(labels: Sequence[str]) -> list[str]:
    """The label set as a *human* left it — fleet's own labels removed."""
    return sorted(str(x) for x in labels if str(x) not in FLEET_LABELS and not str(x).startswith(FLEET_LABEL_PREFIXES))


def area_label(labels: Sequence[str] | None) -> str | None:
    """The repo area from the first `area:*` label, without the prefix.

    The merit ledger's key is the area itself (`client`), not the label that
    carried it, because phase 2 also derives an area from the files touched.
    """
    for raw in labels or []:
        label = str(raw)
        if label.startswith(AREA_LABEL_PREFIX):
            area = label[len(AREA_LABEL_PREFIX) :].strip()
            if area:
                return area
    return None


def in_model_group(model: Any, group: str) -> bool:
    """Is this deployment row part of the logical model `group`?

    `group_name` is authoritative when a row declares one; rows that predate
    the column fall back to the naming convention (`<group>` itself, or
    `<group>@<deployment>`), so an un-backfilled `fleet.models` still spreads.
    """
    declared = getattr(model, "group_name", None)
    if declared:
        return str(declared) == group
    name = str(model.name)
    return name == group or name.startswith(f"{group}@")


#: The contract's verdict vocabulary (#197) mapped onto the ledger's three
#: verdicts. The corner sweep that found nine bad PRs in thirty-five used
#: `MERGE | MERGE-WITH-NITS | HOLD | CLOSE`, which is a reviewer's vocabulary
#: rather than a state machine's; the ledger keeps three states. `CLOSE` is a
#: hold that says the change should not be fixed at all — recorded as `held`
#: with the hint carried alongside, because closing a PR is a human's call.
VERDICT_WORDS: dict[str, str] = {
    "approved": "approved",
    "merge-with-nits": "approved",
    "merge": "approved",
    "held": "held",
    "hold": "held",
    "close": "held",
    "advisory": "advisory",
}

#: The word that means "do not fix this, drop it".
CLOSE_WORD = "close"

#: The critic's last line: `VERDICT: <word>` (spec §8b). Longest alternatives
#: first, so `merge-with-nits` is not read as `merge` with a trailing dash.
VERDICT_RE = re.compile(
    r"^\s*(?:\*\*)?VERDICT:?(?:\*\*)?:?\s*(?:\*\*)?(merge-with-nits|merge|approved|held|hold|advisory|close)\b",
    re.I | re.M,
)


#: A fenced code block. `prompts/critic.md` shows the report block inside one,
#: and that prompt is copied verbatim into the critic's CONTEXT.md — so a model
#: that quotes its own instructions back would otherwise be read as having
#: answered. (The prompt carries no specimen of the verdict line itself; this is
#: the belt to that brace, and a test asserts both.)
FENCE_RE = re.compile(r"```.*?(?:```|\Z)", re.S)


def _mask_fences(text: str) -> str:
    """Blank out fenced blocks, keeping every offset intact."""
    return FENCE_RE.sub(lambda m: " " * (m.end() - m.start()), text)


@dataclass(frozen=True)
class ReviewVerdict:
    """One parsed review: the ledger verdict, the prose, and the close hint."""

    verdict: Verdict | None
    reasons: str
    #: The word the critic actually wrote — `MERGE-WITH-NITS` and `approved`
    #: are the same ledger verdict, and the difference is worth keeping.
    word: str | None = None
    #: `CLOSE`: held, and the critic thinks the PR should be dropped, not fixed.
    close: bool = False


def parse_review(text: str) -> ReviewVerdict:
    """The critic's verdict and its reasons. `verdict is None` when it did not say.

    `None` is the safe answer and the caller treats it as advisory, which parks
    the run. So every ambiguity resolves to `None` rather than to a guess:

    * A verdict inside a fenced block is an **example**, not an answer — the
      critic prompt contains exactly such a block, and `approved` is the merge
      gate.
    * `VERDICT: approved|held|advisory` is the instruction's alternation echoed
      back, not a choice between them.
    * Two *different* verdicts mean the critic contradicted itself; a reviewer
      that said both has not reviewed. (Repeating one verdict is fine.)

    Difference is measured on the **ledger** verdict, not on the word: the
    contract asks for a `Verdict:` field in the report block *and* a trailing
    machine line, so `Verdict: MERGE` above `VERDICT: approved` is one answer
    said twice, not a contradiction.

    Otherwise the *last* verdict line wins, so a critic that restates the
    question before answering is read as having answered.
    """
    body = text or ""
    matches = [
        m
        for m in VERDICT_RE.finditer(_mask_fences(body))
        # `merge | hold | close` is the template's alternation, not a verdict.
        if not body[m.end() :].lstrip(" \t").startswith("|")
    ]
    if not matches:
        return ReviewVerdict(None, body.strip())
    words = [m.group(1).lower() for m in matches]
    distinct = {VERDICT_WORDS[w] for w in words}
    if len(distinct) > 1:
        return ReviewVerdict(
            None,
            (
                f"{body.strip()}\n\n_Recorded as advisory: the critic gave "
                f"{len(distinct)} different verdicts ({', '.join(sorted(distinct))})._"
            ).strip(),
        )
    last = matches[-1]
    reasons = ((body[: last.start()]) + body[last.end() :]).strip()
    close = CLOSE_WORD in words
    if close:
        reasons = (
            f"{reasons}\n\n_The critic asked for this change to be **closed**, not fixed: "
            "recorded as a hold, because closing a PR is a human's call._"
        ).strip()
    return ReviewVerdict(Verdict(VERDICT_WORDS[words[-1]]), reasons, word=words[-1], close=close)


def parse_verdict(text: str) -> tuple[Verdict | None, str]:
    """`(verdict, reasons)` — the two-value view of :func:`parse_review`."""
    review = parse_review(text)
    return review.verdict, review.reasons


#: The adversary's cohort-count line (#199.4):
#: `DATA: counted 412 of 11803 rows — …` / `DATA: unreachable — no prod access`.
DATA_RE = re.compile(r"^\s*(?:\*\*)?DATA:?(?:\*\*)?:?\s*(counted|unreachable)\b", re.I | re.M)


def parse_data_claim(text: str) -> str | None:
    """`"counted"`, `"unreachable"`, or `None` when the adversary did not say.

    Fenced blocks are masked for the same reason `parse_verdict` masks them:
    `prompts/adversary.md` is copied verbatim into the pod's CONTEXT.md, so an
    example of the line quoted back must not read as a claim that data was
    reached. Two different claims, or none at all, is `None` — and the caller
    treats `None` exactly like `unreachable`, because "did not say whether it
    counted" is not a count.
    """
    matches = DATA_RE.findall(_mask_fences(text or ""))
    if not matches:
        return None
    distinct = {m.lower() for m in matches}
    if len(distinct) > 1:
        return None
    return matches[-1].lower()


@dataclass(frozen=True)
class AdversaryTrigger:
    """Why this attempt has to go through `adversarial-review` (#199)."""

    #: `risk:migration` or `path:id-rewriting` — the rule that fired.
    kind: str
    #: The risk name or the path class name.
    name: str
    #: What matched: the risk labels, or the changed paths and their patterns.
    detail: str
    #: Whether the class demands a real-data cohort count before it may gate.
    requires_data: bool = False

    def describe(self) -> str:
        return f"{self.kind} {self.name} ({self.detail})"


#: How long one `smoke_cmd` may run before the stage kills it as a failure —
#: the same default wall clock `tests.run` / `build.run` use (mcp_tools.context).
SMOKE_CMD_TIMEOUT_S = 900


async def staging_smoke(
    reconcile: Reconcile,
    run: Run,
    attempt: Attempt,
    params: dict[str, Any] | None = None,
    *,
    timeout_s: float | None = None,
) -> tuple[bool, str]:
    """The `smoke` stage: the repo's configured `smoke_cmd`, if there is one (#15).

    A repo without a `smoke_cmd` keeps the v1 no-op — there is no staging tier
    for a repo fleet merges into, and a smoke that ran nothing must not read as
    a check. With one, the command runs in the attempt's workspace the same way
    `tests.run` runs its command: one shell, the workspace as the working
    directory, the exit code as the verdict. It runs on the node after the
    merge, because the pod that built the branch is already gone.
    """
    if timeout_s is None:
        timeout_s = float((params or {}).get("timeout_s") or SMOKE_CMD_TIMEOUT_S)
    cmd = (reconcile.cfg.smoke_cmd_for(run.repo) or "").strip()
    if not cmd:
        return True, "no smoke command configured for this repo in v1"
    workdir = Path(reconcile.cfg.node.workdir) / attempt.id
    scratch = None
    if not workdir.is_dir():
        # The author's tree is fair game for the sweep once the attempt is
        # held (cornerstone/fleet#419), so a smoke that outlives it reads the
        # branch back from the forge instead of failing a merged run.
        if not attempt.branch:
            return False, f"smoke_cmd {cmd!r} could not run: workspace {workdir} does not exist and no branch"
        try:
            scratch = await reconcile.sentinel_factory().provision(
                run, attempt, branch=attempt.branch, suffix=".smoke", update_base=False
            )
        except Exception as exc:  # noqa: BLE001 - an unprovisionable tree is a failed smoke, not a crash
            return False, f"smoke_cmd {cmd!r} could not run: workspace {workdir} is gone and {exc}"
        workdir = scratch.path
    try:
        code, output, timed_out = await _run_smoke_cmd(cmd, workdir, timeout_s)
    finally:
        if scratch is not None:
            await asyncio.to_thread(shutil.rmtree, scratch.path, ignore_errors=True)
            await asyncio.to_thread(shutil.rmtree, scratch.dsh_home, ignore_errors=True)
    if timed_out:
        return False, f"smoke_cmd {cmd!r} timed out after {timeout_s:g}s"
    if code == 0:
        return True, f"smoke_cmd {cmd!r} exited 0"
    return False, f"smoke_cmd {cmd!r} exited {code}: {output[-1000:]}"


async def _run_smoke_cmd(cmd: str, workdir: Path, timeout_s: float) -> tuple[int, str, bool]:
    """One shell run in `workdir` — the host path of `ToolContext.run_cmd`.

    Returns `(exit_code, combined_output, timed_out)`. A killed process still
    carries an exit code, so the timeout is a separate flag: the same shape as
    `CmdResult` in `mcp_tools.context`, which is the pattern `tests.run` uses.
    """
    proc = await asyncio.create_subprocess_shell(
        cmd, cwd=workdir, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        return 124, "", True
    text = (out.decode(errors="replace") + ("\n" + err.decode(errors="replace") if err else "")).strip()
    return (proc.returncode or 0), text, False


#: `run:` names in a workflow's smoke stage. Kept as its own name because it is
#: the pre-automations spelling and tests import it; every entry is registered
#: in `fleet.actions.ACTIONS` too, and `_stage_smoke` resolves through that.
SMOKE_RUNNERS: dict[str, Any] = {"staging_smoke": register_action("staging_smoke")(staging_smoke)}

#: kv key an operator's `fleet automations enable|disable` writes. It overrides
#: `automations[].enabled` and survives a restart, because the config file on
#: the CT is a change-controlled artifact and silencing a noisy automation at
#: 3am must not need one.
AUTOMATION_ENABLED_KEY = "automation:{name}:enabled"

#: Appended to every issue an originator files, so `fleet.origins` can be
#: rebuilt from Gitea and a human reading the issue sees where it came from.
ORIGIN_MARKER = "<!-- fleet:origin {originator} {key} -->"

#: Marker on the "seen again" comment `on_duplicate: comment` posts.
ORIGIN_AGAIN_MARKER = "fleet:origin-again"


def origin_marker(originator: str, key: str) -> str:
    """The HTML marker that identifies which originator filed an issue, and why."""
    return ORIGIN_MARKER.format(originator=originator, key=key)


#: What each verdict does when a workflow does not say (spec §8b).
DEFAULT_VERDICT_ACTIONS = {"approved": "merge", "held": "fix", "advisory": "park"}

#: What `merge` requires when a workflow does not say.
DEFAULT_MERGE_REQUIRES = (
    "approved",
    "ci_green",
    "up_to_date",
    "no_overlap",
    "evidence_complete",
    ADVERSARY_REQUIREMENT,
)

#: How long a merge's base push run may go unseen before the watch is dropped.
#: A run that never appears is a runner problem, not a red master: after this
#: the watch records `state=missing` and stops, rather than pinning the gate
#: open on a promise CI never kept.
BASE_RUN_TIMEOUT_S = 45 * 60

#: How long after a merge the base push run for it is expected to *start*. It
#: is only a log line; the timeout above is the one that ends the watch.
BASE_RUN_GRACE_S = 60

#: Priority label ranking for admission order. `priority:critical` first, which
#: is what a red-master fix carries (#200 §4): it is the only work whose landing
#: unblocks every other merge in that repo.
PRIORITY_ORDER = ("priority:critical", "priority:high", "priority:medium", "priority:low")

#: Runs pulled per base-branch check (one Gitea page), and log lines fetched
#: from a failing job before the excerpt is cut out of them.
BASE_RUN_LIMIT = 50
BASE_RUN_LOG_LINES = 200

#: The base a PR targets when nothing says otherwise.
DEFAULT_BASE_BRANCH = "master"

#: Label the ci-failure originator (#160/#167) puts on a filed CI failure. The
#: base-red gate escalates *that* issue to `priority:critical` when it is the
#: one describing the run that reddened the base.
CI_FAILURE_LABEL = "ci-failure"
CRITICAL_LABEL = "priority:critical"

#: Evidence names the loop *computes* rather than reads back out of an
#: `evidence` event. A pod records evidence by calling a tool that ran something
#: (`tests.run`, `build.run`, `browser.screenshot`); nothing a pod can call
#: could honestly record "and I did not edit a test", because the claim is about
#: what the pod did *not* do. So this one is derived here, from the ledger.
COMPUTED_GATES = ("tests-green-unmodified",)

#: A committed path matching any of these is a test. Directory segments first,
#: then filename globs — the same policy the detector excludes from scanning
#: (`fleet.originators.consolidate`), stated separately because this one is a
#: safety gate and must not silently follow a detector tweak.
TEST_DIR_SEGMENTS = ("tests", "__tests__")
TEST_FILE_GLOBS = ("*.test.*", "*.spec.*", "conftest.py")


def is_test_path(path: str) -> bool:
    """Is this repo-relative path a test the consolidation gate forbids touching?"""
    parts = str(path).replace("\\", "/").split("/")
    if any(part in TEST_DIR_SEGMENTS for part in parts[:-1]):
        return True
    name = parts[-1]
    return any(fnmatch.fnmatch(name, glob) for glob in TEST_FILE_GLOBS)


#: The W1 stage list, used when no workflow file is loaded.
DEFAULT_STAGE_IDS = (
    "triage",
    "fix",
    "verify",
    "push",
    "ci",
    "review",
    ADVERSARY_STAGE_ID,
    "merge",
    "smoke",
    "close",
)

#: The critic's read-only tool set when a workflow does not declare one.
CRITIC_TOOLS = (
    "git.diff",
    "git.status",
    "tests.run",
    "build.run",
    "gitea.search",
    "gitea.comment",
    "ci.status",
    "ci.logs",
    "announce",
    "inbox",
    "crew.send",
    "crew.broadcast",
    "crew.inbox",
    "crew.ack",
    "crew.respond",
    "crew.status",
    "review.verdict",
)

#: Both reviewers can verify builds in the read-only exec sandbox. The
#: adversary's independent prompt and risk selection define its separate pass.
ADVERSARY_TOOLS = CRITIC_TOOLS
REVIEW_TOOLS = frozenset((*CRITIC_TOOLS, *ADVERSARY_TOOLS))


def fallback_workflow(name: str = "bugfix") -> WorkflowSpec:
    """The built-in W1 shape, for a daemon with no `workflows/` directory."""
    stages = []
    for stage_id in DEFAULT_STAGE_IDS:
        if stage_id == "review":
            stages.append(
                Stage(
                    id=stage_id,
                    independent_of="fix",
                    max_holds=2,
                    verdicts=dict(DEFAULT_VERDICT_ACTIONS),
                    pod=PodSpec(read_only=True, tools=list(CRITIC_TOOLS), prompt="prompts/critic.md"),
                )
            )
        elif stage_id == ADVERSARY_STAGE_ID:
            stages.append(
                Stage(
                    id=stage_id,
                    independent_of="review",
                    max_holds=2,
                    verdicts=dict(DEFAULT_VERDICT_ACTIONS),
                    pod=PodSpec(read_only=True, tools=list(ADVERSARY_TOOLS), prompt="prompts/adversary.md"),
                )
            )
        elif stage_id == "merge":
            stages.append(Stage(id=stage_id, requires=list(DEFAULT_MERGE_REQUIRES)))
        elif stage_id == "smoke":
            stages.append(Stage(id=stage_id, run="staging_smoke"))
        else:
            stages.append(Stage(id=stage_id))
    return WorkflowSpec(name=name, stages=stages)


def _handler_suffix(stage_id: str) -> str:
    """The method name suffix a stage id maps to.

    Hyphens matter: `adversarial-review` is not a Python identifier, so without
    this the stage would look for `_stage_adversarial-review`, find nothing, and
    be logged as "no handler" and skipped — a merge gate that silently is not
    one, which is exactly the failure mode #199 exists to close.
    """
    return stage_id.replace(".", "_").replace("-", "_")


def retry_backoff_s(default: int = DEFAULT_RETRY_BACKOFF_S) -> int:
    raw = os.environ.get(RETRY_BACKOFF_ENV)
    if raw is None:
        return default
    try:
        return max(0, int(float(raw)))
    except ValueError:
        return default


def same_n_retry_cap(default: int = DEFAULT_MAX_SAME_N_RETRIES) -> int:
    """How many same-`n` retries one attempt gets before the run is parked."""
    raw = os.environ.get(MAX_SAME_N_RETRIES_ENV)
    if raw is None:
        return default
    try:
        return max(1, int(float(raw)))
    except ValueError:
        return default


def priority_rank(labels: Sequence[str] | None) -> int:
    """Ascending sort key using the shared label scale (unlabelled = medium)."""
    from fleet.scheduling import priority_label_rank

    return -priority_label_rank(labels)


def triage(
    cfg: Config,
    repo: str,
    issue_number: int,
    labels: Sequence[str],
    *,
    decided_by: str,
    workflow: str = "bugfix",
    change_class: str | None = None,
) -> Route:
    """Rule-based triage (v1): labels in, a route row out. No model call.

    The rule that matters is the *owner*: anything touching migrations,
    security, money or PII is a human's call, and no amount of model
    confidence changes that.

    UI used to be on that list. It is not any more: a UI bug the agent may not
    touch is a UI bug nobody fixes, and UI is where the backlog actually lives.
    What replaces the owner rule is evidence — the `ui` class requires a
    `screenshot`, and the critic holds a UI fix whose before/after does not
    show the reported defect and then its absence. The owner for `ui` now comes
    from config like every other class, so pinning it back to `human` is a
    one-word change if that judgement turns out wrong.
    """
    label_set = [str(x) for x in labels]
    risk = [x for x in label_set if x in set(cfg.labels.risk)]
    human_risk = [x for x in risk if x in HUMAN_ONLY_RISK]

    if change_class:
        # The workflow pinned it (§3). A report-shaped workflow writes no code,
        # so the class describing what *this run* will produce is a property of
        # the workflow, not of the labels on the issue it reads — and the labels
        # on an originator-filed issue describe its subject (`bug`, `area:ui`),
        # which would otherwise route a recap through the code-shaped gates.
        return Route(
            repo=repo,
            issue=issue_number,
            labels_seen=sorted(label_set),
            workflow=workflow,
            change_class=change_class,
            risk=sorted(risk),
            owner=cfg.owner_for(change_class),
            required_evidence=cfg.required_evidence(change_class),
            decided_by=decided_by,
        )

    if human_risk:
        change_class = "human-only"
    elif any(is_ui_label(x) for x in risk):
        change_class = "ui"
    elif any(is_api_label(x) for x in risk):
        change_class = "api"
    elif risk:
        change_class = "risky-diff"
    elif workflow == "feature":
        # A feature has no failing test to anchor on and nobody has clicked it
        # (#201): its class asks for `real-run` where `code-shaped` cannot.
        change_class = "feature"
    else:
        change_class = "code-shaped"
    if change_class in ("api", "feature") and not cfg.change_classes.get(change_class):
        # A config that has not declared the class yet must not silently lose
        # the evidence `code-shaped` would have required.
        change_class = "code-shaped"

    owner = cfg.owner_for(change_class)
    if change_class == "human-only":
        owner = "human"

    return Route(
        repo=repo,
        issue=issue_number,
        labels_seen=sorted(label_set),
        workflow=workflow,
        change_class=change_class,
        risk=sorted(risk),
        owner=owner,
        required_evidence=cfg.required_evidence(change_class),
        decided_by=decided_by,
    )


@dataclass
class TickReport:
    """What one tick did — the daemon logs this and tests assert on it."""

    routed: int = 0
    runs_created: int = 0
    #: Trigger-labelled open issues the agent owns, that are not paused, and
    #: have no open run — the visible form of the edge-triggered skip (#235).
    #: The tick line and `fleet status` (`last_tick`) both show it, so a
    #: stalled backlog stops being invisible.
    unworked: int = 0
    requeued: int = 0
    admitted: int = 0
    #: Queued attempts `admit` refused this tick (#176), and the reason the
    #: dominant one was refused. The count and the reason are node facts, so
    #: one field pair is the whole story of a "up · 0/min" fleet instead of N
    #: per-attempt debug lines; `admitted == 0 and withheld > 0` is the
    #: fully-withheld state the verdict, the event and the header chip key on.
    withheld: int = 0
    withheld_reason: str | None = None
    ci_polled: int = 0
    ci_scan_busy: bool = False
    reviewed: int = 0
    #: Parked runs a human asked to try once more (#198). Deliberately not
    #: `requeued`, which counts leases that expired: one is a person deciding,
    #: the other is the world failing.
    human_requeued: int = 0
    questions_expired: int = 0
    questions_archived: int = 0
    #: Stale-base sweep (#408): fleet PRs whose approved head the sweep merged
    #: up to date with its base this tick, waiting for CI on the new head.
    stale_prs_updated: int = 0
    #: Park-churn sweep: branches whose budget-park chain was judged stuck and
    #: parked under `needs-human` this tick.
    park_churn_parked: int = 0
    merged: int = 0
    #: Automations that fired this tick (not proposals, not issues).
    originated: int = 0
    #: Issues actually filed by those firings.
    filed: int = 0

    #: Base push runs (post-merge master watches) resolved this tick.
    base_runs: int = 0
    #: Blocked (parked/escalated) runs closed out this tick because their PR
    #: merged or their issue closed at the forge (`sweep_resolved_blocked`).
    resolved_blocked: int = 0
    #: Unworked trigger-labelled issues settled this tick: closed because the
    #: run's own PR had landed, or retired from the trigger backlog because the
    #: run was declined (`Reconcile._settle_unworked`).
    settled_unworked: int = 0

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


@dataclass
class CriticOutcome:
    """What one critic pod run produced, and whether it may be read as a verdict.

    `interrupted` means the critic never ran to completion — fleetd stopped
    it, it died of an infra/harness failure, or it never got to start (paused,
    paid review not ready). Its partial output is not a verdict on the change
    (#256): `run_critic` keeps the attempt in `review` for the next tick
    instead of parking the run on it. Only a critic that ran to completion may
    be read as a verdict — or as "no verdict line".
    """

    verdict: Verdict | None
    reasons: str
    interrupted: bool = False
    failure_class: FailureClass | None = None


@dataclass
class ParkChurnVerdict:
    """A stuck chain, judged by the park-churn sweep.

    `trigger` is the rule that fired (`empty-attempts`, `oscillation`,
    `repeat-blockers`, `repeat-ci`); `detail` is its one-line evidence for the
    comment and the ledger. The line counts are the displacement/path read the
    tree triggers judged, and `park_shas` the window's parks oldest first.
    """

    trigger: str
    detail: str
    efficiency: float
    path_lines: int
    displacement_lines: int
    park_shas: tuple[str, ...]


class RequeueError(RuntimeError):
    """`Reconcile.requeue_run` refused the request; `status` is the HTTP answer it becomes."""

    def __init__(self, message: str, *, status: int) -> None:
        super().__init__(message)
        self.status = status


class Reconcile:
    """The world-shaping loop. One instance per daemon."""

    def __init__(
        self,
        store: Store,
        cfg: Config,
        *,
        gitea: Any,
        lease: Lease | None = None,
        node: str | None = None,
        harness_factory: Callable[[Attempt], Harness] | None = None,
        critic_factory: Callable[[Attempt, PodSpec], Harness] | None = None,
        sentinel_factory: Callable[[], Sentinel] | None = None,
        workflows: dict[str, WorkflowSpec] | None = None,
        workflows_dir: str | None = None,
        origin_for: Callable[[str], str] | None = None,
        notifier: Notifier | None = None,
        retry_backoff: int | None = None,
        max_same_n_retries: int | None = None,
    ) -> None:
        self.store = store
        self.cfg = cfg
        self.gitea = gitea
        self.node = node or cfg.node.name
        self.lease = lease or Lease(store, node=self.node, ttl_s=cfg.lease.ttl_s)
        self.notifier = notifier or Notifier(cfg)
        self.origin_for = origin_for
        self.harness_factory = harness_factory or self._default_harness
        self.critic_factory = critic_factory or self._default_critic
        self.sentinel_factory = sentinel_factory or self._default_sentinel
        self.workflows = workflows if workflows is not None else load_workflows(workflows_dir, cfg)
        # Meetings retain their dedicated loop; pod and crew workflows share this controller.
        self.workflows = {
            name: spec
            for name, spec in self.workflows.items()
            if spec.executor in {"code", "crew", "extract", "actions", "design", "application"}
        }
        self.retry_backoff = retry_backoff if retry_backoff is not None else retry_backoff_s(cfg.retry_backoff_s)
        self.max_same_n_retries = max_same_n_retries if max_same_n_retries is not None else same_n_retry_cap()
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._ci_notification_task: asyncio.Task[None] | None = None
        self._application_admission_task: asyncio.Task[None] | None = None
        self._admission_pass_lock = asyncio.Lock()
        from fleet.application_worker import stream_completion

        self.application_stream = stream_completion
        self._ci_dirty = False
        self._sentinels: dict[str, Sentinel] = {}
        #: `(repo, number) -> issue`, cleared at the top of every tick. Gitea is
        #: asked about an issue at most once per tick (cornerstone/fleet#152).
        self._issue_cache: dict[tuple[str, int], Any] = {}
        self._backoff: dict[str, float] = {}
        #: Last failing `run:` stage detail per attempt, handed to a
        #: `when: previous_failed` recovery stage by `advance`.
        self._action_failures: dict[str, str] = {}
        self._ejecting: set[str] = set()
        #: Workflows already reported as un-triggerable, so the warning is a
        #: startup event and not a line every tick.
        self._warned_workflows: set[str] = set()
        #: run id -> monotonic time `sweep_resolved_blocked` last read it.
        self._resolved_checked: dict[str, float] = {}
        #: (repo, issue) -> monotonic time `_settle_unworked` last read it.
        self._settle_checked: dict[tuple[str, int], float] = {}
        self._settle_budget = 0
        #: `automation name -> enabled`, from the kv overrides. Refreshed at the
        #: top of every `originate()`; empty means "nothing overridden", so a
        #: `trigger_labels()` called before the first tick reads the config.
        self._automation_overrides: dict[str, bool] = {}
        self._merged = 0
        self._review_heads: dict[str, str] = {}
        #: Set by `fleetd` on SIGTERM (and by `kv.draining` from the CLI): stop
        #: admitting, let what is running finish.
        self.draining = False
        #: Set once this process has decided to go down. Distinct from
        #: `draining`, which the operator can also set through the API: this one
        #: means "the pods are about to be taken away", and every live sentinel
        #: is told so its attempt's ending is recorded as an interruption rather
        #: than as a verdict on the task.
        self._shutting_down = False
        #: Monotonic time of the last workspace sweep, 0.0 = "never" (so the
        #: startup sweep, which `daemon.run` triggers with `force=True`, is
        #: always free to run).
        self._last_workspace_sweep = 0.0
        self.progress = ReconcileProgress(store, self.node)
        # Surface an un-triggerable workflow now rather than on the first tick:
        # "the label I set does nothing" is a startup-time answer.
        self.trigger_labels()

    # ------------------------------------------------------------------- loop

    async def run_forever(self, stop: asyncio.Event) -> None:
        """Tick until `stop` is set. A failing tick is logged and recorded, never fatal."""
        while not stop.is_set():
            started = time.monotonic()
            try:
                report = await self.tick()
                log.info("tick %s", json.dumps(report.as_dict()))
                # A succeeding tick clears the last recorded error. The row is
                # never deleted — it is superseded, and readers judge by age,
                # so a crash between the tick and this write costs one stale
                # flag at most (#109).
                await self.store.kv_set(TICK_ERROR_KEY, None)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - a bad tick must not kill the daemon
                log.exception("tick failed: %s", exc)
                # Six hours of `tick failed: …` with `fleet status` saying ok is
                # how this incident was found: a raising tick left no trace any
                # reader could see. The ledger now remembers it until a tick
                # succeeds again (#109).
                await self.store.kv_set(
                    TICK_ERROR_KEY,
                    {"ts": datetime.now(UTC).isoformat(), "error": str(exc)[:500], "node": self.node},
                )
            delay = max(0.0, self.cfg.tick_s - (time.monotonic() - started))
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)

    async def sweep_workspaces(self, *, force: bool = False, reclaim: bool = False) -> list[Path]:
        """Drop orphan workspaces, protecting the live attempts' trees.

        `cleanup` only runs at the END of a finished attempt, so a daemon that
        dies mid-flight (an OOM-kill, a `SIGKILL`) leaves its trees behind, and
        a re-queued attempt takes a new id — the old ones are nobody's until
        this runs (cornerstone/fleet#177). The sweep is the only place those
        trees get reclaimed.

        `force` bypasses the `node.sweep_interval_s` throttle; the daemon calls
        it at startup (before the first tick) and keeps the retention count.
        `reclaim` additionally drops the retention policy: `admit_queued`
        passes it when a disk gate withholds admission, so a tick that is
        disk-bound can free its own space and then decide.

        Never prunes a tree that could still belong to a live pod: the
        workspaces of attempts a pod may still write to (`workspace_owners`:
        the owning states plus live leases) are passed in `protect`, and
        nothing younger than the per-run wall budget is eligible at all
        (`prune_workspaces`). A held attempt's tree is *not* protected — its
        branch is on the forge, and holding every `review`/`ci_wait` clone
        was what kept the disk over the gate with nothing running
        (cornerstone/fleet#419). The kept session logs are capped here too.
        """
        now = time.monotonic()
        interval = self.cfg.node.sweep_interval_s
        if not force and interval > 0 and (now - self._last_workspace_sweep) < interval:
            return []
        self._last_workspace_sweep = now

        root = Path(self.cfg.node.workdir)
        try:
            shelved = await self.shelve_queued_extractions()
            protect = protected_workspaces(root, await workspace_owners(self.store))
            if reclaim:
                # A disk gate that must free its own space cannot wait for
                # the retention policy: everything older than the per-run
                # wall budget and not protected by a live attempt goes.
                keep, max_age = 0, 0
            else:
                # Startup and the periodic tick MAINTAIN. `force` used to
                # imply reclaim, and `max_age_s=0` dooms every unit, so the
                # startup sweep deleted every finished attempt's tree older
                # than the wall budget on every fleetd restart — and a fleet
                # merge is a restart — leaving `keep_workspaces: 40` retaining
                # nothing across a deploy and the `.fleet-artifacts` a
                # submitter collects (#287) gone before it asked.
                keep, max_age = self.cfg.node.keep_workspaces, WORKSPACE_MAX_AGE_S
            removed = await asyncio.to_thread(
                prune_workspaces,
                root,
                keep=keep,
                max_age_s=max_age,
                min_age_s=self.cfg.budgets.per_run.wall_s,
                protect=protect,
                max_bytes=self.cfg.node.workdir_max_bytes,
            )
            if removed:
                log.info(
                    "workspace sweep removed %d orphan dir(s) under %s: %s",
                    len(removed),
                    root,
                    ", ".join(p.name for p in removed[:10]),
                )
            logs_removed = await asyncio.to_thread(
                prune_session_logs, root / SESSION_LOG_DIRNAME, max_bytes=self.cfg.node.session_logs_max_bytes
            )
            if logs_removed:
                log.info("session log store over %d bytes: dropped the oldest %d log(s)",
                         self.cfg.node.session_logs_max_bytes, len(logs_removed))
        except Exception as exc:  # noqa: BLE001 - a failed sweep must not kill the tick
            log.warning("workspace sweep failed: %s: %s", type(exc).__name__, exc)
            return []
        # Record the measurement for `fleet status`: the sweep is the only
        # thing that walks the trees, so it is the cheap place to do it.
        try:
            used, trees = await asyncio.to_thread(workdir_usage, root)
            await self.store.kv_set(
                WORKDIR_USAGE_KEY,
                {"ts": datetime.now(UTC).isoformat(), "used_bytes": used, "trees": trees},
            )
        except Exception as exc:  # noqa: BLE001 - the measurement is cosmetic
            log.warning("could not record workdir usage: %s: %s", type(exc).__name__, exc)
        return [*removed, *shelved]

    async def shelve_queued_extractions(self) -> list[Path]:
        """Queued document jobs retain inputs/results, not a private runtime (#425)."""
        from fleet.extract_storage import shelve
        from fleet.sentinel import provision_lock

        reclaimed = []
        for attempt in await self.store.list_attempts([State.QUEUED]):
            if attempt.harness != "runner" or attempt.id in self._tasks:
                continue
            run = await self.store.get_run(attempt.run_id)
            if run is None or self.workflow_for(run).executor != "extract":
                continue
            async with provision_lock(attempt.id):
                current = await self.store.get_attempt(attempt.id)
                leased = {a.id for a in await self.store.leased_attempts()}
                if current is None or current.state is not State.QUEUED or attempt.id in leased:
                    continue
                try:
                    if await shelve(Path(self.cfg.node.workdir) / attempt.id):
                        reclaimed.append(Path(self.cfg.node.workdir) / attempt.id)
                        log.info("shelved extraction runtime %s; retained inputs and artifacts", attempt.id)
                except Exception as exc:  # noqa: BLE001 - preserve an unverifiable workspace
                    log.warning("could not shelve extraction %s: %s", attempt.id, exc)
        return reclaimed

    async def tick(self) -> TickReport:
        """Run one pass, publishing progress without inventing completed ticks."""
        async with self.progress.track():
            return await self._tick()

    async def _tick(self) -> TickReport:
        """One pass over the world (spec §9). Every step is idempotent."""
        report = TickReport()
        await self.progress.advance("publish_mint_rate")
        await self._publish_mint_rate()
        await self.progress.advance("sweep_workspaces")
        await self.sweep_workspaces()
        self._issue_cache.clear()
        draining = await self.is_draining()
        if not draining:
            await self.progress.advance("originate")
            await self.originate(report)
            await self.progress.advance("label_diff")
            await self.label_diff(report)
        await self.progress.advance("expire_leases")
        await self.expire_leases(report)
        await self.progress.advance("expire_questions")
        await self.expire_questions(report)
        await self.progress.advance("poll_ci")
        await self.poll_ci(report)
        await self.progress.advance("crews")
        await reconcile_crews(self)
        await self.progress.advance("advice")
        await expire_advice(self)
        if not draining:
            await self.progress.advance("admit_queued")
            await self.admit_queued(report)

        await self.progress.advance("poll_base_runs")
        await self.poll_base_runs(report)
        await self.progress.advance("review")
        await self.review(report)
        await self.progress.advance("sweep_stale_prs")
        await self.sweep_stale_prs(report)
        await self.progress.advance("sweep_park_churn")
        await self.sweep_park_churn(report)
        if not draining:
            await self.progress.advance("requeue_parked")
            await self.requeue_parked(report)
            await self.progress.advance("sweep_resolved_blocked")
            await self.sweep_resolved_blocked(report)
            await self.progress.advance("check_budgets")
            await self.check_budgets()
        report.merged += self._merged
        self._merged = 0
        # The report before the heartbeat: a reader that sees a fresh `tick`
        # row is guaranteed to see the tick's report, not the previous one's.
        await self.store.kv_set(TICK_REPORT_KEY, report.as_dict())
        await self.store.kv_set(TICK_KEY, {"ts": datetime.now(UTC).isoformat(), "node": self.node})
        return report

    @property
    def in_flight(self) -> int:
        """How many attempts this process is currently running."""
        return len(self._tasks)

    async def wait_idle(self) -> None:
        """Wait for the attempts this process started. Used by tests and by `--once`."""
        while self._tasks or self._ci_notification_task:
            tasks = list(self._tasks.values())
            if self._ci_notification_task:
                tasks.append(self._ci_notification_task)
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    def begin_drain(self) -> None:
        """Stop admission synchronously; existing authors and critics may finish."""
        self.draining = True

    def begin_shutdown(self) -> None:
        """Mark interruptions only when we are actually about to stop pods."""
        self.begin_drain()
        self._shutting_down = True
        for sentinel in self._sentinels.values():
            sentinel.shutting_down = True

    async def shutdown(self) -> None:
        """Cancel in-flight attempts. They stay `running`; their leases expire and re-queue them."""
        self.begin_shutdown()
        tasks = list(self._tasks.values())
        if self._ci_notification_task:
            tasks.append(self._ci_notification_task)
        if self._application_admission_task:
            tasks.append(self._application_admission_task)
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        self._tasks.clear()
        self._ci_notification_task = None
        self._application_admission_task = None

    # ------------------------------------------------------- 0. originate (§2.5)

    def automation_enabled(self, automation: AutomationConfig) -> bool:
        """Whether this automation may fire: the kv override, else config."""
        override = self._automation_overrides.get(automation.name)
        return automation.enabled if override is None else bool(override)

    def enabled_automations(self) -> list[AutomationConfig]:
        return [a for a in self.cfg.automations if self.automation_enabled(a)]

    async def refresh_automation_overrides(self) -> dict[str, bool]:
        """Re-read `automation:<name>:enabled` for every configured automation.

        One kv read per automation per tick is cheap and keeps the override
        authoritative without a second notification path: `fleet automations
        disable` writes the row, and the next tick honours it.
        """
        overrides: dict[str, bool] = {}
        for automation in self.cfg.automations:
            value = await self.store.kv_get(AUTOMATION_ENABLED_KEY.format(name=automation.name))
            if value is not None:
                overrides[automation.name] = bool(value)
        self._automation_overrides = overrides
        return overrides

    async def originate(self, report: TickReport | None = None) -> int:
        """Fire every automation that is due; file what it proposes (§2.5).

        One automation raising must not stop the others or the tick — the same
        rule as one unreachable repo in `label_diff`. A firing that raises is
        recorded on its own `fleet.schedules` row as `error`, and the clock
        still moves, so a broken originator retries on its normal schedule
        instead of blocking every other one behind it.
        """
        report = report or TickReport()
        if not self.cfg.automations:
            return 0
        await self.refresh_automation_overrides()
        await self._publish_automations_panel()
        tz = self.cfg.tzinfo
        now = datetime.now(tz)
        fired = 0
        for automation in self.cfg.automations:
            await self.progress.advance("originate", automation.name)
            if not self.automation_enabled(automation):
                continue
            try:
                schedule = await self.store.get_schedule(automation.name)
                is_due, upcoming = due_now(
                    now=now,
                    cron=automation.cron,
                    poll_s=automation.poll_s,
                    last_fired_at=schedule.last_fired_at if schedule else None,
                    next_fire_at=schedule.next_fire_at if schedule else None,
                    tz=tz,
                    fire_on_start=automation.fire_on_start,
                )
            except Exception as exc:  # noqa: BLE001 - a bad crontab is one automation's problem
                log.warning("automation %s: could not compute its schedule: %s", automation.name, exc)
                continue
            if not is_due:
                if schedule is None or schedule.next_fire_at != upcoming:
                    with contextlib.suppress(Exception):
                        await self.store.set_next_fire(automation.name, upcoming)
                continue
            await self.fire_automation(automation, now=now, next_fire_at=upcoming, report=report, by="clock")
            fired += 1
        report.originated += fired
        return fired

    async def _publish_automations_panel(self) -> None:
        """Refresh the kv snapshot `fleet watch` draws its automations strip from.

        The panel process talks to the ledger, not to `config.yaml`, and
        `automations:` lives in the file — so the daemon, which has both,
        publishes the join once a tick. Best effort: a strip that is one tick
        stale is not worth failing a tick over.
        """
        with contextlib.suppress(Exception):
            schedules = {row.name: row for row in await self.store.list_schedules()}
            rows = automation_rows(self.cfg, schedules, self._automation_overrides)
            await self.store.kv_set(AUTOMATIONS_KEY, rows)

    async def fire_automation(
        self,
        automation: AutomationConfig | str,
        *,
        now: datetime | None = None,
        next_fire_at: datetime | None = None,
        report: TickReport | None = None,
        by: str = "clock",
    ) -> dict[str, Any]:
        """Run one originator and file what it proposes. Never raises.

        Also the `fleet automations run <name>` path, which is why `by` is
        recorded on the event: a human firing a nightly recap at noon is a
        different fact from the clock firing it at seven, and both are in the
        ledger.
        """
        report = report or TickReport()
        if isinstance(automation, str):
            found = self.cfg.automation(automation)
            if found is None:
                return {"ok": False, "automation": automation, "error": f"no automation named {automation!r}"}
            automation = found
        tz = self.cfg.tzinfo
        now = now or datetime.now(tz)
        if next_fire_at is None:
            # A manual firing must not skip the clock's next occurrence: it
            # re-derives the same one the scheduler would have used.
            schedule = None
            with contextlib.suppress(Exception):
                schedule = await self.store.get_schedule(automation.name)
            next_fire_at = schedule.next_fire_at if schedule else None
            if automation.poll_s:
                next_fire_at = next_poll_fire(automation.poll_s, now)

        outcome: dict[str, Any] = {
            "ok": True,
            "automation": automation.name,
            "originator": automation.originator,
            "by": by,
            "proposed": 0,
            "filed": 0,
            "deduped": 0,
            "errors": [],
        }
        status = "ok"
        detail = ""
        try:
            originator = load_originator(automation.originator)
            previous = await self.store.get_schedule(automation.name)
            ctx = OriginateContext(
                automation=automation,
                cfg=self.cfg,
                store=self.store,
                gitea=self.gitea,
                now=now,
                since=previous.last_fired_at if previous else None,
                log=log.getChild(automation.name),
            )
            proposals = list(await originator.produce(ctx) or [])
            outcome["proposed"] = len(proposals)
            cap = max(0, int(self.cfg.originate.max_proposals))
            if len(proposals) > cap:
                # An originator that wants to file 200 issues is a bug, and the
                # excess is logged rather than filed (§2.5).
                log.warning(
                    "automation %s proposed %d issues; filing the first %d (originate.max_proposals)",
                    automation.name,
                    len(proposals),
                    cap,
                )
                outcome["errors"].append(f"capped at {cap} of {len(proposals)} proposals")
                proposals = proposals[:cap]
            counts = await self._file_proposals(automation, proposals)
            capped = list(outcome["errors"])
            outcome.update(counts)
            # The cap notice was recorded before the proposals were filed; it is
            # part of this firing's account and must not be dropped by the merge.
            outcome["errors"] = capped + list(counts["errors"])
            if outcome["errors"]:
                status = "error"
            detail = f"proposed {outcome['proposed']}, filed {outcome['filed']}, deduped {outcome['deduped']}" + (
                f"; {outcome['errors'][0]}" if outcome["errors"] else ""
            )
        except Exception as exc:  # noqa: BLE001 - one automation must not stop the tick
            log.exception("automation %s failed", automation.name)
            status = "error"
            detail = f"{type(exc).__name__}: {exc}"
            outcome["ok"] = False
            outcome["errors"] = [detail]

        with contextlib.suppress(Exception):
            await self.store.record_firing(
                automation.name, fired_at=now, next_fire_at=next_fire_at, status=status, detail=detail
            )
        with contextlib.suppress(Exception):
            await self.store.add_event(None, EventKind.SCHEDULE, {**outcome, "status": status, "detail": detail})
            await self.store.add_event(None, EventKind.ORIGINATE, dict(outcome))
        report.filed += int(outcome["filed"])
        outcome["status"] = status
        outcome["detail"] = detail
        outcome["next_fire_at"] = next_fire_at.isoformat() if next_fire_at else None
        return outcome

    async def _file_proposals(self, automation: AutomationConfig, proposals: Sequence[Proposal]) -> dict[str, Any]:
        """File / dedup one firing's proposals. Per-proposal failures are collected."""
        originator = automation.originator
        filed = 0
        deduped = 0
        errors: list[str] = []
        issues: list[dict[str, Any]] = []
        for proposal in proposals:
            try:
                result = await self._file_one(automation, originator, proposal)
            except Exception as exc:  # noqa: BLE001 - one bad proposal is not the firing
                log.warning("automation %s could not file %r: %s", automation.name, proposal.title, exc)
                errors.append(f"{proposal.key or proposal.title}: {type(exc).__name__}: {exc}"[:200])
                continue
            if result is None:
                deduped += 1
                continue
            filed += 1
            issues.append(result)
        return {"filed": filed, "deduped": deduped, "errors": errors, "issues": issues}

    async def _file_one(self, automation, originator, proposal):
        key = proposal.key or f"title:{slugify(proposal.title, 80)}"
        async with self.store.session_lock(f"origin:{originator}:{key}"):
            return await self._file_one_locked(automation, originator, proposal)

    async def _file_one_locked(
        self, automation: AutomationConfig, originator: str, proposal: Proposal
    ) -> dict[str, Any] | None:
        """One proposal: dedup, then create. `None` means it was a duplicate.

        The dedup ledger is consulted **before** Gitea, so the two-minute
        `ci-failure` poll costs one indexed row read per known failure rather
        than an issue list, and so a key whose issue a human already closed is
        still not re-filed (the count keeps rising instead — that is the signal
        the fix did not hold).
        """
        key = proposal.key or f"title:{slugify(proposal.title, 80)}"
        repo = proposal.repo or (automation.repo_names[0] if automation.repo_names else "")
        if not repo:
            raise ValueError("proposal has no repo and its automation names none")

        known = await self.store.get_origin(originator, key)
        if known is not None:
            if proposal.on_duplicate == "ignore":
                return None
            await self.store.bump_origin(originator, key)
            if proposal.on_duplicate == "comment" and proposal.comment:
                with contextlib.suppress(Exception):
                    await self.gitea.comment(known.repo, known.issue, proposal.comment, marker=ORIGIN_AGAIN_MARKER)
            return None

        pending_key = f"origin.pending:{originator}:{key}"
        if await self.store.kv_get(pending_key):
            marker = origin_marker(originator, key)
            matches = [i for i in await self.gitea.list_issues(repo, state="all") if marker in (i.body or "")]
            if len(matches) != 1:
                raise ValueError(
                    "prior issue creation has an uncertain outcome; reconcile its origin marker before retry"
                )
            await self.store.record_origin(originator, key, repo, matches[0].number)
            await self.store.kv_delete(pending_key)
            return None

        trigger = [automation.trigger_label] if automation.trigger_label else []
        labels = list(dict.fromkeys([*proposal.labels, *trigger]))
        body = f"{proposal.body.rstrip()}\n\n{origin_marker(originator, key)}\n"
        # Labels a repo does not define 404 the create against the real client,
        # so they are created first. Best effort: a token without label-write
        # access on that repo must not stop the issue being filed.
        if labels:
            with contextlib.suppress(Exception):
                await self.gitea.ensure_labels(repo, labels)
        await self.store.kv_set(
            pending_key, {"repo": repo, "title": proposal.title, "marker": origin_marker(originator, key)}
        )
        try:
            issue = await self.gitea.create_issue(repo, title=proposal.title[:200], body=body, labels=labels)
        except Exception as exc:  # noqa: BLE001 - only a definite label rejection can be retried
            if not labels or not isinstance(exc, GiteaError) or exc.status not in {404, 422}:
                raise
            log.warning(
                "automation %s: filing %r with labels %s failed (%s); filing it unlabelled — "
                "it will not trigger a workflow until a human labels it",
                automation.name,
                proposal.title,
                ",".join(labels),
                exc,
            )
            issue = await self.gitea.create_issue(repo, title=proposal.title[:200], body=body, labels=[])
        number = int(getattr(issue, "number", 0) or 0)
        await self.store.record_origin(originator, key, repo, number)
        await self.store.kv_delete(pending_key)
        log.info("automation %s filed %s#%s (%s)", automation.name, repo, number, key)
        return {"repo": repo, "issue": number, "key": key, "labels": list(getattr(issue, "labels", labels) or [])}

    # ------------------------------------------------------------- 1. label diff

    def trigger_labels(self) -> dict[str, str]:
        """`label -> workflow name`. **`config.labels.trigger` decides what runs.**

        These two lists do different jobs and used to be unioned, which quietly
        disarmed the only safety switch the operator has: a node deliberately
        shadowed onto `labels.trigger: [fleet]` still picked up every `bug`
        issue, because `workflows/bugfix.yaml` declares `trigger.labels: [bug]`
        and the union put `bug` back. On a repo agent-dispatch owns that is two
        agents on one issue.

        So: config is the authority on *whether* an issue may start a run, and a
        workflow's own `trigger.labels` only says *which* workflow an
        already-triggered label routes to. A workflow claiming a label config
        does not list is not silently promoted — it is skipped, with a warning,
        because a workflow that can never fire is a configuration mistake worth
        seeing. Config labels no workflow claims fall back to `DEFAULT_WORKFLOW`,
        which is what keeps a daemon with no `workflows/` directory working.
        """
        allowed = [str(x) for x in (self.cfg.labels.trigger or [])]
        mapping: dict[str, str] = {label: DEFAULT_WORKFLOW for label in allowed}
        # An `automations[]` entry is operator config, so it is the authority
        # for its own label exactly as `labels.trigger` is for `bug`
        # (docs/AUTOMATIONS.md §2.1). Added *before* the workflow scan, so a
        # `recap.yaml` declaring `trigger.labels: [fleet:recap]` is claimed
        # rather than warned about. Originators that file ordinary work still
        # set ordinary labels, and those still have to be in `labels.trigger`.
        for automation in self.enabled_automations():
            label = automation.trigger_label
            if label and automation.workflow:
                mapping[label] = automation.workflow
        for name, wf in sorted(self.workflows.items()):
            claimed = [str(x) for x in wf.trigger.labels]
            if wf.submit_only:
                # `trigger.submit` means a client opens these runs; no label
                # ever does. Skipped silently when it claims nothing (the normal
                # case) and loudly when it claims labels as well, because a
                # workflow with both triggers is one whose author expects a door
                # that is not there.
                if claimed:
                    log.warning(
                        "workflow %s declares trigger.submit AND trigger.labels %s; "
                        "the labels are ignored, runs come from POST /api/runs only",
                        name,
                        ",".join(claimed),
                    )
                continue
            unlisted = [label for label in claimed if label not in mapping]
            if unlisted:
                self._warn_unlisted_trigger(name, unlisted, allowed)
                continue
            for label in claimed:
                mapping[label] = name
        return mapping

    def _warn_unlisted_trigger(self, workflow: str, unlisted: Sequence[str], allowed: Sequence[str]) -> None:
        """Say once, loudly, that a workflow can never fire under this config."""
        key = f"{workflow}:{','.join(unlisted)}"
        if key in self._warned_workflows:
            return
        self._warned_workflows.add(key)
        log.warning(
            "workflow %s is skipped: its trigger labels %s are not in labels.trigger %s, "
            "and config decides what may start a run",
            workflow,
            ",".join(unlisted),
            ",".join(allowed) or "(empty)",
        )

    async def label_diff(self, report: TickReport | None = None) -> list[Run]:
        """Turn label changes into routes, and agent-owned routes into runs.

        An unchanged route is not automatically done (#235). The scan is
        edge-triggered, so once the route is written a parked or declined run
        leaves the issue with no open run and no label change, and nothing
        ever looks at it again — on CT 100, 55 open `bug` issues idled for
        a night while every tick logged `routed: 0, runs_created: 0`. The
        skip now stands only while `_requeue_due` says the issue is being
        worked or is cooling down, and whatever is left unworked is counted
        so the tick line and `fleet status` say the backlog is not being
        worked instead of staying silent about it.
        """
        report = report or TickReport()
        created: list[Run] = []
        triggers = self.trigger_labels()
        self._settle_budget = UNWORKED_SETTLE_PER_TICK
        for repo in self.cfg.repo_names:
            await self.progress.advance("label_diff", repo)
            issues = await self._trigger_issues(repo, triggers)
            for issue, workflow_name in issues:
                await self.progress.advance("label_diff", f"{repo}#{issue.number}")
                labels_now = human_labels(issue.labels)
                route = await self.store.get_route(repo, issue.number)
                seen = sorted(route.labels_seen) if route and isinstance(route.labels_seen, list) else None
                if route is not None and seen == labels_now:
                    run = None
                    if await self._requeue_due(repo, issue.number, route):
                        run = await self._maybe_create_run(repo, issue, route)
                    if run is None:
                        # Trigger-labelled, open, and no run working it. A skip
                        # label is an operator pause, not a stall, and a human
                        # route never had an agent run to lose.
                        if (
                            route.owner == "agent"
                            and not (set(issue.labels) & set(self.cfg.labels.skip))
                            and await self.store.get_open_run(repo, issue.number) is None
                        ):
                            if await self._settle_unworked(repo, issue, route):
                                report.settled_unworked += 1
                            else:
                                report.unworked += 1
                        continue
                    created.append(run)
                    report.runs_created += 1
                    continue
                decided_by = "triage:rules" if route is None else "human:relabel"
                route = await self.store.upsert_route(
                    triage(
                        self.cfg,
                        repo,
                        issue.number,
                        labels_now,
                        decided_by=decided_by,
                        workflow=workflow_name,
                        change_class=self.pinned_change_class(workflow_name),
                    )
                )
                report.routed += 1
                run = await self._maybe_create_run(repo, issue, route)
                if run is not None:
                    created.append(run)
                    report.runs_created += 1
        return created

    @staticmethod
    def triggered_by(labels: Sequence[str] | None, triggers: dict[str, str]) -> str | None:
        """The workflow an issue's *own* labels trigger, or None if none do.

        Derived from the issue's full label set in one place, in a fixed order,
        so it does not depend on which server query happened to answer.
        """
        carried = {str(x) for x in labels or []}
        for label, workflow_name in triggers.items():
            if label in carried:
                return workflow_name
        return None

    async def _trigger_issues(self, repo: str, triggers: dict[str, str]) -> list[tuple[Any, str]]:
        """Open issues that *carry* a trigger label, with the workflow it triggers.

        The `labels=` query is a server-side hint and nothing more. Gitea drops
        an unknown label from the filter rather than matching nothing, so a
        repo whose `fleet` label has not been created yet answers the query
        with **every** open issue — which is how a live node opened 16 runs on
        issues no human had ever labelled. So every issue the server returns is
        re-checked here against its own parsed labels, and an issue that does
        not carry a configured trigger label never reaches routing or run
        creation, whatever the query returned.
        """
        found: dict[int, Any] = {}
        for label in triggers:
            try:
                for issue in await self.gitea.list_issues(repo, labels=[label]):
                    found.setdefault(issue.number, issue)
                    self._cache_issue(repo, issue)
            except Exception as exc:  # noqa: BLE001 - one unreachable repo must not stop the others
                log.warning("listing %s issues labelled %s failed: %s", repo, label, exc)
        out: list[tuple[Any, str]] = []
        for number in sorted(found):
            issue = found[number]
            if issue.state != "open":
                continue
            workflow_name = self.triggered_by(getattr(issue, "labels", None), triggers)
            if workflow_name is None:
                log.debug(
                    "%s#%s carries no trigger label (has %s); ignoring",
                    repo,
                    number,
                    ",".join(str(x) for x in getattr(issue, "labels", None) or []) or "none",
                )
                continue
            out.append((issue, workflow_name))
        return out

    async def _requeue_due(self, repo: str, issue: int, route: Route) -> bool:
        """Whether an *unchanged* route's run should be re-opened (#235).

        The unchanged-route skip is an optimisation, not a verdict: the
        `get_open_run` check in `_maybe_create_run` still guards every run
        creation, so this only decides when to spend the re-open. The answer
        is no while anything is working the issue, while the last run is still
        cooling down (`cfg.requeue_after_s` after it finished), and when its
        ending is a verdict on the issue rather than the run.
        """
        if self.cfg.requeue_after_s <= 0:
            return False  # the operator switched the re-open off
        if route.owner != "agent":
            return False  # a human route never had an agent run to lose
        if await self.store.get_open_run(repo, issue) is not None:
            return False  # work already exists; the skip stands
        latest = await self.store.latest_run(repo, issue)
        if latest is None:
            return True  # the route exists but a run never opened: open one
        if latest.state is State.DONE and await self.store.list_run_events(
            latest.id, kind="issue.resolved", limit=1
        ):
            return True  # the forge issue is open again: an explicit reopen after verified closure
        if latest.closed_at is None:
            return False  # an open run the query above somehow did not name
        if (datetime.now(UTC) - latest.closed_at).total_seconds() <= self.cfg.requeue_after_s:
            return False  # still cooling down
        if latest.state is not State.PARKED:
            return False  # intentional declines/completion require a human requeue or relabel
        if latest.state is State.PARKED:
            attempt = await self.store.latest_attempt(latest.id)
            if attempt is not None and attempt.reason and HUMAN_REBASE_MARKER in str(attempt.reason):
                # The park is a rebase conflict against master's own commits:
                # no pod can move the branch, so re-dispatching spends an
                # attempt on the same wall every cooldown. Only the human's
                # rebase + relabel re-opens the issue (#265).
                return False
        return True

    async def _get_issue(self, repo: str, number: int) -> Any:
        """The issue — from this tick's cache when something already fetched it.

        Admission asks for an issue's labels, review asks for its title, and the
        label scan has just listed the thing; on a node with a dozen queued
        attempts on one issue that was a dozen identical GETs per tick against
        Gitea. The cache is cleared at the top of every tick, so a human's
        relabel is still seen within `tick_s`.
        """
        key = (repo, int(number))
        cached = self._issue_cache.get(key)
        if cached is not None:
            return cached
        issue = await self.gitea.get_issue(repo, number)
        self._issue_cache[key] = issue
        return issue

    def _cache_issue(self, repo: str, issue: Any) -> None:
        """Record an issue the label scan already paid for."""
        number = getattr(issue, "number", None)
        if number is not None:
            self._issue_cache[(repo, int(number))] = issue

    async def _maybe_create_run(self, repo: str, issue: Any, route: Route) -> Run | None:
        """Open a run for an agent-owned, non-skipped, *triggered* issue that has none.

        The trigger check is repeated here on purpose: creating a run is the
        irreversible step (it clones, it branches, it spends tokens), so it
        asserts the invariant against the issue's own labels rather than
        trusting that its caller already filtered.
        """
        if route.owner != "agent" or issue.state != "open":
            return None
        if self.triggered_by(getattr(issue, "labels", None), self.trigger_labels()) is None:
            log.warning("%s#%s has no trigger label; refusing to create a run", repo, issue.number)
            return None
        skipped = set(issue.labels) & set(self.cfg.labels.skip)
        if skipped:
            log.info("%s#%s skipped by label %s", repo, issue.number, ",".join(sorted(skipped)))
            return None
        if await self.store.get_open_run(repo, issue.number) is not None:
            return None
        spec = self.workflows.get(route.workflow)
        if spec is not None and spec.executor == "crew":
            result = await queue_crew(
                self.store,
                repo=repo,
                issue=issue.number,
                spec=spec,
                workflows=self.workflows,
                title=issue.title,
                by="fleet:label",
            )
            return await self.store.get_run(result["run"])

        # The guard above only sees runs that are still open — and parking
        # closes a run (#134). The issue keeps its trigger label, the PR the
        # parked attempt pushed stays open, and from the label scan's point of
        # view the issue has no run at all: the next tick opens a second run,
        # and when the branch slug differs from the first run's it opens a
        # second PR on the same issue too. The question that matters is whether
        # the issue already has an open fleet PR.
        open_prs = await self._open_fleet_prs_for_issue(repo, issue.number)
        if open_prs and await self._continue_parked_run(repo, issue.number, open_prs):
            return None
        if open_prs:
            # Nothing to continue (the PR's run is gone, declined or done):
            # fall through and let the new run take over. Its push retires the
            # superseded PRs so the issue still ends with one open fleet PR.
            log.info(
                "%s#%s has %d open fleet PR(s) with no run to continue; the new run supersedes them",
                repo,
                issue.number,
                len(open_prs),
            )
        try:
            run = await self.store.create_run(repo, issue.number, route.workflow, title=issue.title, route_id=route.id)
        except ConflictError:
            return None
        await self.store.create_attempt(
            run.id,
            1,
            branch=branch_name(run),
            harness=self._fix_harness_name(route.workflow),
            node=self.node,
            policy=Policy(tools=self._fix_tools(route.workflow)),
            **self._ledger_keys(route.workflow, issue.labels),
        )
        log.info("run %s created for %s#%s (%s)", run.id, repo, issue.number, route.change_class)
        return run

    async def _open_fleet_prs_for_issue(self, repo: str, issue: int) -> list[Any]:
        """The open PRs *the fleet* has on this issue: its stamp, its `refs #N`.

        The one question `get_open_run` cannot answer — "does this issue already
        have an open fleet PR?" — because a parked run is a *closed* run whose
        PR is still open. A Gitea we cannot reach answers with an empty list,
        which is exactly what the loop saw before this question existed.
        """
        try:
            prs = await self.gitea.list_prs(repo, state="open")
        except Exception as exc:  # noqa: BLE001 - an unanswerable question is a no-PR answer
            log.warning("could not list open PRs on %s: %s", repo, exc)
            raise
        return [
            pr
            for pr in prs
            if pr.user == self.cfg.gitea.bot_login
            and FLEET_PR_MARKER in (pr.body or "")
            and _refs_issue(pr.body or "", issue)
        ]

    async def _continue_parked_run(self, repo: str, issue: int, open_prs: list[Any]) -> bool:
        """Reopen the parked run that owns one of `open_prs` and queue its next attempt.

        The new attempt works the PR's own head branch — the branch the open PR
        belongs to — so the continuation pushes into the existing PR instead of
        opening a second one (#134). True when the issue is being continued and
        no second run may be created; False when there is nothing to continue.
        """
        for pr in open_prs:
            match = FLEET_RUN_ID_RE.search(pr.body or "")
            if match is None:
                continue
            owner = await self.store.get_run(match.group(1))
            if owner is None or owner.repo != repo or owner.issue != issue:
                continue
            if owner.state is not State.PARKED:
                # A declined run was refused on purpose; a done or escalated run
                # already landed. Neither is continued silently.
                log.info(
                    "open PR #%s on %s#%s belongs to run %s in state %s; not continuing",
                    pr.number,
                    repo,
                    issue,
                    owner.id,
                    owner.state,
                )
                continue
            latest = await self.store.latest_attempt(owner.id)
            fix = self.workflow_for(owner).stage("fix")
            ceiling = (fix.attempts if fix and fix.attempts else None) or self.cfg.budgets.per_run.attempts
            if latest is not None and (
                latest.policy.paused or latest.n >= ceiling or HUMAN_REBASE_MARKER in (latest.reason or "")
            ):
                return True  # existing work remains held; labels cannot bypass its limits
            branch = pr.head_branch or branch_name(owner)
            async with self.store.transaction():
                # Parking closed the run; `close=False` reopens it — the same
                # move `_consume_attempt` makes when it queues `n+1`.
                await self.store.set_run_state(owner.id, State.QUEUED, close=False)
                await self.store.create_attempt(
                    owner.id,
                    None,
                    branch=branch,
                    harness=self._fix_harness_name(owner.workflow),
                    node=self.node,
                    policy=(latest.policy if latest else Policy()).model_copy(
                        update={"tools": self._fix_tools(owner.workflow)}
                    ),
                    **self._ledger_keys(owner.workflow, await self._route_labels(owner)),
                )
            log.info(
                "run %s continued for %s#%s: next attempt on %s under open PR #%s",
                owner.id,
                repo,
                issue,
                branch,
                pr.number,
            )
            return True
        return False

    async def _supersede_other_prs(self, run: Run, keep: Any) -> None:
        """Retire any *other* open fleet PR on this issue, pointing at `keep` (#134).

        The fleet must never leave two open PRs on one issue for a human to
        reconcile. When the work moves on this issue — a push that opens the
        replacement PR, a merge that lands it — every earlier fleet PR on the
        same issue is closed with a comment naming the one that supersedes it.
        A PR without the fleet's stamp is a human's and is never touched.
        """
        # Crew task PRs are parallel deliverables, not competing retries.
        if run.parent_run_id:
            return
        try:
            others = await self.gitea.list_prs(run.repo, state="open")
        except Exception as exc:  # noqa: BLE001 - the work stands whether or not the cleanup does
            log.warning("could not list open PRs on %s to supersede: %s", run.repo, exc)
            return
        for pr in others:
            if pr.number == getattr(keep, "number", None):
                continue
            if (
                pr.user != self.cfg.gitea.bot_login
                or FLEET_PR_MARKER not in (pr.body or "")
                or not _refs_issue(pr.body or "", run.issue)
            ):
                continue
            try:
                await self.gitea.comment(
                    run.repo,
                    pr.number,
                    f"Superseded by PR #{keep.number} on {run.repo}: closing the earlier PR so "
                    f"{run.repo}#{run.issue} carries one open PR.",
                )
                await self.gitea.close_pr(run.repo, pr.number)
                log.info(
                    "closed superseded PR #%s on %s#%s (superseded by #%s)",
                    pr.number,
                    run.repo,
                    run.issue,
                    keep.number,
                )
            except Exception as exc:  # noqa: BLE001 - a failed cleanup is logged, never fatal
                log.warning("could not close superseded PR #%s on %s: %s", pr.number, run.repo, exc)

    async def queue_run(
        self,
        repo: str,
        issue: int,
        *,
        workflow: str | None = None,
        harness: str | None = None,
        model: str | None = None,
        priority: str | None = None,
        interactive: bool = False,
        by: str = "human",
        instruction: str | None = None,
    ) -> dict[str, Any]:
        """Open a run for one issue on demand (`fleet run`, `POST /api/runs`).

        Gitea is consulted for the title and labels so the run reads like every
        other one on the panel, but an unreachable Gitea does not block the
        queue: the run is opened under triage's defaults, because the decision
        being recorded here is the human's, not the label scan's.

        With no `workflow` given the issue's **own** labels choose it, the same
        way the label scan chooses. Falling straight to the first configured
        trigger meant hand-queueing a `type:feature` issue ran it through
        `bugfix`; the fallback still applies when nothing on the issue matches.
        """
        default_wf = next(iter(self.trigger_labels().values()), DEFAULT_WORKFLOW)
        known_closed = False
        title: str | None = None
        labels: list[str] = []
        change_class = "code-shaped"
        wf = workflow or default_wf
        try:
            issue_obj = await self.gitea.get_issue(repo, issue)
            known_closed = issue_obj.state == "closed"
            title = getattr(issue_obj, "title", None)
            labels = [str(x) for x in (getattr(issue_obj, "labels", None) or [])]
            if not workflow:
                wf = self.triggered_by(labels, self.trigger_labels()) or default_wf
            change_class = triage(
                self.cfg,
                repo,
                issue,
                labels,
                decided_by=f"human:{by}",
                workflow=wf,
                change_class=self.pinned_change_class(wf),
            ).change_class
        except Exception as exc:  # noqa: BLE001 - the queue decision is the human's, not Gitea's
            log.warning("could not read %s#%s from Gitea; queueing anyway: %s", repo, issue, exc)
        if known_closed:
            raise QueueError("the issue is closed; reopen it before queueing new work")
        spec = self.workflows.get(wf)
        if spec is not None and spec.executor == "crew":
            if harness or model or interactive or priority:
                raise QueueError("crew roles declare their own harness/model; dispatch without run-wide overrides")
            return await queue_crew(
                self.store, repo=repo, issue=issue, spec=spec, workflows=self.workflows, title=title or "", by=by
            )
        result = await queue_run(
            self.store,
            repo=repo,
            issue=issue,
            workflow=wf,
            harness=harness,
            model=model,
            interactive=interactive,
            by=by,
            instruction=instruction,
            priority=priority,
            title=title,
            labels=labels,
            change_class=change_class,
            required_evidence=self.cfg.required_evidence(change_class),
            default_harness=self._fix_harness_name(wf),
            policy_tools=self._fix_tools(wf),
            branch_name=branch_name,
        )
        log.info("run %s queued by %s for %s#%s (%s)", result["run"], by, repo, issue, wf)
        return result

    # ------------------------------------------------- the extract engine (#222)

    @staticmethod
    def is_extract(wf: WorkflowSpec) -> bool:
        """Does this workflow run entrypoints over a subject rather than a pod over an issue?"""
        return wf.executor in {"extract", "design"}

    async def queue_subjects(
        self,
        repo: str,
        subjects: Sequence[dict[str, Any]],
        *,
        workflow: str,
        model: str | None = None,
        priority: str | None = None,
        by: str = "api",
    ) -> dict[str, Any]:
        """Open one queued run per subject (`POST /api/runs` with `subject(s)`).

        The workflow must exist, must be an `extract` one and must actually be
        submit-triggered. All three are checked here rather than at the HTTP
        edge because the CLI's offline backend posts through the same door, and
        a submit to a *code* workflow would queue a run with no issue for a pod
        that would then try to open a PR against nothing.
        """
        wf = self.workflows.get(workflow)
        if wf is None:
            known = ", ".join(sorted(n for n, w in self.workflows.items() if self.is_extract(w))) or "(none)"
            raise QueueError(f"unknown workflow {workflow!r}; submit workflows on this fleet: {known}")
        if not self.is_extract(wf):
            raise QueueError(f"workflow {workflow!r} is a {wf.executor} workflow; subjects need an extract workflow")
        if not wf.submit_only:
            raise QueueError(f"workflow {workflow!r} does not declare trigger.submit")
        harness = self._entry_harness_name(wf)
        result = await queue_subject_runs(
            self.store,
            repo=repo,
            workflow=workflow,
            subjects=list(subjects),
            harness=harness,
            model=model or self._extract_model_group(wf),
            priority=priority,
            by=by,
        )
        if wf.executor == "design":
            for item in result["runs"]:
                policy = await self.store.get_policy(item["attempt"])
                await self.store.set_policy(
                    item["attempt"], policy.model_copy(update={"tools": self._fix_tools(workflow)}), by=by
                )
        log.info(
            "batch %s queued by %s: %s run(s) of %s on %s",
            result["batch"],
            by,
            result["queued"],
            workflow,
            repo,
        )
        return result

    def _entry_harness_name(self, wf: WorkflowSpec) -> str:
        """The harness an extract workflow's entry stages declare (`runner`)."""
        entries = wf.entry_stages()
        pod = entries[0].pod if entries else None
        return (pod.harness if pod and pod.harness else None) or RunnerHarness.name

    def _extract_model_group(self, wf: WorkflowSpec) -> str:
        """The model group an extract run leases: the last model-bearing entry stage's.

        `render` declares no model on purpose (it calls pymupdf, not vLLM), so
        the group is taken from the stage that does. The lease is still one
        model for the whole attempt — every entry stage shares it — and the
        stage that actually spends it is the one that gets to choose.
        """
        for stage in reversed(wf.entry_stages()):
            if stage.pod and stage.pod.model:
                return str(stage.pod.model)
        return str(self.cfg.models.extract)

    def extract_stages(self, wf: WorkflowSpec) -> list[EntryStage]:
        """The workflow's entry stages, resolved for the runner harness."""
        return [
            EntryStage(
                id=stage.id,
                entry=str(stage.pod.entry),
                attempts=max(1, int(stage.attempts or 1)),
                effort=(stage.pod.effort if stage.pod else None),
            )
            for stage in wf.entry_stages()
            if stage.pod is not None and stage.pod.entry
        ]

    def extract_harness_factory(self, run: Run, attempt: Attempt, wf: WorkflowSpec) -> Harness:
        """Build the pod for one subject attempt. Overridable for tests."""
        if wf.executor == "design":
            from fleet.open_design import OpenDesignHarness

            return OpenDesignHarness(self.cfg, run, attempt)
        return RunnerHarness(
            self.extract_stages(wf),
            subject=dict(run.subject or {}),
            run_id=run.id,
            attempt_id=attempt.id,
            python=self.cfg.harness.runner.python,
            bin=self.cfg.harness.runner.bin,
            default_effort=str(self.cfg.harness.effort or ""),
            # The page budget fleet reserved for this attempt, told to the
            # entrypoint so it can fan its pages out to exactly that width. It
            # is not advice: the KV pool was reserved on these numbers, and an
            # entrypoint that runs 50 page calls at once oversubscribes a cache
            # admission believes it has accounted for. The seats are the ones
            # this lease actually booked — the credits', not the config's
            # (spec 13b).
            page_concurrency=1 + self._booked_seats(attempt, "extract"),
            page_ctx_tokens=int(self.cfg.model_plane.reserve_for("extract")),
        )

    def artifact_path(self, attempt: Attempt, sentinel: Sentinel | None = None) -> Path:
        """Where this attempt's artifact directory is.

        From the live sentinel's workspace when there is one, and derived from
        the attempt id otherwise — `advance` can be re-entered on a later tick
        with no sentinel in hand, and the path is a pure function of the
        attempt either way.
        """
        ws = sentinel.workspace if sentinel is not None else None
        base = ws.path if ws is not None else Path(self.cfg.node.workdir) / attempt.id
        return artifacts_dir(base)

    async def _stage_validate(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        """Run the stage's named gates over the artifact (#222).

        This is the stage that makes an extract run trustworthy. A code run is
        checked by CI and a critic reading a diff; an extraction has neither,
        and the submitter writes what fleet hands it straight into golden
        tables. So the gates read the *bytes the pod produced* — not evidence
        the pod asserted about itself — and a failure holds the run with the
        failed gates' names in the reason: every gate runs, so the park names
        every finding rather than the first one, and leaves nothing to guess
        (cornerstone/fleet#304). The submitter never sees an unvalidated fact
        because a held run has no artifact recorded to collect.
        """
        path = self.artifact_path(attempt, sentinel)
        results = run_gates(stage.gates, path)
        await self._record_artifact(run, attempt, path, results, delivered=False)
        bad = gate_failures(results)
        if not bad:
            return True
        if len(bad) == 1:
            reason = f"gate {bad[0].name} failed: {bad[0].detail}"
        else:
            reason = "gates failed: " + "; ".join(f"{r.name}: {r.detail}" for r in bad)
        # A gate park is a *failure* — the artifact could not pass a named check —
        # and it is classified as one: `gate:<name>` names the check, so a parked
        # extract run is visible on a failure-class dashboard and to merit scoring
        # instead of sitting at NULL (#305). With several failed gates the class
        # names the first one in declared order; the reason carries all of them.
        await self._park(run, attempt, reason[:500], f"gate:{bad[0].name}", label=HELD_LABEL)
        await self._release(attempt, sentinel, pushed=False)
        return False

    async def _stage_deliver(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        """Record the artifact on the run and finish. The submitter collects it.

        `by: submitter` in the workflow is literal: fleet does not write to the
        consumer's database and has no issue to close, so "delivered" means the
        artifact is recorded and `GET /api/runs/{id}` will answer with it. The
        workspace is released **unpushed**, which is what keeps the artifact on
        disk for the normal workspace retention window rather than deleting it
        the moment it became useful.
        """
        path = self.artifact_path(attempt, sentinel)
        if self.workflow_for(run).executor == "design":
            project = "project.tar" if (path / "project.tar").is_file() else "project.json"
            evidence = ("result.json", project)
        else:
            evidence = self.cfg.required_evidence(EXTRACT_CHANGE_CLASS)
        missing = [name for name in evidence if not (path / name).exists()]
        if missing:
            # The `data-shaped` evidence class, enforced rather than declared:
            # these are paths in the artifact, and a delivery missing one is a
            # delivery the submitter cannot use.
            await self._park(
                run,
                attempt,
                f"{EXTRACT_CHANGE_CLASS} evidence missing from the artifact: {', '.join(missing)}"[:500],
                None,
                label=HELD_LABEL,
            )
            await self._release(attempt, sentinel, pushed=False)
            return False
        await self._record_artifact(run, attempt, path, [], delivered=True, by=str(stage.by or "submitter"))
        await self.store.update_attempt_state(
            attempt.id, State.DONE, outcome=Outcome.DONE, reason=f"artifact delivered at {path}"[:500]
        )
        await self._release(attempt, sentinel, pushed=False)
        return False

    async def _record_artifact(
        self,
        run: Run,
        attempt: Attempt,
        path: Path,
        gates: Sequence[GateResult],
        *,
        delivered: bool,
        by: str = "",
    ) -> None:
        """One `artifact` event: where it is, what was checked, whether it shipped."""
        payload: dict[str, Any] = {
            "run": run.id,
            "attempt": attempt.id,
            "path": str(path),
            "uri": path.as_uri() if path.is_absolute() else str(path),
            "subject": dict(run.subject or {}),
            "batch": run.batch_id,
            "delivered": delivered,
            "gates": [g.as_dict() for g in gates],
            # The gates that ran but could not do their whole job (#304): the
            # `warned` flags sat in the list above and nothing counted them, so
            # a run delivered green with half its checks no-ops said so nowhere.
            "gate_warnings": [g.name for g in gates if g.warned],
        }
        if by:
            payload["by"] = by
        await self.store.add_event(attempt.id, EventKind.ARTIFACT, payload)

    def pinned_change_class(self, workflow_name: str) -> str | None:
        """A workflow's `change_class:`, when it pins one (§3). None otherwise."""
        wf = self.workflows.get(workflow_name)
        return wf.change_class if wf else None

    def deliverable_for(self, workflow_name: str, stage_id: str = "fix") -> str | None:
        """The `deliverable:` a workflow's pod stage declares — `report`, or None."""
        wf = self.workflows.get(workflow_name)
        if wf is None:
            return None
        return wf.deliverable(stage_id) or wf.any_deliverable()

    def _fix_stage(self, workflow_name: str) -> Any:
        wf = self.workflows.get(workflow_name) or fallback_workflow(workflow_name)
        return wf.stage("fix")

    def _fix_harness_name(self, workflow_name: str) -> str:
        stage = self._fix_stage(workflow_name)
        pod = stage.pod if stage else None
        return (pod.harness if pod and pod.harness else None) or self.cfg.harness.ic

    def _fix_tools(self, workflow_name: str) -> list[str]:
        """The fix stage's declared tool allowlist — the attempt's `policy.tools`.

        An empty list is the stage declaring nothing, which `Policy.allows`
        reads as "allow" — the same as before workflows could say anything —
        so a daemon with no `workflows/` directory is unchanged.
        """
        stage = self._fix_stage(workflow_name)
        pod = stage.pod if stage else None
        return list(pod.tools) if pod and pod.tools else []

    def _ledger_keys(
        self, workflow_name: str, labels: Sequence[str] | None = None, *, stage_id: str = "fix"
    ) -> dict[str, str | None]:
        """The merit-ledger keys for an attempt (spec 13b): prompt, effort, area.

        Recorded now so the phase-2 `fleet.merit` view has history. `effort` is
        whatever the harness config calls its reasoning-effort knob, or None
        when it has none; `area` is the issue's `area:*` label, minus the
        prefix, because the phase-2 key is the area itself.
        """
        wf = self.workflows.get(workflow_name) or fallback_workflow(workflow_name)
        harness_cfg = self.cfg.harness
        effort = getattr(harness_cfg, "effort", None) or getattr(harness_cfg, "reasoning_effort", None)
        if self.is_extract(wf):
            # An extract configuration is (model, entrypoint, effort) — there is
            # no prompt file to hash, so the entrypoint module *is* the identity
            # in `prompt_version` until slice 2 gives it a version of its own.
            # `area` stays empty: an extraction is about a document, not a repo
            # area, and inventing one would put it in the same merit bucket as
            # the fix pods working that area.
            entries = wf.entry_stages()
            last = entries[-1] if entries else None
            pod = last.pod if last else None
            return {
                "prompt_version": str(pod.entry) if pod and pod.entry else None,
                "effort": str((pod.effort if pod else None) or effort or "") or None,
                "area": None,
            }
        stage = wf.stage(stage_id)
        prompt = wf.resolve_prompt(stage) if stage else None
        pod = stage.pod if stage else None
        return {
            "prompt_version": prompt_version(prompt) if prompt else None,
            "effort": str((pod.effort if pod else None) or effort or "") or None,
            "area": area_label(labels),
        }

    async def _route_labels(self, run: Run) -> list[str]:
        """The labels triage saw for a run's issue, for the ledger's area key."""
        if run.issue is None:
            return []
        route = await self.store.get_route(run.repo, run.issue)
        seen = route.labels_seen if route else None
        return [str(x) for x in seen] if isinstance(seen, list) else []

    async def _queued_in_priority_order(self) -> list[Attempt]:
        """Compatibility view of the production admission order."""
        return [attempt for attempt, _ in await self._prioritized_attempts(State.QUEUED)]

    # ---------------------------------------------------------- 2. lease expiry

    async def expire_leases(self, report: TickReport | None = None) -> list[Attempt]:
        """Re-queue whatever lost its lease, and park what keeps losing it.

        A lease expiry is free by design: the attempt goes back to `queued` at
        the same `n`, so losing a daemon costs wall time and never an attempt.
        The hole that left is that *nothing* counted them. An attempt whose pod
        is gone — the daemon was OOM-killed under it, the node went away, the
        clone never came back — expires, re-queues, is admitted, starts, expires
        again, for ever: `cornerstone/corner#861`'s only attempt took **59**
        leases and 59 `attempt.start`s at `n=1` while `budgets.per_run.attempts`
        was 3, and every cycle re-cloned the workspace.

        So the free re-queue stays free *while the pod is making progress*, and
        an attempt that burns `budgets.per_run.attempts` expiries with no tool
        call, push, evidence, CI reading or verdict in between is parked as an
        infrastructure failure with a human-readable reason. One re-queue per
        expiry (the lease row is cleared, so a tick cannot see the same expiry
        twice) and a bounded number of them.
        """
        report = report or TickReport()
        requeued = await self.lease.expire_stale()
        report.requeued += len(requeued)
        kept: list[Attempt] = []
        cap = max(1, int(self.cfg.budgets.per_run.attempts))
        for att in requeued:
            # Setup can stall before the sentinel starts heartbeating. Expiring
            # its database lease alone leaves the local driver alive and makes
            # admission skip this attempt forever. Keep it registered until its
            # cancellation cleanup finishes, before allowing a replacement.
            task = self._tasks.get(att.id)
            sentinel = self._sentinels.get(att.id)
            if task is not None:
                log.warning("stopping local driver for expired lease %s", att.id)
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
                if self._tasks.get(att.id) is task:
                    self._tasks.pop(att.id, None)
                if self._sentinels.get(att.id) is sentinel:
                    self._sentinels.pop(att.id, None)
            self._backoff.pop(att.id, None)
            expiries = await self.store.count_lease_expiries(att.id)
            if expiries < cap:
                kept.append(att)
                continue
            run = await self.store.get_run(att.run_id)
            if run is None:
                kept.append(att)
                continue
            await self._park(
                run,
                att,
                f"lease expired {expiries}x at attempt {att.n} with no pod progress "
                f"(cap {cap}); the pod is not coming back",
                FailureClass.INFRA,
            )
        return kept

    # -------------------------------------------------------------- 3. admission

    async def _prioritized_attempts(self, state: State) -> list[tuple[Attempt, Run]]:
        """Repository band, document band, urgency with bounded aging, then FIFO.

        Original run creation supplies age on retries. Stored route labels and
        operator-owned workflow defaults supply priority; pods cannot promote
        themselves by changing their policy or writing a request in prose.
        """
        from fleet.scheduling import aged_priority

        now = datetime.now(UTC)
        pending = []
        for attempt in await self.store.list_attempts([state]):
            run = await self.store.get_run(attempt.run_id)
            if run is not None:
                rank = aged_priority(
                    await self._run_priority(run), run.created_at, now=now,
                    interval_s=self.cfg.scheduling.aging_interval_s,
                    max_steps=self.cfg.scheduling.aging_max_steps,
                )
                key = (run.repo not in self.cfg.scheduling.priority_repos,
                       self.workflow_for(run).executor != "application",
                       not self.is_extract(self.workflow_for(run)), -rank,
                       run.created_at or now, run.id, attempt.n)
                pending.append((key, attempt, run))
        return [(attempt, run) for _, attempt, run in sorted(pending, key=lambda item: item[0])]

    async def _run_priority(self, run: Run) -> int:
        from fleet.scheduling import PRIORITIES, priority_label_rank

        override = run.overrides.get("priority")
        if override in PRIORITIES:
            return PRIORITIES[override]
        if run.parent_run_id:
            parent = await self.store.get_run(run.parent_run_id)
            if parent is not None:
                return await self._run_priority(parent)
        return priority_label_rank(await self._route_labels(run), self.workflow_for(run).priority)

    async def _pending_reviews(self) -> list[tuple[Attempt, Run]]:
        """Reviews still needing capacity; active reviewers already hold it."""
        reviews = await self._prioritized_attempts(State.REVIEW)
        if not reviews:
            return []
        leased = {attempt.id for attempt in await self.store.leased_attempts()}
        return [(attempt, run) for attempt, run in reviews if attempt.id not in leased]

    async def _urgent_headroom_available(self, model: Any, reserve: int, run: Run | None) -> bool:
        """Leave configured job capacity somewhere in this compatible model group.

        The reserve spans deployments, rather than wasting a seat on every GPU.
        It is a room check, not a lease or an exclusive GPU reservation. Failed
        probes cannot count as spare capacity. Existing work is never evicted.
        """
        from fleet.scheduling import PRIORITIES

        jobs = self.cfg.scheduling.urgent_headroom_jobs
        if not jobs or run is None:
            return True
        if run.repo in self.cfg.scheduling.priority_repos or await self._run_priority(run) == PRIORITIES["critical"]:
            return True
        leased = await self.store.leased_attempts()
        limit = self.cfg.model_plane.max_seqs
        if limit and (len(leased) + 1 + jobs) * self.seats() > limit:
            return False
        group = model.group_name or model.name
        usage = await self.store.kv_reserved()
        cost = max(self.reservation("fix"), self.reservation("review"))
        if self.cfg.credits.enabled:
            cost = max(self.cfg.model_plane.reserve_for(stage) for stage in ("fix", "review")) * self.seats()
        free_jobs = 0
        for candidate in await self.store.list_models():
            if not in_model_group(candidate, group) or self.cfg.model_plane.reserved_for_interactive(candidate):
                continue
            if not await self._probe_ok(candidate):
                continue
            pool = self.cfg.model_plane.pool_for(candidate)
            if not pool:
                return True
            free = pool - usage.get(candidate.name, 0) - (reserve if candidate.name == model.name else 0)
            free_jobs += max(0, free // max(1, cost))
        return free_jobs >= jobs

    async def _acquire_model_lease(self, attempt: Attempt, run: Run, model: Any, reserve: int,
                                 *, state: State | None = State.RUNNING, stage: str | None = None) -> Attempt | None:
        """Serialize the final capacity check and lease across authors and critics."""
        if not hasattr(self, "_model_admission_lock"):
            self._model_admission_lock = asyncio.Lock()
        async with self._model_admission_lock:
            if (await self._local_capacity_reason(attempt)
                    or not await self._seats_available(model, reserve)
                    or not await self._urgent_headroom_available(model, reserve, run)):
                return None
            if stage and self.cfg.credits.enabled:
                attempt = await self._credit_wall_ceiling(run, attempt, model.name)
                keys = self._ledger_keys(run.workflow, await self._route_labels(run))
                reserve = await self._seated_reserve(stage, model.name, keys, attempt.id)
            if state is State.RUNNING:
                await self.store.update_attempt_state(attempt.id, State.ADMITTED, reason=None, clear_failure=True)
            return await self.lease.acquire(attempt, ctx_reserve=reserve, model=model, state=state)

    async def _local_capacity_reason(self, attempt: Attempt) -> str:
        """Reserve node capacity before asynchronous provisioning can fill the disk."""
        active = {a.id: a for a in await self.store.leased_attempts() if a.node == self.node}
        active.pop(attempt.id, None)
        if len(active) >= self.cfg.node.max_active_pods:
            return f"node pod capacity full ({len(active)}/{self.cfg.node.max_active_pods})"
        extracts = sum(a.harness == "runner" for a in active.values())
        if attempt.harness == "runner" and extracts >= self.cfg.node.max_extract_pods:
            return f"node extraction capacity full ({extracts}/{self.cfg.node.max_extract_pods})"
        reserved = (len(active) + 1) * self.cfg.node.workspace_reserve_bytes
        for configured in [self.cfg.node.workdir, *self.cfg.node.storage_paths]:
            path = Path(configured)
            while not path.exists() and path != path.parent:
                path = path.parent
            usage = shutil.disk_usage(path)
            if usage.used + reserved > usage.total * self.cfg.node.disk_max:
                return (f"disk headroom {configured}: {reserved} bytes reserved for "
                        f"{len(active) + 1} pods exceeds admission limit")
        return ""

    async def _finish_closed_issue(self, run: Run, attempt: Attempt) -> bool:
        """Read the forge, not the tick cache, immediately before spending work."""
        if run.issue is None:
            return False
        issue = await self.gitea.get_issue(run.repo, run.issue)
        if issue.state != "closed":
            return False
        from fleet.resolution import complete_issue_run

        await complete_issue_run(self.store, run, attempt, "issue already closed at the forge")
        return True

    # ------------------------------------------------ closing what landed / declined

    async def _run_was_partial(self, run: Run) -> bool:
        """Whether any attempt of the run ended as a `partial` report: its PR is not the whole fix."""
        return any(a.outcome is Outcome.PARTIAL for a in await self.store.list_attempts(run_id=run.id))

    async def _close_landed_issue(self, run: Run, attempt: Attempt, pr: Any, *, landed_by: str) -> bool:
        """Close the run's issue because the run's own PR is merged into its base.

        Spec §4.6 keeps closing keywords out of agent text so that Gitea never
        closes an issue on its own: *the fleet* closes it, and only for a fix
        that really landed. For the fleet's own merge that is `_stage_close`.
        This is the same act for a PR a human merged (or merged as part of a
        bundle) — before it, such a run went `done` and its issue stayed open
        and trigger-labelled forever, because nothing could close it: the PR
        body says `refs #N` by design.

        Evidence, all read from the forge right here: the PR is merged, the
        merge commit is contained in the current head of the PR's base branch,
        and the run never ended as `partial`. A merge the fleet did not make
        also needs the fleet's latest review to say the change fixes the whole
        issue (`Fixes the issue: yes`): humans merge slices, step-1 tools and
        "the defect persists until the operator swap lands" PRs, and those
        must leave the issue open. It closes at most once per run
        (`issue.closed`), skips an issue that is already closed, and never
        re-closes one a human reopened.
        """
        if run.issue is None or run.parent_run_id:
            return False
        number = getattr(pr, "number", None)
        merge_sha = str(getattr(pr, "merge_commit_sha", "") or "")
        base = str(getattr(pr, "base_branch", "") or "")
        if not getattr(pr, "merged", False) or not merge_sha or not base or not number:
            return False
        if await self.store.list_run_events(run.id, kind=[ISSUE_CLOSED_EVENT, "issue.resolved"], limit=1):
            return False
        if await self._run_was_partial(run):
            return False
        verdicts = await self.store.list_run_events(run.id, kind=EventKind.VERDICT, limit=1)
        verdict = verdicts[0].payload if verdicts else {}
        fixes = FIXES_ISSUE_RE.search(str(verdict.get("reason") or ""))
        if not fixes or fixes.group(1).lower() != "yes":
            log.info(
                "%s#%s: PR #%s landed but the fleet review did not confirm a whole fix; leaving it open",
                run.repo, run.issue, number,
            )
            return False
        issue = await self.gitea.get_issue(run.repo, run.issue)
        if issue.state == "closed":
            return False
        base_sha = await self.gitea.branch_sha(run.repo, base)
        if not base_sha:
            return False
        # `base_head...merge` is empty exactly when the merge commit is already
        # contained in the base head. A missing commit raises: no close.
        walk = await self.gitea.compare(run.repo, base_sha, merge_sha)
        if walk.commits:
            log.info("%s#%s: PR #%s merge %s is not on %s; not closing", run.repo, run.issue, number, merge_sha, base)
            return False
        reviewed = (
            f"\n- Fleet review (`{verdict.get('verdict', '?')}` at head "
            f"`{str(verdict.get('head_sha') or '?')[:12]}`): {fixes.group(0)}"
        )
        body = "\n".join(
            [
                "**[fleet · landed]**",
                "",
                f"The fix for this issue landed: PR #{number} was merged into `{base}` {landed_by}.",
                "",
                "Evidence:",
                f"- PR: {getattr(pr, 'html_url', '') or f'#{number}'}",
                f"- Merge commit: `{merge_sha}`",
                f"- Verified contained in `{base}` at `{base_sha}`{reviewed}",
                "",
                f"Run `{run.id}`, attempt {attempt.n}. Reopen this issue if the fix is incomplete; "
                "a reopen after this closure is treated as new work.",
            ]
        )
        await self.gitea.comment(run.repo, run.issue, body, marker=f"fleet:landed={run.id}")
        await self.gitea.close_issue(run.repo, run.issue)
        await self.store.add_event(
            attempt.id,
            ISSUE_CLOSED_EVENT,
            {
                "repo": run.repo,
                "issue": run.issue,
                "pr": number,
                "merge_commit": merge_sha,
                "base": base,
                "base_sha": base_sha,
                "landed_by": landed_by,
            },
        )
        log.info("closed %s#%s: PR #%s landed on %s (%s)", run.repo, run.issue, number, base, merge_sha[:12])
        return True

    async def _merged_pr_of(self, run: Run) -> Any:
        """The PR a `merge` event on this run names, read fresh from the forge, or None."""
        for event in await self.store.list_run_events(run.id, kind=EventKind.MERGE, limit=50):
            number = event.payload.get("pr")
            if number and (event.payload.get("external") or event.payload.get("merged")):
                return await self.gitea.get_pr(run.repo, int(number))
        return None

    @staticmethod
    def _decline_is_a_verdict(attempt: Attempt) -> bool:
        """Whether a declined attempt is the pod's reasoned verdict on the issue.

        Only those retire the issue from the trigger backlog. A human's eject,
        a fence refusal, a question asked in prose, a fix sitting on a branch
        with no PR, and a question that timed out are all somebody else's move,
        and keep the issue exactly where a human will look for it.
        """
        if attempt.state is not State.DECLINED or attempt.outcome is not Outcome.DECLINED:
            return False
        reason = str(attempt.reason or "")
        return not (
            not reason.strip()
            or reason.startswith(("ejected by ", "forbidden_path:", ALREADY_FIXED_REASON))
            or reason.startswith(ASKED_IN_PROSE_REASON)
        )

    async def _retire_declined_issue(self, run: Run, attempt: Attempt, issue: Any = None) -> bool:
        """Take a declined issue out of the trigger backlog, saying why, on the issue.

        A decline is terminal: `_requeue_due` never restarts it. Left carrying
        `bug`, the issue sat in "trigger-labelled open issues have no open run"
        forever, so the count stopped meaning "work nobody is doing". The
        trigger label comes off, `fleet:declined` goes on, and the route
        records the new label set — so a human who re-adds the trigger label is
        a relabel and gets a fresh run.
        """
        if run.issue is None or run.parent_run_id or not self._decline_is_a_verdict(attempt):
            return False
        if issue is None:
            issue = await self.gitea.get_issue(run.repo, run.issue)
        if issue.state != "open":
            return False
        labels = [str(x) for x in getattr(issue, "labels", None) or []]
        triggers = [label for label in labels if label in self.trigger_labels()]
        if not triggers:
            return False
        with contextlib.suppress(Exception):
            await self.gitea.ensure_labels(run.repo, [DECLINED_LABEL])
        remaining = await self.gitea.set_labels(run.repo, run.issue, add=[DECLINED_LABEL], remove=triggers)
        if any(label in self.trigger_labels() for label in remaining or []):
            return False
        route = await self.store.get_route(run.repo, run.issue)
        if route is not None:
            await self.store.upsert_route(route.model_copy(update={"labels_seen": human_labels(remaining)}))
        listed = ", ".join(f"`{label}`" for label in triggers)
        reason = str(attempt.reason or "declined")
        body = "\n".join(
            [
                "**[fleet · declined]**",
                "",
                f"Run `{run.id}` (attempt {attempt.n}) declined this issue:",
                "",
                "> " + reason[:1500].replace("\n", "\n> "),
                "",
                f"The fleet will not retry a declined issue on its own, so {listed} came off and "
                f"`{DECLINED_LABEL}` went on: the trigger backlog now counts only work nobody is doing. "
                f"Re-add {listed} to dispatch a fresh run, or close the issue if the decline is right.",
            ]
        )
        with contextlib.suppress(Exception):
            await self.gitea.comment(run.repo, run.issue, body, marker=f"fleet:declined={run.id}")
        await self.store.add_event(
            attempt.id, "issue.retired", {"repo": run.repo, "issue": run.issue, "removed": triggers}
        )
        log.info("retired declined %s#%s from the trigger backlog (removed %s)", run.repo, run.issue, triggers)
        return True

    async def _settle_unworked(self, repo: str, issue: Any, route: Route) -> bool:
        """Settle an unworked trigger-labelled issue whose latest run already ended it.

        Two endings leave an issue open with no run and nothing to do: the
        run's PR landed outside the fleet (`done`, external merge) and the
        issue was never closed, or the run was declined. The first closes with
        the landing evidence, the second retires from the trigger backlog.
        Bounded per tick and re-read at most hourly per issue.
        """
        if self._settle_budget <= 0:
            return False
        key = (repo, int(issue.number))
        now = time.monotonic()
        last = self._settle_checked.get(key)
        if last is not None and now - last < UNWORKED_RECHECK_S:
            return False
        self._settle_checked[key] = now
        try:
            latest = await self.store.latest_run(repo, issue.number)
            if latest is None or latest.parent_run_id:
                return False
            attempt = await self.store.latest_attempt(latest.id)
            if attempt is None:
                return False
            if latest.state is State.DONE:
                pr = await self._merged_pr_of(latest)
                if pr is None:
                    return False
                self._settle_budget -= 1
                return await self._close_landed_issue(latest, attempt, pr, landed_by="outside the fleet")
            if latest.state is State.DECLINED and self._decline_is_a_verdict(attempt):
                self._settle_budget -= 1
                return await self._retire_declined_issue(latest, attempt, issue)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - one unreadable issue must not stop the scan
            log.warning("settling unworked %s#%s failed: %s", repo, issue.number, exc)
        return False

    def notify_application(self) -> None:
        """Wake durable application work without waiting behind a long forge scan.

        The fast pass admits CODS first and then applications through the same
        capacity/lease path. It neither provisions code pods for the app nor
        reserves a deployment outside the shared pool.
        """
        if self.draining or self._shutting_down or not self.cfg.applications.enabled:
            return
        if self._application_admission_task is None or self._application_admission_task.done():
            self._application_admission_task = asyncio.create_task(self._admit_application_requests())

    async def _admit_application_requests(self) -> None:
        try:
            while not self.draining and not self._shutting_down:
                queued = [a for a in await self.store.list_attempts([State.QUEUED]) if a.harness == "application"]
                if not queued:
                    return
                from fleet.application_store import ApplicationStore

                app = ApplicationStore(self.store)
                for attempt in queued:
                    await app.expire_queue(attempt, self.cfg.applications.queue_s)
                await self.admit_queued(application_only=True)
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("application admission pass failed; ordinary reconcile will retry")
        finally:
            self._application_admission_task = None

    async def admit_queued(self, report: TickReport | None = None, *, application_only=False) -> list[Attempt]:
        async with self._admission_pass_lock:
            return await self._admit_queued(report, application_only=application_only)

    async def _admit_queued(self, report: TickReport | None = None, *, application_only=False) -> list[Attempt]:
        report = report or TickReport()
        started: list[Attempt] = []
        if await self.is_draining():
            # Before the draining check this re-queued `admitted` rows *while
            # the daemon was shutting down*, which is admission work by another
            # name: the row it frees is the row the next tick tries to start.
            return started
        # Reviews use the same model plane. Keep capacity free for a CODS
        # review instead of letting a background fix take it first this tick.
        # poll_ci runs before admission so newly ready reviews count as well.
        reviews = await self._pending_reviews()
        if any(run.repo in self.cfg.scheduling.priority_repos for _, run in reviews):
            return started
        # A review is the only thing that turns a pod-hour into a merge, and
        # it draws on the same KV pool (#242): while anything is waiting on
        # review, the room checks below see the pod's reservation *plus* one
        # review reservation, so a new pod can never refill the last free KV
        # of a deployment. The headroom is a room check only — the lease still
        # books the pod's own reservation, not the headroom.
        review_headroom = self.reservation("review") if reviews else 0
        now = time.monotonic()
        #: The node gate is a node fact: evaluate it once per tick per
        #: (model, stage), before the per-attempt decisions, and let a
        #: failing gate short-circuit the per-attempt Gitea lookups
        #: (cornerstone/fleet#176).
        node_gates: dict[tuple[str, str], Admission] = {}
        withheld_reasons: dict[str, int] = {}
        withheld = 0
        reclaimed = False
        for attempt, run in await self._prioritized_attempts(State.QUEUED):
            application = self.workflow_for(run).executor == "application"
            if application_only and not application and run.repo not in self.cfg.scheduling.priority_repos:
                continue
            if not application_only:
                await self.progress.advance("admit_queued", attempt.id)
            if self.draining:
                break
            if attempt.id in self._tasks:
                continue
            until = self._backoff.get(attempt.id)
            if until is not None and now < until:
                continue
            try:
                application_request = None
                if application:
                    from fleet.application_store import ApplicationStore

                    app = ApplicationStore(self.store)
                    if await app.expire_queue(attempt, self.cfg.applications.queue_s):
                        continue
                    application_request = await app.request(run.id)
                    if application_request is None:
                        await self.store.update_attempt_state(
                            attempt.id, State.PARKED, reason="application input is missing", outcome=Outcome.ERROR
                        )
                        continue
                    if not self.cfg.applications.enabled:
                        withheld += 1
                        withheld_reasons["application execution disabled"] = 1
                        continue
                if self.workflow_for(run).executor == "actions":
                    decision = await admit(
                        self.store, self.cfg, attempt, model=None, stage="actions", lookups=self._lookups(run), run=run
                    )
                    if not decision.ok:
                        withheld += 1
                        withheld_reasons[decision.reason] = withheld_reasons.get(decision.reason, 0) + 1
                        continue
                    if await self._finish_closed_issue(run, attempt):
                        continue
                    leased = await self.lease.acquire(attempt, ctx_reserve=0, state=State.RUNNING)
                    self._backoff.pop(attempt.id, None)
                    report.admitted += 1
                    started.append(leased)
                    self._tasks[attempt.id] = asyncio.create_task(self._drive_actions(run, leased))
                    continue
                # An extract lease reserves per concurrent page call, not per
                # document (#222): `ctx_reserve.extract`, times the same headroom.
                stage_name = ("application" if application
                              else "extract" if self.workflow_for(run).executor == "extract" else "fix")
                reserve = application_request.reservation() if application_request else self.reservation(stage_name)
                if self.cfg.credits.enabled and not application:
                    reserve = self.cfg.model_plane.reserve_for(stage_name) * (
                        1 + 2 * self.cfg.model_plane.subagent_headroom
                    )
                room = reserve + review_headroom
                model = await self.select_model(attempt, run, reserve=room)
                if model is None:
                    reason = await self._model_unavailable_reason(run, room)
                    withheld += 1
                    withheld_reasons[reason] = withheld_reasons.get(reason, 0) + 1
                    continue
                if not await self._seats_available(model, room):
                    reason = "model sequence/KV capacity unavailable"
                    withheld += 1
                    withheld_reasons[reason] = withheld_reasons.get(reason, 0) + 1
                    continue
                gate_key = (getattr(model, "name", str(model)), stage_name)
                gate = node_gates.get(gate_key)
                if gate is None:
                    gate = await node_gate(self.store, self.cfg, model, stage=stage_name)
                    node_gates[gate_key] = gate
                decision = await admit(
                    self.store,
                    self.cfg,
                    attempt,
                    model=model,
                    stage=stage_name,
                    lookups=self._lookups(run),
                    run=run,
                    node=gate,
                )
                if not decision.ok and decision.reason.startswith("disk ") and not reclaimed:
                    reclaimed = True
                    # A disk-withheld tick should self-heal when the space is
                    # reclaimable: sweep the workdir (orphan trees from a dead
                    # daemon), re-measure, then decide — otherwise the gate stays
                    # withheld for as long as nobody's trees sit there
                    # (cornerstone/fleet#177).
                    if await self.sweep_workspaces(force=True, reclaim=True):
                        gate = await node_gate(self.store, self.cfg, model, stage=stage_name)
                        node_gates[gate_key] = gate
                        decision = await admit(
                            self.store,
                            self.cfg,
                            attempt,
                            model=model,
                            stage=stage_name,
                            lookups=self._lookups(run),
                            run=run,
                            node=gate,
                        )
                if not decision.ok:
                    withheld += 1
                    withheld_reasons[decision.reason] = withheld_reasons.get(decision.reason, 0) + 1
                    # A failing node gate already left one verdict in the kv row
                    # and the tick line; only per-attempt reasons get their line.
                    if gate.ok:
                        log.debug("admission withheld for %s: %s", attempt.id, decision.reason)
                    continue
                capacity_reason = await self._local_capacity_reason(attempt)
                if capacity_reason:
                    withheld += 1
                    withheld_reasons[capacity_reason] = withheld_reasons.get(capacity_reason, 0) + 1
                    continue
                if await self._finish_closed_issue(run, attempt):
                    continue
                attempt = await self._refresh_policy_tools(run, attempt, stage_name)
                if self.draining:
                    break
                leased = await self._acquire_model_lease(
                    attempt, run, model, reserve, stage=None if application else stage_name
                )
                if leased is None:
                    reason = "model capacity changed or is reserved for urgent work"
                    withheld += 1
                    withheld_reasons[reason] = withheld_reasons.get(reason, 0) + 1
                    continue
                self._backoff.pop(attempt.id, None)
                ledger_keys = self._ledger_keys(run.workflow, await self._route_labels(run))
                if application_request:
                    ledger_keys.update(prompt_version=application_request.prompt_version, area="corner-study")
                stamped = await self.store.stamp_attempt(leased.id, **ledger_keys)
                leased = stamped or leased
                report.admitted += 1
                started.append(leased)
                if application:
                    from fleet.application_worker import drive_application

                    self._tasks[attempt.id] = asyncio.create_task(drive_application(self, run, leased, model))
                else:
                    self._tasks[attempt.id] = asyncio.create_task(self._drive(run, leased, model))
            except GiteaError as exc:
                # An unavailable issue-state check withholds admission; it is
                # not a harness failure and must not burn this attempt's retries.
                log.warning("forge unavailable before admission of %s: %s", attempt.id, exc)
                withheld += 1
                reason = "forge issue state unavailable"
                withheld_reasons[reason] = withheld_reasons.get(reason, 0) + 1
            except Exception as exc:  # noqa: BLE001 - isolate a bad row
                await self._attempt_error(run, attempt, exc)
                withheld += 1
                reason = "attempt error"
                withheld_reasons[reason] = withheld_reasons.get(reason, 0) + 1
                continue
        await self._record_admission(report, withheld=withheld, reasons=withheld_reasons, admitted=len(started))
        return started

    async def _record_admission(
        self, report: TickReport, *, withheld: int, reasons: dict[str, int], admitted: int
    ) -> None:
        """Record this tick's admission verdict (#176).

        The verdict is one kv row — `admission` — so `/api/status` can answer
        "why is nothing running?" without reading the journal, and `streak`
        counts consecutive fully-withheld ticks (queued > 0, admitted == 0),
        which is what the header chip waits for. Going from admitting to
        fully withheld is a state transition: one `admission` event and one
        alert, not one per attempt per tick.
        """
        if withheld:
            report.withheld = withheld
            # The dominant reason is the node fact; ties break on the reason
            # string so the verdict is deterministic for the same tick.
            report.withheld_reason = sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
        prev = await self.store.kv_get(ADMISSION_KEY, None)
        prev_streak = int(prev.get("streak", 0) or 0) if isinstance(prev, dict) else 0
        full = withheld > 0 and admitted == 0
        verdict = {
            "ts": datetime.now(UTC).isoformat(),
            "withheld": withheld,
            "reason": report.withheld_reason if withheld else None,
            "reasons": dict(reasons) if withheld else {},
            "streak": prev_streak + 1 if full else 0,
        }
        await self.store.kv_set(ADMISSION_KEY, verdict)
        if full and prev_streak == 0:
            await self.store.add_event(
                None,
                EventKind.ADMISSION,
                {"withheld": withheld, "reason": verdict["reason"], "reasons": verdict["reasons"]},
            )
            log.warning("admission fully withheld for %d queued attempt(s): %s", withheld, verdict["reason"])
            await self.notifier.alert(
                f"nothing admitted: {withheld} queued, all withheld — {verdict['reason']}",
                title="fleet: admission withheld",
            )

    async def _attempt_error(self, run: Run, attempt: Attempt, exc: Exception) -> None:
        """One attempt row raised inside the tick: record it, back it off, park after N.

        The exception is a harness failure (`failure_class=harness`) — the code
        around the attempt blew up, not the attempt's work — so the attempt is
        retried at the same `n` after a backoff, like any non-consuming
        failure, but a row that keeps raising is a human's problem, not a
        per-tick flap: at the cap the run parks, audibly (#109).
        """
        log.warning("attempt %s raised in the tick: %s", attempt.id, exc)
        current = await self.store.get_attempt(attempt.id)
        if current is None or current.state in TERMINAL_STATES:
            return  # the row moved on; nothing to repair
        attempt = current
        reason = str(exc)[:500]
        errors = await self.store.list_events(attempt_id=attempt.id, kind=ATTEMPT_ERROR_EVENT, limit=100)
        await self.store.add_event(
            attempt.id,
            ATTEMPT_ERROR_EVENT,
            {
                "attempt": attempt.id,
                "run": run.id,
                "failure_class": str(FailureClass.HARNESS),
                "reason": reason,
            },
        )
        count = len(errors) + 1
        if count >= self.max_same_n_retries:
            self._backoff.pop(attempt.id, None)
            await self._park(
                run,
                attempt,
                f"{count} harness errors at attempt {attempt.n}: {reason[:300]}",
                FailureClass.HARNESS,
            )
            return
        if attempt.lease_expires is not None:
            await self.lease.release(attempt.id, reason="harness error; re-queued")
        await self.store.update_attempt_state(
            attempt.id,
            State.QUEUED,
            reason=f"harness error; retrying attempt {attempt.n} ({count}/{self.max_same_n_retries}): {reason[:200]}",
            clear_failure=True,
        )
        self._backoff[attempt.id] = time.monotonic() + self.retry_backoff

    async def _refresh_policy_tools(self, run: Run, attempt: Attempt, stage_id: str) -> Attempt:
        """Re-copy the stage's declared allowlist onto the attempt as it is admitted.

        `policy.tools` is a snapshot taken when the attempt was created and the
        dispatcher re-reads it before every call, so a workflow edit that adds
        a tool never reached an attempt already in the ledger — nor its
        retries, which `_consume_attempt` builds from the old list. After #228
        added `ci.status` to the fix stage, every attempt queued before that
        deploy kept being told by its own prompt to check CI and then denied
        the call (`denied: ci.status not in policy`). Only the allowlist is
        refreshed: paused/interactive/limits/egress on the row survive, and a
        stage that declares nothing leaves the policy alone.
        """
        stage = self.workflow_for(run).stage(stage_id)
        pod = stage.pod if stage else None
        declared = list(pod.tools) if pod and pod.tools else []
        if not declared or declared == list(attempt.policy.tools):
            return attempt
        refreshed = await self.store.set_policy(
            attempt.id, attempt.policy.model_copy(update={"tools": declared}), by="fleet:admit"
        )
        log.info("attempt %s: tool allowlist refreshed from workflow %s at admission", attempt.id, run.workflow)
        return attempt.model_copy(update={"policy": refreshed})

    async def _recover_stranded_admissions(self) -> None:
        """Re-queue attempts left `admitted` with no lease.

        `admitted` is written a line before the lease is taken. A daemon that
        dies in that window leaves a row no sweep can see: `list_expired_leases`
        only looks at rows that *have* a lease, and admission only looks at
        `queued`. The attempt would sit there for good — an infrastructure
        failure that reads, from every dashboard, like a run nobody got to.
        """
        for attempt in await self.store.list_attempts([State.ADMITTED]):
            if attempt.id in self._tasks or attempt.lease_expires is not None:
                continue
            superseded = await self.lease._superseded_by(attempt)
            if superseded is not None:
                # Same rule as `expire_stale` (#109): a run that has moved on
                # does not get its ghost admitted back to life. Re-queueing
                # this row is what starts the two-pods-on-one-branch flap.
                log.warning("attempt %s was admitted without a lease but is superseded; interrupting", attempt.id)
                await self.store.update_attempt_state(
                    attempt.id,
                    State.PARKED,
                    outcome=Outcome.INTERRUPTED,
                    reason=f"admitted without a lease; superseded by attempt {superseded.n}; not re-queued",
                )
                await self.store.set_run_state(attempt.run_id, State.QUEUED, close=False)
                continue
            log.warning("attempt %s was admitted but never leased; re-queueing", attempt.id)
            await self.store.update_attempt_state(
                attempt.id, State.QUEUED, reason="admitted without a lease; re-queued", clear_failure=True
            )

    async def is_draining(self) -> bool:
        """Draining stops admission only; running attempts are left alone."""
        if self.draining:
            return True
        return bool(await self.store.kv_get("draining", False))

    async def select_model(self, attempt: Attempt, run: Run | None = None, *, reserve: int = 0) -> Any | None:
        """Pick the deployment this attempt runs on, and keep it across retries.

        `fleet.models` holds one row **per deployment** (`Qwen3.8-27B-FP8@a` on
        :8001, `@b` on :8002) sharing a logical group. A new attempt goes to the
        least-reserved deployment of its group, so two pods do not pile onto one
        vLLM; a retry of the same `n` keeps the deployment it was pinned to, as
        long as that deployment still probes ok — moving a continuing attempt to
        a different KV cache buys nothing and loses its warm prefix.
        """
        # A hand-queued run may name its own model (`fleet run --model`). The
        # deployment is still picked from that group's healthy rows, so an
        # override changes *which* model runs, never whether admission applies.
        #
        # An extract run's default is `models.extract` by way of the workflow's
        # own model-bearing stage — stated here as well as on the override the
        # submit path writes, so a run created by any other route still leases
        # the model its workflow declared rather than the fix pods' one.
        group = self._model_group(run)
        if attempt.model_name:
            pinned = await self.store.get_model(attempt.model_name)
            if (pinned is not None and await self._has_room(pinned, reserve) and await self._probe_ok(pinned)
                    and await self._urgent_headroom_available(pinned, reserve, run)):
                return pinned
            if pinned is not None:
                log.info("pinned deployment %s is unhealthy or full; re-spreading %s", pinned.name, attempt.id)
        return await self._pick_deployment(group, reserve, run=run)

    def _model_group(self, run: Run | None) -> str:
        default_group = self.cfg.models.ic
        if run is not None:
            wf = self.workflow_for(run)
            if self.is_extract(wf):
                default_group = self._extract_model_group(wf)
        return str((run.overrides.get("model") if run else None) or default_group)

    async def _model_unavailable_reason(self, run: Run, reserve: int) -> str:
        group = self._model_group(run)
        candidates = [model for model in await self.store.list_models() if in_model_group(model, group)]
        if not candidates:
            return f"no deployment configured: {group}"
        if all(self.cfg.model_plane.reserved_for_interactive(model) for model in candidates):
            return f"deployments reserved for interactive use: {group}"
        for model in candidates:
            if await self._has_room(model, reserve):
                if await self._probe_ok(model) and not await self._urgent_headroom_available(model, reserve, run):
                    return f"capacity reserved for urgent work: {group}"
                return f"no healthy deployment with capacity: {group}"
        return f"model KV capacity full: {group}"

    async def _pick_deployment(self, group: str, reserve: int = 0, *, run: Run | None = None) -> Any | None:
        """The least-reserved healthy deployment of a group **that has room**.

        The room check belongs here, not only in `_seats_available`. Selection
        used to return the least-reserved deployment and admission then refused
        it if its KV pool was full — giving up on the attempt for the tick
        instead of trying the deployment next to it. With two deployments of
        different sizes that plateaus early: on the live fleet both sat at two
        leases each, the smaller one (542K KV) was full, it kept winning the
        tie on name order, and six free slots on the larger one (1.58M) went
        unused. Skipping a full deployment here is what makes the fleet spill.
        """
        candidates = [m for m in await self.store.list_models() if in_model_group(m, group)]
        if not candidates:
            return None
        reserved = await self.store.kv_reserved()
        candidates.sort(key=lambda m: (reserved.get(m.name, 0), m.name))
        full: list[str] = []
        for model in candidates:
            if not await self._has_room(model, reserve):
                full.append(model.name)
                continue
            if await self._probe_ok(model) and await self._urgent_headroom_available(model, reserve, run):
                return model
        if full:
            log.debug("no room on %s for %s tokens", ", ".join(full), reserve)
        return None

    async def _has_room(self, model: Any, reserve: int) -> bool:
        """Does this deployment's KV pool have `reserve` tokens free?"""
        if self.cfg.model_plane.reserved_for_interactive(model):
            return False
        if not reserve:
            return True
        pool = self.cfg.model_plane.pool_for(model)
        if not pool:
            return True
        name = getattr(model, "name", model)
        used = (await self.store.kv_reserved(name)).get(name, 0)
        return used + reserve <= pool

    async def _probe_ok(self, model: Any) -> bool:
        """The cached probe from `admit`; a probe we cannot run is a `no`."""
        try:
            return await probe_ok_cached(self.store, self.cfg, model)
        except Exception as exc:  # noqa: BLE001 - withhold on uncertainty
            log.warning("probe lookup failed for %s: %s", model.name, exc)
            return False

    def reservation(self, stage: str = "fix") -> int:
        """KV tokens one lease reserves: the pod **and** its subagents (spec §8).

        One job is not one sequence — a real dsh run fanned out seven subagents
        at once, so the reservation is `ctx_reserve × (1 + subagent_headroom)`.
        """
        return self.cfg.model_plane.reserve_for(stage) * (1 + self.cfg.model_plane.subagent_headroom)

    def seats(self) -> int:
        """Sequence slots one lease occupies on the model plane."""
        return 1 + self.cfg.model_plane.subagent_headroom * (2 if self.cfg.credits.enabled else 1)

    async def _seats_available(self, model: Any, reserve: int) -> bool:
        """Check sequence slots and the deployment's KV pool, with subagent headroom.

        Takes the `ModelRef`, not its name: the pool is looked up per deployment
        and falls back to the group, and passing a bare name is how the check
        silently resolved to "no pool declared" for every `…@a` row.
        """
        if self.cfg.model_plane.reserved_for_interactive(model):
            return False
        model_name = getattr(model, "name", model)
        leased = await self.store.leased_attempts()
        seats = self.seats()
        if self.cfg.model_plane.max_seqs and (len(leased) + 1) * seats > self.cfg.model_plane.max_seqs:
            log.info("max_seqs reached (%s leases × %s seats)", len(leased), seats)
            return False
        pool = self.cfg.model_plane.pool_for(model)
        if pool:
            reserved = (await self.store.kv_reserved(model_name)).get(model_name, 0)
            if reserved + reserve > pool:
                log.info("KV pool full for %s: %s + %s > %s", model_name, reserved, reserve, pool)
                return False
        return True

    def _lookups(self, run: Run) -> Lookups:
        """The Gitea lookups admission depends on: the issue's labels and the
        open-PR check (spec §3.5).

        The open-PR lookup answers whether the agent already has an open PR on
        this run's branch — the branch the fix lands on — because that *is* the
        agent's open PR for the issue. `admit` only consults it for a fresh
        attempt; a continuing one (same branch) owns that PR by definition.
        """

        async def labels(repo: str, issue: int) -> list[str]:
            return list((await self._get_issue(repo, issue)).labels)

        async def open_pr(repo: str, issue: int) -> bool:
            pr = await self.gitea.get_pr_for_branch(repo, branch_name(run))
            return pr is not None

        return Lookups(labels=labels, open_pr=open_pr)

    # ----------------------------------------------------------- 4. questions

    async def expire_questions(self, report: TickReport | None = None) -> int:
        """Apply `questions.fallback` to anything past its TTL."""
        report = report or TickReport()
        now = datetime.now(UTC)
        fallback = self.cfg.questions.fallback
        report.questions_archived += await self.store.archive_stale_questions()
        expired = 0
        for q in await self.store.list_open_questions():
            age = (now - q.ts).total_seconds()
            if age < q.ttl_s:
                continue
            try:
                await self.store.answer_question(q.qid, "(expired)", by=TTL_ANSWER_BY)
            except (AlreadyAnswered, QuestionArchived):
                # A human answered between `list_open_questions` and here. Their
                # answer stands; the expiry has nothing left to do, and raising
                # out of a tick would take the rest of the loop with it
                # (cornerstone/fleet#109).
                continue
            expired += 1
            if not q.attempt_id:
                continue
            attempt = await self.store.get_attempt(q.attempt_id)
            if attempt is None or attempt.state in (State.PARKED, State.DECLINED, State.DONE, State.ESCALATED):
                continue
            state = State.DECLINED if fallback == "decline" else State.PARKED
            await self.store.update_attempt_state(
                attempt.id, state, reason=f"question {q.qid} unanswered after {q.ttl_s}s ({fallback})"
            )
        report.questions_expired += expired
        return expired

    # ------------------------------------------------------- 5. attempt driving

    async def _drive_actions(self, run: Run, attempt: Attempt) -> None:
        """Native actions consume a lease, but no model or code-editing pod."""
        task = asyncio.create_task(self.advance(run, attempt, after="triage"))
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=self.lease.heartbeat_interval_s)
                if done:
                    task.result()
                    current = await self.store.get_attempt(attempt.id)
                    if current and current.state == State.RUNNING:
                        await self.store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)
                    return
                if await self.lease.heartbeat(attempt.id) is None:
                    raise LeaseLost(f"native action lease lost for {attempt.id}")
        except asyncio.CancelledError:
            current = await self.store.get_attempt(attempt.id)
            if current and current.state not in TERMINAL_STATES:
                await self.store.update_attempt_state(attempt.id, State.QUEUED, reason="native action interrupted")
            raise
        except Exception as exc:
            await self._attempt_error(run, attempt, exc)
        finally:
            if not task.done():
                task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
            await self.lease.release(attempt.id, reason="native action ended")
            self._tasks.pop(attempt.id, None)

    async def _drive(self, run: Run, attempt: Attempt, model: Any) -> None:
        """Run one attempt under the sentinel and apply its result."""
        sentinel = self.sentinel_factory()
        sentinel.shutting_down = self._shutting_down
        self._sentinels[attempt.id] = sentinel
        wf = self.workflow_for(run)
        extract = self.is_extract(wf)
        harness = self.extract_harness_factory(run, attempt, wf) if extract else self.harness_factory(attempt)
        route = await self.store.get_route(run.repo, run.issue) if run.issue is not None else None
        fix_stage = wf.stage("fix")
        hold_comment, hold_source = await self._hold_comment(run)
        try:
            result = await sentinel.run_attempt(
                run,
                attempt,
                model=model,
                harness=harness,
                route=route,
                hold_comment=hold_comment,
                hold_source=hold_source,
                prompt_path=(
                    Path(__file__).resolve().parents[2] / "prompts/advisor.md"
                    if run.workflow == "__advisor__"
                    else wf.resolve_prompt(fix_stage)
                    if fix_stage
                    else None
                ),
                read_only=extract or run.workflow == "__advisor__",
                deliverable=(fix_stage.deliverable if fix_stage else None) or wf.any_deliverable(),
                pod=fix_stage.pod if fix_stage else None,
                budget=wf.pod_budget,
            )
        except asyncio.CancelledError:
            if attempt.id in self._ejecting:
                # An operator ejected this attempt: `eject` owns the row now.
                self._tasks.pop(attempt.id, None)
                self._sentinels.pop(attempt.id, None)
                return
            log.info("attempt %s cancelled; driver stopped", attempt.id)
            raise
        except Exception as exc:  # noqa: BLE001 - the sentinel already guards, this is the last net
            log.exception("sentinel blew up on %s", attempt.id)
            result = SentinelResult(
                attempt_id=attempt.id,
                outcome=Outcome.ERROR,
                failure_class=FailureClass.HARNESS,
                reason=f"sentinel error: {exc}"[:500],
                error_text=f"{type(exc).__name__}: {exc}",
                branch=attempt.branch,
            )
        if extract:
            result = self._classify_extract_result(result)
        try:
            if run.workflow == "__advisor__":
                await finish_advice(self, run, attempt, result, sentinel)
            else:
                await self.post_harness(run, attempt, result, sentinel)
        finally:
            self._tasks.pop(attempt.id, None)
            self._sentinels.pop(attempt.id, None)

    @staticmethod
    def _classify_extract_result(result: SentinelResult) -> SentinelResult:
        """Re-read a runner pod's ending as the task's, not the runner's (#222).

        `classify` was written for an agent harness, where a non-zero exit means
        *dsh* fell over — the runner's ground being wrong, which never consumes
        an attempt and is retried in place. For a runner pod the process **is**
        the task: an entrypoint that raises has failed the extraction, and
        retrying it three times at the same `n` buys the same traceback three
        times. The same applies to the "exited 0 and wrote no facts.json" case,
        which classify sees as an ending with no failure at all and the loop
        would otherwise resolve through the *questions* fallback.
        """
        if result.failure_class is FailureClass.HARNESS or (
            result.failure_class is None and result.outcome is Outcome.ERROR
        ):
            result.failure_class = FailureClass.TASK
            # `failure_reason` writes a deliberately terse classifier verdict for
            # a non-consuming class (`runner rc=3`) so the fingerprint guard has
            # something stable to hash. A consuming class keeps the account of
            # what went wrong instead — and for a runner pod that account is the
            # harness's summary, which names the stage and its entrypoint.
            result.reason = (result.summary or result.reason or "the entrypoint produced no artifact")[:500]
        return result

    async def post_harness(
        self, run: Run, attempt: Attempt, result: SentinelResult, sentinel: Sentinel | None = None
    ) -> None:
        """Classify the ending and move the attempt (spec §3 + §9.5)."""
        # Tools such as flow.eject can finish the attempt before the harness
        # exits. Its released lease may then look like an infrastructure failure
        # to the heartbeat; that late result must not resurrect completed work.
        current = await self.store.get_attempt(attempt.id)
        if current is not None and current.state in TERMINAL_STATES:
            log.info("keeping terminal outcome for %s (%s)", attempt.id, current.state)
            await self._release(attempt, sentinel, pushed=result.pushed)
            return
        if run.issue is not None:
            try:
                if await self._finish_closed_issue(run, attempt):
                    await self._release(attempt, sentinel, pushed=result.pushed)
                    return
            except Exception as exc:
                log.warning("could not verify issue state after %s: %s", attempt.id, exc)
        if result.interrupted:
            # fleet stopped this pod (drain, shutdown, pause, SIGTERM). It is
            # not a failure of anything, so it is written to the ledger without
            # a fingerprint, it never parks, and it does not count against the
            # same-`n` retry cap — ten pods stopped by one `systemctl restart`
            # must not read as one bug seen ten times.
            await self.store.add_event(
                attempt.id,
                EventKind.FAILURE,
                {
                    "attempt": attempt.id,
                    "run": run.id,
                    "failure_class": str(result.failure_class or FailureClass.INFRA),
                    "reason": result.reason,
                    "interrupted": True,
                    "fingerprint": "",
                },
            )
            await self.store.update_attempt_state(
                attempt.id, State.QUEUED, reason=result.reason or "interrupted", clear_failure=True
            )
            await self._release(attempt, sentinel, pushed=False)
            return

        if result.failure_class is not None:
            fp = result.fingerprint()
            await self.store.add_event(
                attempt.id,
                EventKind.FAILURE,
                {
                    "attempt": attempt.id,
                    "run": run.id,
                    "failure_class": str(result.failure_class),
                    "reason": result.reason,
                    "fingerprint": fp,
                },
            )
            # Only the classes that *consume* an attempt are parked by a repeat.
            # `infra`/`harness` retry the same `n` and are bounded by
            # `max_same_n_retries`; parking them on a second sighting punished
            # the attempt for a directory race or a dsh that would not boot —
            # one storm of empty-texted failures parked 100 attempts that had
            # never reached a model.
            if result.failure_class not in NON_CONSUMING_FAILURES and await self._seen_fingerprint_before(
                run.id, attempt.id, fp
            ):
                await self._park(
                    run, attempt, f"same failure twice (fingerprint {fp}): {result.reason}", result.failure_class
                )
                await self._release(attempt, sentinel, pushed=False)
                return

        if result.outcome is Outcome.DECLINED:
            await self.store.update_attempt_state(
                attempt.id, State.DECLINED, outcome=Outcome.DECLINED, reason=result.reason or "declined"
            )
            retired = False
            declined = await self.store.get_attempt(attempt.id)
            if declined is not None:
                try:
                    retired = await self._retire_declined_issue(run, declined)
                except Exception as exc:  # noqa: BLE001 - the decline stands; the label sweep retries
                    log.warning("could not retire declined %s#%s: %s", run.repo, run.issue, exc)
            if not retired:
                await self._comment(run, f"Declined: {result.reason or 'no reason given'}")
            await self._release(attempt, sentinel, pushed=False)
            return

        if result.outcome is Outcome.REJECTED:
            await self._escalate_reject(run, attempt, result.reason or "rejected")
            await self._release(attempt, sentinel, pushed=False)
            return

        if result.failure_class is not None and await self._terminal_partial_reported(attempt.id):
            # Publication ends the automatic report run. Same-n retries cannot
            # update its frozen table (#377); consuming failures such as budget
            # exhaustion would instead buy a whole new suite (#386). Preserve
            # the partial result and failure class, leaving replay explicit.
            await self._park(
                run,
                attempt,
                f"partial report already posted; automatic retries stopped: {result.reason}",
                result.failure_class,
                label=NEEDS_HUMAN_LABEL,
                outcome=Outcome.PARTIAL,
            )
            await self._release(attempt, sentinel, pushed=False)
            return

        if result.failure_class in NON_CONSUMING_FAILURES:
            # Our failure, not the task's: same `n`, after a backoff — but a
            # bounded number of times. A class that never consumes an attempt
            # is an infinite loop the moment it is handed out by mistake.
            retries = await self._same_n_retries(attempt.id)
            if retries >= self.max_same_n_retries:
                await self._park(
                    run,
                    attempt,
                    f"{result.failure_class} retries exhausted ({retries} at attempt {attempt.n}): {result.reason}",
                    result.failure_class,
                )
                await self._release(attempt, sentinel, pushed=False)
                return
            await self.store.add_event(
                attempt.id,
                RETRY_EVENT,
                {
                    "attempt": attempt.id,
                    "run": run.id,
                    "n": attempt.n,
                    "retry": retries + 1,
                    "of": self.max_same_n_retries,
                    "failure_class": str(result.failure_class),
                    "reason": result.reason,
                },
            )
            await self.store.update_attempt_state(
                attempt.id,
                State.QUEUED,
                reason=f"{result.failure_class} failure; retrying attempt {attempt.n} "
                f"({retries + 1}/{self.max_same_n_retries}): {result.reason}",
                clear_failure=True,
            )
            self._backoff[attempt.id] = time.monotonic() + self.retry_backoff
            await self._release(attempt, sentinel, pushed=False)
            return

        if result.failure_class is not None:
            await self._consume_attempt(run, attempt, result.reason, result.failure_class)
            await self._release(attempt, sentinel, pushed=False)
            return

        if result.outcome in (Outcome.DONE, Outcome.PARTIAL):
            await self._verify_and_push(run, attempt, result, sentinel)
            return

        # `error` with no failure class: a question that timed out, or an
        # outcome we have no rule for. Apply the questions fallback.
        state = State.DECLINED if self.cfg.questions.fallback == "decline" else State.PARKED
        await self.store.update_attempt_state(attempt.id, state, reason=result.reason or "unresolved")
        await self._release(attempt, sentinel, pushed=False)

    async def _verify_and_push(
        self, run: Run, attempt: Attempt, result: SentinelResult, sentinel: Sentinel | None
    ) -> None:
        """The stages declared after the driven one (spec §8b): verify → push → ci → …

        For a code workflow the driven stage is `fix`. For an extract workflow
        it is the last stage with an `entry` — the pod ran every entry stage in
        one go, so what is left to walk is `validate` and `deliver` (#222).
        """
        wf = self.workflow_for(run)
        after = (wf.last_entry_stage_id() or "fix") if self.is_extract(wf) else "fix"
        await self.store.update_attempt_state(attempt.id, State.VERIFYING, outcome=result.outcome)
        await self.advance(run, attempt, after=after, result=result, sentinel=sentinel)

    # --------------------------------------------------------- the stage engine

    def workflow_for(self, run: Run) -> WorkflowSpec:
        """The declared workflow for a run; a built-in W1 shape when none is loaded."""
        wf = self.workflows.get(run.workflow)
        return task_workflow(wf if wf is not None else fallback_workflow(run.workflow or "bugfix"), run)

    async def advance(
        self,
        run: Run,
        attempt: Attempt,
        *,
        after: str,
        result: SentinelResult | None = None,
        sentinel: Sentinel | None = None,
    ) -> None:
        """Walk the workflow's declared stages after `after` until one waits or ends.

        The loop is generic over the stage list: a workflow without a `smoke`
        stage never smokes, one that ends at `review` never merges. Stages the
        loop has no handler for are skipped with a log line rather than being
        fatal — an unknown stage in a template must not wedge a run.
        """
        wf = self.workflow_for(run)
        current = attempt
        # Set by a `run:` stage that failed while a recovery stage is declared
        # below it (§5.5). It is local to one `advance` on purpose: "the
        # previous stage failed" is a statement about this walk through the
        # list, not a durable property of the attempt.
        failed_detail: str | None = None
        for stage in wf.stages_after(after):
            if stage.when == "previous_failed" and failed_detail is None:
                continue
            if stage.when == "all_ok" and failed_detail is not None:
                log.info("workflow %s: stage %r skipped — an earlier stage failed", wf.name, stage.id)
                continue
            handler = (
                self._stage_run
                if wf.executor == "actions" and stage.run
                else getattr(self, f"_stage_{_handler_suffix(stage.id)}", None)
            )
            if handler is None and stage.run:
                # A stage the loop has no named handler for but which declares
                # `run:` is a host-side action (§5.5): `validate.http`,
                # `release.rollback`, anything a release workflow needs. One
                # generic handler resolves it through `fleet.actions.ACTIONS`,
                # so adding one is registering a coroutine, not editing the loop.
                handler = self._stage_run
            if handler is None:
                log.info("workflow %s: no handler for stage %r; skipped", wf.name, stage.id)
                continue
            try:
                keep_going = await handler(run, current, stage, result, sentinel)
            except Exception as exc:  # noqa: BLE001 - a stage handler must not abort the tick (#109)
                log.exception("stage %s raised for attempt %s", stage.id, attempt.id)
                await self._attempt_error(run, attempt, exc)
                return
            refreshed = await self.store.get_attempt(current.id)
            if refreshed is not None:
                current = refreshed
            if wf.executor == "actions" and current.state == State.QUEUED:
                return
            if current.state in TERMINAL_STATES:
                return
            if keep_going:
                continue
            if stage.run and wf.has_stage_when("previous_failed", after=stage.id):
                # A recovery stage is declared below this one, so a failure
                # here is not the end of the walk — it is the thing that
                # summons it. `_stage_run` left the park to that stage.
                failed_detail = self._action_failures.pop(current.id, None) or f"{stage.id} failed"
                continue
            return

    async def _stage_accept(self, run, attempt, stage, result, sentinel) -> bool:
        return await accept_task(self, run, attempt, stage)

    async def _stage_verify(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        route = await self.store.get_route(run.repo, run.issue)
        ok, why = await self.verify_gates(
            attempt, result, route, stage=stage, deliverable=self.deliverable_for(run.workflow)
        )
        if ok:
            await self._record_review_evidence(run, attempt, [], "")
            return True
        gaps = evidence_gaps(why)
        pr = await self._open_pr_for_attempt(run, attempt) if gaps else None
        if pr is not None:
            # A pushed branch with an open PR is work the world can already see.
            # Parking it here is how 30 of 31 runs on CT 100 ended on the
            # night of 2026-09-10: the pod ran `tests.run`/`build.run` and then
            # committed again, so the evidence no longer bound to the final
            # tree, and the review stage — the whole point of the loop — never
            # ran (#241). The gaps are recorded and carried into the critic's
            # context instead; the merge gate still refuses to land a PR whose
            # evidence is not bound to its head, so nothing unproven merges.
            await self.store.add_event(
                attempt.id,
                EventKind.VERIFY,
                {
                    "attempt": attempt.id,
                    "run": run.id,
                    "pr": pr.number,
                    "gaps": gaps,
                    "reason": why,
                    "outcome": "to-review",
                },
            )
            log.info("verify gaps on %s (%s); PR #%s goes to review anyway", attempt.id, why, pr.number)
            return True
        await self._consume_attempt(run, attempt, f"verify failed: {why}", None)
        await self._release(attempt, sentinel, pushed=False)
        return False

    async def _record_review_evidence(
        self, run: Run, attempt: Attempt, gaps: list[str], reason: str, *, verified: bool | None = None
    ) -> None:
        """Replace historical gap context with the current verification result."""
        payload = {
            "attempt": attempt.id,
            "run": run.id,
            "gaps": gaps,
            "reason": reason,
            "outcome": "to-review" if gaps else ("unavailable" if verified is False else "passed"),
        }
        latest = await self.store.list_events(attempt.id, kind=EventKind.VERIFY, limit=1)
        if not latest or latest[0].payload != payload:
            await self.store.add_event(attempt.id, EventKind.VERIFY, payload)

    async def _open_pr_for_attempt(self, run: Run, attempt: Attempt) -> Any:
        """The open, unmerged PR for this attempt's branch, or None.

        An open PR is itself the proof the branch is ahead of its base: Gitea
        will not open one for a branch with no commits over the base. Gitea
        being unreachable answers None — an unverifiable PR is not one.
        """
        if not attempt.branch:
            return None
        try:
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
        except Exception as exc:  # noqa: BLE001 - a provider outage is not a review path
            log.warning("could not read the PR for %s: %s", attempt.branch, exc)
            return None
        if pr is None or pr.merged or pr.state != "open":
            return None
        return pr

    async def _stage_push(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        if result is None:
            return True
        try:
            if sentinel is not None and not result.pushed:
                await sentinel.publish(result)
            pr = await self._open_pr(run, attempt, result)
        except Exception as exc:  # noqa: BLE001 - a failed push is infrastructure, not the task
            await self.store.update_attempt_state(
                attempt.id,
                State.QUEUED,
                failure_class=FailureClass.INFRA,
                reason=f"push/PR failed: {exc}"[:500],
            )
            self._backoff[attempt.id] = time.monotonic() + self.retry_backoff
            await self._release(attempt, sentinel, pushed=False)
            return False
        await self.store.update_attempt_state(
            attempt.id, State.PUSHED, reason=f"pushed {result.head_sha or ''} as PR #{pr.number}"
        )
        # A repo with a `smoke_cmd` runs it in **this** workspace after the
        # merge (#15) — so the workspace survives the `pushed=True` cleanup
        # that drops every other author tree now. `_stage_smoke` drops it once
        # the command has run; the sweep may take it first once the attempt is
        # held (#419), in which case `staging_smoke` reads the branch back.
        protect: list[Path] = []
        if self.cfg.smoke_cmd_for(run.repo) and sentinel is not None and sentinel.workspace is not None:
            protect.append(sentinel.workspace.path)
        await self._release(attempt, sentinel, pushed=True, protect=protect)
        return True

    async def _stage_ci(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        await self.store.update_attempt_state(attempt.id, State.CI_WAIT, reason="waiting for CI")
        return False  # the next tick polls

    async def _stage_review(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        await self.store.update_attempt_state(attempt.id, State.REVIEW, reason="awaiting the critic")
        return False  # `review()` runs the critic pod

    async def _stage_adversarial_review(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        """The second, hostile review of a risky change (#199).

        A no-op for every route the risk rules do not select, which is nearly
        all of them: the stage is declared in every workflow and costs a config
        lookup on the ordinary path. When it does select a route, it runs a pod
        on the adversary brief and its verdict gates the merge like the
        critic's — with one extra rule, `requires_data`: a class that rewrites
        production identifiers may not be approved by a pod that could not
        count the cohort on real data, so that approval is recorded as advisory
        and the route becomes a human's to merge (#199.4).
        """
        route = await self.store.get_route(run.repo, run.issue)
        trigger = await self.adversary_trigger(run, attempt, route)
        if trigger is None:
            return True
        return await self.run_adversary(run, attempt, stage, trigger, route)

    async def adversary_trigger(
        self, run: Run, attempt: Attempt, route: Route | None = None
    ) -> AdversaryTrigger | None:
        """Why this attempt needs an adversarial re-review, or None (#199.1, #342).

        Two rules, risk first because it is free: a route carrying one of
        `ADVERSARY_RISK` is in the class whatever it touched, and otherwise the
        paths the PR will actually change are matched against the repo's
        configured path classes with the fence matcher.

        The path source is the open PR's current merge diff, read through the
        validated Gitea helper (`pr_changed_files`): it is what lands, so an
        inherited risky change an earlier attempt committed still fires its
        class, while commits the branch absorbed from master do not. A
        resumed or imported PR has no commit events on the run at all, and for
        that shape the diff is the only path source there is. The run's commit
        events are the fallback only when the open-PR lookup *confirmed* no
        PR — a lookup that fails is an unknown, not an absence, so it fails
        closed like an unreadable diff. Claim overlap keeps reading the run's
        writes, because that check is about this run's writes. A PR whose
        diff cannot be read stays fail-closed as `unverified-paths`: a lookup
        failure is not an empty diff, and an advisory cannot ride one into a
        merge.
        """
        selected = None
        for label in route.risk if route else []:
            name = matches_risk(label, ADVERSARY_RISK)
            if name:
                selected = AdversaryTrigger(kind="risk", name=name, detail=f"route risk {label!r}")
                break
        classes = self.cfg.risk_paths_for(run.repo)
        if not classes:
            return selected
        paths, source = await self._adversary_paths(run, attempt)
        if paths is None:
            # A failed open-PR lookup or an unreadable diff: the paths are
            # unknown, and unknown fails closed (the strictest data
            # requirement), never to "nothing changed".
            return AdversaryTrigger(
                kind="path",
                name="unverified-paths",
                detail="changed paths unavailable",
                requires_data=any(c.requires_data for c in classes.values()),
            )
        # A generic risk label cannot erase a stricter path's data requirement.
        for class_name, spec in sorted(classes.items(), key=lambda item: not item[1].requires_data):
            hits = [(path, hit) for path in paths for hit in [fence_hit(path, spec.paths)] if hit]
            if hits:
                shown = ", ".join(f"{path} ({pattern})" for path, pattern in hits[:3])
                return AdversaryTrigger(
                    kind="path", name=class_name, detail=f"{shown} [{source}]", requires_data=spec.requires_data
                )
        return selected

    async def _adversary_paths(self, run: Run, attempt: Attempt) -> tuple[list[str] | None, str]:
        """The paths the adversary path rules classify, and where they came from.

        Returns ``(paths, source)``. `paths` is None when no authoritative
        source is available and the caller must fail closed as
        `unverified-paths`; `source` names the authoritative read the trigger
        detail reports.

        The open PR is looked up without swallowing the error, because the
        two "no PR" answers are different things: a lookup that *succeeded*
        and found nothing is a confirmed absence, and for that shape the
        run's commit events are the only paths there are; a lookup that
        *failed* is an unknown, and an unknown cannot stand in for a clean
        absence — the classification fails closed instead. (The shared
        `_open_pr_for_attempt` keeps its older "an unverifiable PR is not
        one" semantics for its other callers, including the claim overlap
        check, which is about this run's writes, not the diff that lands.)
        """
        pr: Any | None = None
        if attempt.branch:
            try:
                pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
            except Exception as exc:  # noqa: BLE001 - a failed lookup is not a confirmed absence
                log.warning(
                    "could not read the PR for %s; the path classification fails closed: %s",
                    attempt.branch,
                    exc,
                )
                return None, ""
        if pr is not None and pr.state == "open" and not pr.merged:
            try:
                diff = await self.gitea.pr_changed_files(run.repo, pr.number)
            except Exception as exc:  # noqa: BLE001 - a failed read is not an empty diff
                log.warning(
                    "could not read the PR diff for %s (PR #%s): %s", attempt.branch, pr.number, exc
                )
                return None, ""
            return list(diff.files), f"PR #{pr.number} diff"
        return await self._attempt_changed_files(run, attempt), "run commit events"

    async def run_adversary(
        self,
        run: Run,
        attempt: Attempt,
        stage: Any,
        trigger: AdversaryTrigger,
        route: Route | None = None,
    ) -> bool:
        """Run the adversary pod and act on its verdict. True = carry on to merge."""
        wf = self.workflow_for(run)
        stage = stage or wf.stage(ADVERSARY_STAGE_ID) or fallback_workflow(wf.name).stage(ADVERSARY_STAGE_ID)
        pod = (stage.pod if stage else None) or PodSpec(read_only=True, tools=list(ADVERSARY_TOOLS))
        prompt = wf.resolve_prompt(stage) if stage else None
        prompt_id = prompt_version(prompt)
        model, harness_name, fell_back = await self.select_adversary_model(pod, run=run)

        if model is None:
            return await self._adversary_wait(run, attempt, stage, trigger, route, "no adversary model available")

        # Independence is measured against the *first critic*, not the author:
        # a second pass by the configuration that already approved this change
        # is one opinion counted twice.
        critic = await self._critic_verdict_event(attempt)
        critic_model = str((critic.payload.get("critic_model") if critic else "") or "")
        critic_prompt = str((critic.payload.get("critic_prompt") if critic else "") or "")
        independent = model.name != critic_model or prompt_id != critic_prompt

        self._review_heads.pop(attempt.id, None)
        outcome = await self._run_critic_pod(
            run, attempt, stage, pod, model, harness_name, prompt, workspace_suffix=".adversary"
        )
        if outcome.interrupted:
            return await self._adversary_wait(run, attempt, stage, trigger, route, outcome.reasons)
        verdict, reasons = outcome.verdict, outcome.reasons
        reviewed_sha = self._review_heads.pop(attempt.id, None)
        if verdict is None:
            verdict, reasons = Verdict.ADVISORY, reasons or "the adversary returned no verdict line"
        if verdict is Verdict.APPROVED and not independent:
            verdict = Verdict.ADVISORY
            reasons = (
                f"{reasons}\n\n_Recorded as advisory: the adversary ran the same configuration as the first "
                f"critic ({model.name}, prompt {prompt_id}), so it is not a second opinion._"
            ).strip()

        data_claim = parse_data_claim(reasons)
        if trigger.requires_data and verdict is Verdict.APPROVED and data_claim != "counted":
            verdict = Verdict.ADVISORY
            reasons = (
                f"{reasons}\n\n_Recorded as advisory: `{trigger.name}` rewrites production identifiers, so an "
                f"approval has to carry a counted real-data cohort. The adversary reported "
                f"`{data_claim or 'no DATA line'}`, so this merge is a human's (#199)._"
            ).strip()
            await self._make_route_human(run, route, trigger)

        return await self._record_adversary(
            run,
            attempt,
            verdict,
            reasons,
            trigger=trigger,
            route=route,
            independent=independent,
            model=model.name,
            prompt=prompt_id,
            fell_back=fell_back,
            data=data_claim,
            stage=stage,
            reviewed_sha=reviewed_sha,
        )

    async def _adversary_wait(self, run, attempt, stage, trigger, route, reason):
        waited = await self._review_clock_s(attempt.id, "adversary.waiting")
        if not self._shutting_down and waited is not None and waited >= self.cfg.review_routing.call_wall_s:
            return await self._record_adversary(
                run, attempt, Verdict.ADVISORY, reason, trigger=trigger, route=route, independent=False, stage=stage
            )
        await self.store.add_event(attempt.id, "adversary.waiting", {"reason": reason})
        return False

    async def _record_adversary(
        self,
        run: Run,
        attempt: Attempt,
        verdict: Verdict,
        reasons: str,
        *,
        trigger: AdversaryTrigger,
        route: Route | None,
        independent: bool,
        model: str | None = None,
        prompt: str | None = None,
        fell_back: bool = False,
        data: str | None = None,
        stage: Any | None = None,
        reviewed_sha: str | None = None,
    ) -> bool:
        """Write the adversary's verdict, comment it, and say whether merge may proceed."""
        await self.store.add_event(
            attempt.id,
            ADVERSARY_VERDICT_EVENT,
            {
                "attempt": attempt.id,
                "run": run.id,
                "verdict": str(verdict),
                # This is the next fix attempt's spec, not a display excerpt.
                "reason": reasons,
                "independent": independent,
                "adversary_model": model,
                "adversary_prompt": prompt,
                "fallback": fell_back,
                "trigger": trigger.describe(),
                "trigger_kind": trigger.kind,
                "trigger_name": trigger.name,
                "requires_data": trigger.requires_data,
                "data": data,
                "head_sha": reviewed_sha,
            },
        )
        await self._comment(
            run,
            "\n".join(
                [
                    f"Adversarial review: **{verdict}**"
                    + (f" — adversary `{model}` / `{prompt}`" if model else "")
                    + f" · triggered by {trigger.describe()}",
                    "",
                    reasons or "_no reasons given_",
                ]
            ),
        )
        action = (stage.verdicts if stage else {}).get(str(verdict)) or DEFAULT_VERDICT_ACTIONS[str(verdict)]
        if action == "merge":
            return True
        if action == "fix":
            await self._hold(run, attempt, reasons, stage, kind=ADVERSARY_VERDICT_EVENT)
            return False
        await self._park(run, attempt, f"adversarial review advisory: {reasons[:200]}", None, label=ADVISORY_LABEL)
        return False

    async def _make_route_human(self, run: Run, route: Route | None, trigger: AdversaryTrigger) -> None:
        """Hand this issue's route to a human (#199.4): no later pass may merge it either.

        The advisory verdict already stops *this* merge. The owner flip is what
        stops the next attempt from walking the same path with the same blind
        spot: the change class is one where an uncounted rewrite is the known
        failure, and nothing the pod can reach will make it countable.
        """
        if route is None or route.owner == "human":
            return
        with contextlib.suppress(Exception):
            await self.store.upsert_route(
                route.model_copy(
                    update={
                        "owner": "human",
                        "decided_by": f"adversarial-review:{trigger.name}:no-real-data",
                    }
                )
            )
        log.warning(
            "%s#%s handed to a human: %s needs a real-data cohort count the pod could not run",
            run.repo,
            run.issue,
            trigger.name,
        )

    async def _critic_verdict_event(self, attempt: Attempt) -> Any | None:
        events = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=1)
        return events[0] if events else None

    async def select_adversary_model(self, pod: PodSpec, *, run: Run | None = None) -> tuple[Any | None, str, bool]:
        """Use local review unless the operator explicitly configures another adversary."""
        if self.cfg.models.adversary:
            model = await self._pick_deployment(self.cfg.models.adversary, self.reservation("review"), run=run)
            if model is not None:
                return model, pod.harness or self.cfg.harness.review, False
        return await self.select_critic_model(pod.model_copy(update={"model": ""}), run=run)

    async def _stage_merge(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        # Crew pause/cancel and landing serialize at the final mutation boundary.
        async with self.store.crew_lock(await self.store.crew_root(run.id)):
            return await self._merge_locked(run, attempt, stage)

    async def _merge_locked(self, run: Run, attempt: Attempt, stage: Any) -> bool:
        blocker = await self._landing_blocker(run, attempt)
        if blocker:
            await self._park(run, attempt, f"merge withheld: {blocker}", None, label=ADVISORY_LABEL)
            return False
        # Two gates run before the requirement list, because neither of them is
        # a verdict on *this* attempt and neither may park it (#200).
        #
        #   base:red   — the base branch's last push run failed. Nothing merges
        #                into it until a base run is green again; the attempt
        #                waits in `review` with the reason on it, and `review()`
        #                re-drives the merge (no second critic, no second pod).
        #   up_to_date — the head does not contain the current base head, so
        #                what CI went green on is not what would land. The base
        #                is merged into the branch and the attempt re-enters
        #                `ci`; the merge is tried again when that is green.
        if await self._withhold_for_red_base(run, attempt):
            return False
        required = list(stage.requires) if stage is not None and stage.requires else list(DEFAULT_MERGE_REQUIRES)
        if "up_to_date" in required and not await self._ensure_up_to_date(run, attempt):
            return False
        ok, why = await self._head_is_reviewed(run, attempt)
        if ok:
            ok, why = await self.merge_requirements(run, attempt, stage)
        if not ok:
            await self._comment(run, f"Not merging: {why}.")
            await self._park(run, attempt, f"merge withheld: {why}", None, label=ADVISORY_LABEL)
            return False
        # Every Gitea call here has to be caught. `merge_pr` cannot return False
        # against the real client — `_check` raises on any non-2xx — so a 405
        # "not mergeable", a 409, or a 502 arrives as an exception. Uncaught, it
        # unwound through `_drive_critic`'s catch-all and left the attempt in
        # `review`, which the next tick re-reviewed: a fresh critic pod, a fresh
        # verdict event and a duplicate issue comment every tick, for as long as
        # Gitea stayed unhappy. Park instead: visible, and it spends nothing.
        try:
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
            verdicts = await self.store.list_events(attempt.id, kind=EventKind.VERDICT, limit=1)
            approved_sha = verdicts[0].payload.get("head_sha") if verdicts else None
            blocker = await self._landing_blocker(run, attempt)
            if blocker or not approved_sha or pr is None or approved_sha != pr.head_sha:
                await self._park(
                    run,
                    attempt,
                    f"merge withheld: {blocker or 'reviewed PR head changed'}",
                    None,
                    label=ADVISORY_LABEL,
                )
                return False
        except Exception as exc:  # noqa: BLE001 - cannot even read the PR: do not claim a merge
            log.warning("merge preflight for %s failed: %s", attempt.id, exc)
            await self._comment(run, f"Not merging: Gitea refused the merge ({exc}).")
            await self._park(run, attempt, f"merge failed: {exc}"[:500], None, label=ADVISORY_LABEL)
            return False
        merger = self._merger_client()
        try:
            merged = await merger.merge_pr(run.repo, pr.number, style="squash", expected_head=approved_sha)
        except GiteaError as exc:
            # Branch protection speaks in 405s, and they mean different things.
            if "behind the base branch" in exc.message:
                return await self._rebase_for_merge(run, attempt, pr, exc, merger=merger)
            await self.store.add_event(
                attempt.id,
                EventKind.MERGE,
                {
                    "pr": pr.number,
                    "head_sha": pr.head_sha,
                    "merged": False,
                    "reason": exc.message,
                    "as": self.cfg.gitea.merger_login,
                },
            )
            # "Does not have enough approvals" is a standing condition, not a
            # blip: retrying it costs a critic pod per tick and changes nothing.
            # Park with the reason on the event so it is visible in the ledger.
            log.warning("merge of %s refused by Gitea: %s", attempt.id, exc)
            await self._comment(run, f"Not merging: Gitea refused the merge ({exc}).")
            await self._park(run, attempt, f"merge failed: {exc}"[:500], None, label=ADVISORY_LABEL)
            return False
        except Exception as exc:  # noqa: BLE001 - cannot confirm the merge: do not claim one
            log.warning("merge of %s failed: %s", attempt.id, exc)
            await self._comment(run, f"Not merging: Gitea refused the merge ({exc}).")
            await self._park(run, attempt, f"merge failed: {exc}"[:500], None, label=ADVISORY_LABEL)
            return False
        if not merged:
            await self._park(run, attempt, "merge refused by Gitea", None, label=ADVISORY_LABEL)
            return False
        await self.store.update_attempt_state(attempt.id, State.MERGED, reason=f"merged PR #{pr.number}")
        self._merged += 1
        # The fix landed: whatever earlier fleet PRs still sit open on this
        # issue (the #37 orphan — #124 landed while #37 stayed open) go now,
        # with a pointer to the PR that landed.
        await self._supersede_other_prs(run, pr)

        await self._watch_base_run(run, attempt, pr)
        return True

    def _merger_client(self) -> Any:
        """The Gitea client that lands PRs, speaking as the merger identity (#247).

        corner's master sets `enable_merge_whitelist`, and the fleet's default
        token belongs to the PR's *author*, which is not on the whitelist: the
        merge comes back 405 "User not allowed to merge PR". The merger is a
        third account, distinct from both the author and the reviewer. With no
        token provisioned this is the default client — correct for any repo
        without a merge whitelist — and it says so once, not once per tick.
        """
        global _MERGER_TOKEN_WARNED
        token = self.cfg.gitea.merger_token()
        if token:
            return self.gitea.with_token(token)
        if not _MERGER_TOKEN_WARNED:
            _MERGER_TOKEN_WARNED = True
            log.warning(
                "no merger token: merges will be refused by a merge whitelist (set %s to a token for %r)",
                self.cfg.gitea.merger_token_env,
                self.cfg.gitea.merger_login,
            )
        return self.gitea

    async def _rebase_for_merge(
        self, run: Run, attempt: Attempt, pr: Any, exc: GiteaError, *, merger: Any | None = None
    ) -> bool:
        """Rebase a PR whose head is behind base, and send it back to the CI wait.

        Protected branches require the head to be up to date, so every open PR
        goes stale the moment another one lands. Parking on that would need a
        human for what is a mechanical rebase. The rebase moves the head, which
        deliberately invalidates the existing approval: `_require_approved`
        binds the verdict to a sha, so the next pass re-reviews the rebased head
        and re-approves it before merging. That is the point — nothing lands on
        a head no critic read.
        """
        try:
            # The rebase is part of the landing, so it is the merger identity's
            # to do: the same whitelist that gates the merge can gate the push.
            await (merger or self._merger_client()).update_branch(run.repo, pr.number, style="rebase")
        except Exception as rebase_exc:  # noqa: BLE001 - a rebase we cannot do is a merge we cannot do
            if _rebase_is_conflict(rebase_exc):
                # A hunk Gitea will not auto-resolve is a *standing* wall, not a
                # blip: the conflict is against master's own commits, a pod
                # cannot write them (the fences), and the next attempt would
                # hit the same hunk and park the same way. Say so where a human
                # will see it, hand over the runbook, and park under the skip
                # label — the human's rebase + relabel is the re-open (#265).
                log.warning("rebase of %s conflicts: %s", attempt.id, rebase_exc)
                await self._comment(
                    run,
                    (
                        f"Not merging: the branch is behind master and Gitea's rebase CONFLICTS ({rebase_exc}). "
                        "A pod cannot resolve it: the conflict is against master's own commits, and the "
                        f"branch cannot be pushed over them. **Human rebase required** — as the merger, "
                        f"rebase `{attempt.branch}` onto master, keep the branch's own changes in the "
                        f"conflict, force-push, then remove the `{NEEDS_HUMAN_LABEL}` label to re-open the run."
                    ),
                )
                await self.store.add_event(
                    attempt.id,
                    EventKind.MERGE,
                    {
                        "pr": pr.number,
                        "head_sha": pr.head_sha,
                        "merged": False,
                        "rebase_conflict": True,
                        "reason": exc.message,
                        "rebase_error": str(rebase_exc),
                        "as": self.cfg.gitea.merger_login,
                    },
                )
                await self._park(
                    run,
                    attempt,
                    f"merge failed: {HUMAN_REBASE_MARKER}: {rebase_exc}"[:500],
                    None,
                    label=NEEDS_HUMAN_LABEL,
                )
                return False
            log.warning("rebase of %s failed: %s", attempt.id, rebase_exc)
            await self._comment(run, f"Not merging: the branch is behind master and the rebase failed ({rebase_exc}).")
            await self._park(run, attempt, f"merge failed: rebase: {rebase_exc}"[:500], None, label=ADVISORY_LABEL)
            return False
        await self.store.add_event(
            attempt.id,
            EventKind.MERGE,
            {
                "pr": pr.number,
                "head_sha": pr.head_sha,
                "merged": False,
                "rebased": True,
                "reason": exc.message,
                "as": self.cfg.gitea.merger_login,
            },
        )
        await self.store.update_attempt_state(
            attempt.id, State.CI_WAIT, reason=f"rebased PR #{pr.number} onto its base; waiting for CI on the new head"
        )
        return False

    async def _stage_smoke(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        runner = resolve_action(stage.run or "staging_smoke")
        if runner is None:
            log.info("no smoke runner named %r; skipping", stage.run)
            return True
        ok, detail = await runner(self, run, attempt, dict(stage.params))
        await self.store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "smoke", "ok": bool(ok), "detail": detail})
        # The run's tree did its job either way — the code is on master through
        # the merge — so the workspace goes now. For a `smoke_cmd` it was held
        # back from the push cleanup on purpose; for the no-op smoke it was
        # already dropped at the push, and this is the same no-op as before.
        workdir = Path(self.cfg.node.workdir) / attempt.id
        shutil.rmtree(workdir, ignore_errors=True)
        shutil.rmtree(workdir.with_name(f"{attempt.id}.dsh"), ignore_errors=True)
        if ok:
            return True
        await self._park(run, attempt, f"smoke failed: {detail}", None, label=HELD_LABEL)
        return False

    async def _stage_run(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        """Any stage with `run:` and no named handler: one host-side action (§5.5).

        The verdict is recorded as `evidence` under the stage id, so a release
        run's `validate.http` reads on the panel exactly like a smoke does, and
        `verify_gates` can require it by name. A failing action parks the run
        with `review:held` — the same treatment a failing smoke gets, because
        both mean "the thing fleet just did is not verified".
        """
        action = resolve_action(stage.run)
        if action is None:
            await self._park(run, attempt, f"unconfigured: unknown action {stage.run}", None, label=NEEDS_HUMAN_LABEL)
            return False
        if self.workflow_for(run).executor == "actions":
            if (
                (await self.store.get_policy(attempt.id)).paused
                or await self.is_draining()
                or (await self.store.kv_get("paused", False))
            ):
                await self.store.update_attempt_state(attempt.id, State.QUEUED, reason="native action paused")
                return False
            records = await self.store.list_events(attempt.id, kind=EventKind.EVIDENCE, limit=None)
            previous = next(
                (
                    e.payload
                    for e in records
                    if e.payload.get("action") == stage.run and e.payload.get("type") == stage.id
                ),
                None,
            )
            if previous is not None:
                if not previous.get("ok"):
                    self._action_failures[attempt.id] = str(previous.get("detail") or "previous action failed")
                return bool(previous.get("ok"))
            starts = await self.store.list_events(attempt.id, kind="action.start", limit=None)
            if any(e.payload.get("stage") == stage.id for e in starts):
                await self._park(
                    run,
                    attempt,
                    f"unconfigured: outcome of interrupted action {stage.id} is unknown",
                    None,
                    label=NEEDS_HUMAN_LABEL,
                )
                return False
            await self.store.add_event(attempt.id, "action.start", {"stage": stage.id, "action": stage.run})
        try:
            ok, detail = await action(self, run, attempt, dict(stage.params))
        except Exception as exc:  # noqa: BLE001 - an action that raised did not pass
            log.exception("stage %s (%s) raised", stage.id, stage.run)
            ok, detail = False, f"{type(exc).__name__}: {exc}"[:500]
        await self.store.add_event(
            attempt.id,
            EventKind.EVIDENCE,
            {"type": stage.id, "action": stage.run, "ok": bool(ok), "detail": str(detail)[:1000]},
        )
        if ok:
            return True
        if str(detail).startswith(UNCONFIGURED):
            await self._park(run, attempt, f"{stage.id} failed: {detail}", None, label=NEEDS_HUMAN_LABEL)
            return False
        self._action_failures[attempt.id] = f"{stage.id}: {detail}"[:500]
        if self.workflow_for(run).has_stage_when("previous_failed", after=stage.id):
            # The workflow declares a recovery stage below this one; `advance`
            # walks into it and that stage owns the park (§5.5 `release`).
            return False
        # `unconfigured: …` means the fleet is missing an env var or a relay.
        # No retry fixes that and it is not the target's fault, so it parks for
        # a human rather than as a held review.
        label = NEEDS_HUMAN_LABEL if str(detail).startswith(UNCONFIGURED) else HELD_LABEL
        await self._park(run, attempt, f"{stage.id} failed: {detail}", None, label=label)
        return False

    async def _stage_close(
        self, run: Run, attempt: Attempt, stage: Any, result: SentinelResult | None, sentinel: Sentinel | None
    ) -> bool:
        """The author posts the outcome and the issue closes (spec §8b `close`).

        The merge already happened and cannot be taken back, so this stage never
        retries and never reopens the run. What it must not do is *claim* an
        outcome it did not get: swallowing the close error and writing "merged
        and closed" left the issue open with a ledger that said otherwise, and
        nothing downstream ever looked again. A close we could not perform is
        recorded as exactly that, and escalated for a human to finish.
        """
        wf = self.workflow_for(run)
        merged = wf.stage("merge") is not None
        if not merged and result is not None and result.outcome is Outcome.PARTIAL:
            # A partial report is not the run's outcome: closing the issue would
            # claim a full run that never happened, and marking the attempt done
            # would say the same thing in the ledger (cornerstone/fleet#353).
            # The run parks and the issue stays open for a human or the next
            # run. Whether the table itself is on the issue is checked, not
            # assumed — the park must not claim a publish that failed.
            posted = False
            if run.issue is not None:
                from fleet.uitest_report import already_published  # noqa: PLC0415

                with contextlib.suppress(Exception):
                    posted = await already_published(self.gitea, run.repo, run.issue, run.id, attempt.id)
            if posted:
                partial_line = (
                    f"Partial report from the `{run.workflow}` workflow — "
                    "the run did not complete; the issue stays open."
                )
                park_reason = "partial report posted; the run did not complete, so the issue stays open"
            else:
                partial_line = (
                    f"Partial progress from the `{run.workflow}` workflow — "
                    "the report never posted; the run did not complete and the issue stays open."
                )
                park_reason = (
                    "partial progress found, but the report never posted; the run is incomplete, "
                    "so the issue stays open"
                )
            body = "\n".join(
                [
                    f"<!-- fleet:outcome run={run.id} -->",
                    partial_line,
                    "",
                    f"Run `{run.id}`, attempt {attempt.n} on `{self.node}`.",
                ]
            )
            with contextlib.suppress(Exception):
                await self.gitea.comment(run.repo, run.issue, body)
            await self._park(
                run,
                attempt,
                park_reason,
                None,
                label=NEEDS_HUMAN_LABEL,
                outcome=Outcome.PARTIAL,
            )
            await self._release(attempt, sentinel, pushed=False)
            return False
        pr = None
        if merged:
            with contextlib.suppress(Exception):
                pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
        if merged:
            merge_sha = str(getattr(pr, "merge_commit_sha", "") or "") if pr else ""
            landed = f" as `{merge_sha}` on `{pr.base_branch or DEFAULT_BASE_BRANCH}`" if pr and merge_sha else ""
            body = "\n".join(
                [
                    f"<!-- fleet:outcome run={run.id} -->",
                    f"Fixed on `{attempt.branch}` and merged{f' (PR #{pr.number})' if pr else ''}{landed}.",
                    "",
                    f"Run `{run.id}`, attempt {attempt.n}, reviewed by an independent critic before merge"
                    + (f"; evidence and review on {pr.html_url}." if pr and pr.html_url else "."),
                ]
            )
        else:
            # A report-shaped workflow (§3) has no push/ci/review/merge stages:
            # the deliverable is already on the issue, posted by the pod. Saying
            # "merged" here would be a claim about a branch that was never
            # published, which is the class of lie `_stage_close` exists to
            # avoid at the other end.
            body = "\n".join(
                [
                    f"<!-- fleet:outcome run={run.id} -->",
                    f"Reported by the `{run.workflow}` workflow.",
                    "",
                    f"Run `{run.id}`, attempt {attempt.n} on `{self.node}`.",
                ]
            )
        already_closed = False
        with contextlib.suppress(Exception):
            already_closed = (await self.gitea.get_issue(run.repo, run.issue)).state == "closed"
        if not already_closed:
            with contextlib.suppress(Exception):
                await self.gitea.comment(run.repo, run.issue, body)
        close_error: str | None = None
        try:
            if not already_closed:
                await self.gitea.close_issue(run.repo, run.issue)
        except Exception as exc:  # noqa: BLE001 - the merge stands; the claim must not
            close_error = f"{type(exc).__name__}: {exc}"[:400]
            log.error("merged %s#%s but could not close the issue: %s", run.repo, run.issue, close_error)
        if close_error is None and merged and not already_closed:
            await self.store.add_event(
                attempt.id,
                ISSUE_CLOSED_EVENT,
                {"repo": run.repo, "issue": run.issue, "pr": pr.number if pr else None, "landed_by": "fleet"},
            )

        if not merged:
            # Nothing released this attempt's workspace or lease: that normally
            # happens at `push`, and this workflow has no push stage.
            await self._release(attempt, sentinel, pushed=False)

        if close_error is None:
            await self.store.update_attempt_state(
                attempt.id,
                State.DONE,
                outcome=Outcome.DONE,
                reason="merged and closed" if merged else "reported and closed",
            )
            return False

        await self.store.add_event(
            attempt.id,
            EventKind.FAILURE,
            {
                "attempt": attempt.id,
                "run": run.id,
                "failure_class": str(FailureClass.INFRA),
                "stage": "close",
                "reason": f"merged, but closing {run.repo}#{run.issue} failed: {close_error}",
            },
        )
        await self.store.update_attempt_state(
            attempt.id,
            State.ESCALATED,
            outcome=Outcome.DONE,
            reason=(
                f"merged, but the issue is still open: {close_error}"
                if merged
                else f"reported, but the issue is still open: {close_error}"
            ),
        )
        await self.notifier.alert(
            f"{run.repo}#{run.issue} was merged but could not be closed: {close_error}",
            title="fleet: close failed",
        )
        return False

    async def verify_gates(
        self,
        attempt: Attempt,
        result: SentinelResult | None,
        route: Route | None,
        stage: Any | None = None,
        deliverable: str | None = None,
        run: Run | None = None,
        *,
        workspace: Path | None = None,
        workspace_base: str = "master",
    ) -> tuple[bool, str]:
        """Every required piece of evidence recorded, and something to show for it.

        The requirement is the union of the route's `required_evidence` (what
        this change class must carry) and the workflow stage's `gates` (what
        this workflow always checks).

        `deliverable: report` (§3) drops exactly one rule: the commit count. A
        recap that wrote no code has not failed — what it must show instead is
        the `report-posted` evidence, which `change_classes.report` requires, so
        the evidence check below is what actually gates it.

        Two kinds of requirement live in that union. Most are *recorded*: a tool
        ran and wrote an `evidence` event, and the check is a set membership.
        The pre-open checklist gates (#201) are *derived* — `sourced-data`,
        `ask-before-policy`, `algorithm-doc`, `supersede`, `pr-body` — because
        the failures they stop leave no tool call behind. A derived gate is
        evaluated here against the diff and, when it passes, recorded as
        ordinary evidence, so the merge stage's re-check (which has no
        workspace left to look at) reads it exactly like any other name and an
        attempt whose gates never ran fails closed.
        """
        if (
            deliverable != REPORT_DELIVERABLE
            and result is not None
            and result.commits <= 0
            and result.branch_commits <= 0
        ):
            return False, "no commits on the branch"
        policy = await self.store.get_policy(attempt.id)
        if PLAN_TOOL in policy.tools and await self.store.acceptance_plan(attempt.run_id) is None:
            return False, "missing acceptance plan: call task.plan"
        required = list(route.required_evidence) if route else []
        required += [g for g in (stage.gates if stage else []) if g not in required]
        for name in [g for g in required if g in CHECK_GATES]:
            ok, why = await getattr(self, CHECK_GATES[name])(run, attempt, result)
            if not ok:
                return False, why
        required = [g for g in required if g not in CHECK_GATES]
        for gate in required:
            if gate in COMPUTED_GATES:
                ok, why = await self._computed_gate(gate, attempt)
                if not ok:
                    return False, why
        required = [gate for gate in required if gate not in COMPUTED_GATES]
        from fleet.evidence import (
            CARRYABLE_KINDS,
            base_only_carry,
            is_infra_record,
            latest_prior,
            provenance,
            reusable,
            same_inputs,
        )

        # Derived checks are host decisions, never assertions from a pod.
        have = {name for name in (result.evidence if result else []) if not gates.is_derived(name)}
        if result is None and gates.GATE_PR_BODY in required:
            run = await self.store.get_run(attempt.run_id)
            try:
                pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch) if run and attempt.branch else None
            except Exception as exc:
                return False, f"pr-body: cannot read current PR: {exc}"
            if pr is None:
                return False, "pr-body: current PR unavailable"
            ok, why = gates.validate_pr_body(pr.body)
            if not ok:
                return False, f"pr-body: {why}"
        current = None
        # Where a base-only carry-over can be decided: a checkout at the head.
        carry_ws: Path | None = None
        carry_base = workspace_base
        if result and result.workspace:
            sentinel = self._sentinels.get(attempt.id)
            base = sentinel.workspace.base if sentinel and sentinel.workspace else "master"
            current = result.evidence_provenance or await asyncio.to_thread(
                provenance, result.workspace, base, "", self.cfg.sandbox.docker_bin, self.cfg.sandbox.evidence_image()
            )
            carry_ws, carry_base = Path(result.workspace), base
        recorded = {}
        for event in await self.store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=500):
            # An environmental failure (swept worktree, missing toolchain) ran
            # nothing about the tree: it neither establishes nor revokes a kind.
            if is_infra_record(event.payload):
                continue
            recorded.setdefault(str(event.payload.get("type")), event)
        current_head = result.head_sha if result else None
        if result is None and any(e.payload.get("provenance") for e in recorded.values()):
            run = await self.store.get_run(attempt.run_id)
            if run and attempt.branch:
                try:
                    pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
                    current_head = pr.head_sha if pr else None
                except Exception:  # noqa: BLE001 - never approve an unverifiable revision
                    current_head = None
        if result is None and workspace is not None:
            run = await self.store.get_run(attempt.run_id)
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch) if run and attempt.branch else None
            current_head = pr.head_sha if pr else None
            current = await asyncio.to_thread(
                provenance, workspace, workspace_base, "", self.cfg.sandbox.docker_bin,
                self.cfg.sandbox.evidence_image(),
            )
            if not current.get("clean") or not current_head or current.get("head_sha") != current_head:
                return False, "checklist inputs unavailable: workspace is dirty or does not match the current PR head"
            carry_ws, carry_base = workspace, workspace_base
        plan = await self.store.acceptance_plan(attempt.run_id) if carry_ws is not None else None
        scope = [str(item) for item in ((plan or {}).get("scope") or [])]

        async def carried(payload: dict[str, Any]) -> str | None:
            """Why `payload`'s binding stands for the current head after a base-only merge, or None."""
            binding = payload.get("provenance") or {}
            if (
                carry_ws is None
                or current is None
                or str(payload.get("type")) not in CARRYABLE_KINDS
                or not payload.get("ok")
                or not binding.get("clean")
                or not current.get("clean")
            ):
                return None
            ok, why = await asyncio.to_thread(
                base_only_carry, carry_ws, str(binding.get("head_sha") or ""), str(current.get("head_sha") or ""),
                carry_base, scope=scope, cmd=str(payload.get("cmd") or ""), workdir=self.cfg.node.workdir,
            )
            if not ok:
                log.info("evidence %s on %s not carried: %s", payload.get("type"), attempt.id, why)
            return why if ok else None

        drifted: tuple[str, str] | None = None
        for kind, event in recorded.items():
            payload = event.payload
            binding = payload.get("provenance")
            valid = bool(payload.get("ok"))
            if binding:
                if current is not None:
                    # Advisory only (#258): the tool stamps its digest with the
                    # pod alive, this side recomputes after `sandbox stop`, so a
                    # difference says where the record was written — never that
                    # the tested files changed. `same_inputs` decides that.
                    if binding.get("environment") != current.get("environment"):
                        drifted = (str(binding.get("environment") or ""), str(current.get("environment") or ""))
                    same = same_inputs(binding, current)
                    carry = None if same or not valid else await carried(payload)
                    valid = valid and (same or carry is not None)
                    if carry is not None:
                        # Only base commits separate the tested head from this
                        # one and none of them touches what the record tested
                        # (`base_only_carry`): the binding carries over.
                        await self.store.add_event(
                            attempt.id,
                            EventKind.EVIDENCE,
                            {**payload, "provenance": current, "bound_from": event.id, "carried_from": event.id,
                             "carry": carry},
                        )
                    elif valid and binding != current:
                        # Tests run before commit; identical inputs establish
                        # the final commit contains the already tested files.
                        await self.store.add_event(
                            attempt.id,
                            EventKind.EVIDENCE,
                            {
                                **payload,
                                "provenance": current,
                                "bound_from": event.id,
                            },
                        )
                else:
                    valid = valid and bool(current_head) and binding.get("head_sha") == current_head
            if valid:
                have.add(kind)
            else:
                have.discard(kind)
        if drifted is not None:
            log.info(
                "evidence environment differs (tool vs verifier): %s != %s on %s — advisory, not a gate",
                drifted[0][:8] or "blank",
                drifted[1][:8] or "blank",
                attempt.id,
            )
        # Only exact-input, durable evidence may cross attempt boundaries.
        if current and any(e not in have for e in required):
            for kind, event in (await latest_prior(self.store, attempt)).items():
                if kind not in required or kind in have or kind in recorded:
                    continue
                if reusable(event.payload, current):
                    await self.store.add_event(
                        attempt.id, EventKind.EVIDENCE, {**event.payload, "reused_from": event.id}
                    )
                    have.add(kind)
                    continue
                artifact = event.payload.get("artifact_path")
                if event.payload.get("cmd") and artifact and Path(artifact).is_file():
                    carry = await carried(event.payload)
                    if carry is not None:
                        await self.store.add_event(
                            attempt.id,
                            EventKind.EVIDENCE,
                            {**event.payload, "provenance": current, "reused_from": event.id,
                             "carried_from": event.id, "carry": carry},
                        )
                        have.add(kind)
        derived = [g for g in required if g not in have and gates.is_derived(g)]
        if derived:
            try:
                gate_input = await self.gate_input(
                    attempt, result, require_workspace=True, workspace=workspace, base=workspace_base
                )
            except Exception as exc:
                return False, f"checklist inputs unavailable: {exc}"
            for gate in derived:
                ok, why = gates.run_check(gate, gate_input)
                if not ok:
                    return False, f"{gate}: {why}"
                have.add(gate)
                if gate == gates.GATE_PR_BODY and gate_input.pr_body is None:
                    continue
                if current is None:
                    return False, f"{gate}: no current workspace provenance"
                await self.store.add_event(
                    attempt.id, EventKind.EVIDENCE, {"type": gate, "ok": True, "derived": True, "provenance": current}
                )
        # A required kind that was recorded but whose provenance is blank is
        # *unbound*, not missing: it ran, but the binding it wrote can never
        # match the PR head, so saying "missing" hides the real cause
        # (cornerstone/fleet#243 — the merge sat withheld for days on this).
        unbound: list[str] = []
        missing: list[str] = []
        for kind in required:
            if kind in have:
                continue
            event = recorded.get(kind)
            binding = (event.payload.get("provenance") or {}) if event is not None else None
            if event is not None and binding is not None and not binding.get("head_sha"):
                unbound.append(kind)
            else:
                missing.append(kind)
        if unbound and missing:
            return False, f"evidence unbound: {', '.join(unbound)}; missing evidence: {', '.join(missing)}"
        if unbound:
            return False, f"evidence unbound: {', '.join(unbound)}"
        if missing:
            return False, f"missing evidence: {', '.join(missing)}"
        return True, ""

    async def _computed_gate(self, gate: str, attempt: Attempt) -> tuple[bool, str]:
        if gate == "tests-green-unmodified":
            return await self._tests_green_unmodified(attempt)
        return False, f"no check implements the gate {gate!r}"  # pragma: no cover - COMPUTED_GATES is the list

    async def _tests_green_unmodified(self, attempt: Attempt) -> tuple[bool, str]:
        """The consolidation safety property: no test was touched, and the suite is green.

        The failure mode this exists to stop is a pod that removes a duplicate,
        watches a test fail because it imported the copy that went away, and
        edits the test. That produces a green suite and a silently changed
        contract, which is worse than the duplication it removed. So the gate
        asks two questions of the *ledger*, not of the pod:

        1. Every path in every successful `git.commit` this attempt made is
           outside `tests/`, `__tests__/`, `*.test.*`, `*.spec.*` and
           `conftest.py`.
        2. A `tests.run against=branch` that passed was recorded **after** the
           last of those commits — a green run from before the final commit
           proves nothing about the tree that is about to merge.

        **Fails closed on no record.** An attempt with no commit event has not
        proved anything about what it touched; treating "nothing recorded" as
        "nothing was touched" would make the gate a no-op for exactly the pod
        that bypassed `git.commit` to get around it.
        """
        events = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.TOOL_CALL, limit=500)
        last_commit_id: int | None = None
        touched: set[str] = set()
        green_after: list[int] = []
        newest_test = None
        for event in events:  # newest first
            payload = event.payload
            tool, ok = payload.get("tool"), payload.get("ok")
            if tool == "git.commit" and ok is True:
                recorded = payload.get("paths")
                if isinstance(recorded, list):
                    touched.update(str(path) for path in recorded)
                last_commit_id = max(last_commit_id or event.id, event.id)
            elif tool == "tests.run" and payload.get("against") == "branch":
                if newest_test is None:
                    newest_test = payload.get("passed") is True and ok is True
                if payload.get("passed") is True:
                    green_after.append(event.id)

        if last_commit_id is None:
            return False, "tests-green-unmodified: no commit was recorded, so nothing can be verified"
        tests = sorted(path for path in touched if is_test_path(path))
        if tests:
            return False, f"tests-green-unmodified: a test file was committed: {', '.join(tests[:5])}"
        if not touched:
            return False, "tests-green-unmodified: no committed paths were recorded, so nothing can be verified"
        if not newest_test:
            return False, "tests-green-unmodified: the latest branch test did not pass"
        if not any(event_id > last_commit_id for event_id in green_after):
            return False, "tests-green-unmodified: no green `tests.run against=branch` after the last commit"
        return True, ""

    async def gate_input(
        self, attempt: Attempt, result: SentinelResult | None, *, require_workspace: bool = False,
        workspace: Path | None = None, base: str = "master",
    ) -> gates.GateInput:
        """What the derived gates are allowed to look at, for one attempt.

        Assembled from the workspace's own diff and the attempt's ledger — no
        model, no prose, nothing the pod could assert about itself. Everything
        optional degrades to "absent" rather than raising: a gate is a reason to
        stop a merge, and a gate that crashes the verify stage on a swept
        workspace would be a worse failure than the one it prevents.
        """
        sentinel = self._sentinels.get(attempt.id)
        if workspace is not None:
            pass  # Explicit frozen review checkout takes precedence over the author's stale tree.
        elif sentinel is not None and sentinel.workspace is not None:
            workspace, base = sentinel.workspace.path, sentinel.workspace.base
        elif result is not None and result.workspace is not None:
            workspace = result.workspace
        elif attempt.id:
            candidate = Path(self.cfg.node.workdir) / attempt.id
            workspace = candidate if candidate.is_dir() else None

        if workspace is None and require_workspace:
            raise ValueError("workspace unavailable for derived checklist")
        changes = await gates.changeset_from_workspace(workspace, base) if workspace else gates.ChangeSet()

        events = await self.store.list_events(
            attempt_id=attempt.id, kind=[str(EventKind.QUESTION), str(EventKind.TOOL_CALL)], limit=500
        )
        asked = any(e.kind == EventKind.QUESTION for e in events)
        closed = tuple(
            int(e.payload["closed_pr"])
            for e in events
            if e.payload.get("tool") == "gitea.pr.close" and str(e.payload.get("closed_pr") or "").isdigit()
        )

        run = await self.store.get_run(attempt.run_id)
        pr_body: str | None = None
        superseded: tuple[int, ...] = ()
        if run is not None:
            if attempt.branch and result is None:
                with contextlib.suppress(Exception):
                    pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
                    pr_body = pr.body if pr is not None else None
            superseded = await self._superseded_prs(run, attempt)
        return gates.GateInput(
            changes=changes,
            pr_body=pr_body,
            asked=asked,
            superseded_prs=superseded,
            closed_prs=closed,
        )

    async def _superseded_prs(self, run: Run, attempt: Attempt) -> tuple[int, ...]:
        """Open PRs on this issue from an *earlier* run — the ones this one replaces.

        Every attempt of a run shares one branch, so "another branch on the same
        issue with an open PR" is exactly an earlier run's work: corner#1470 and
        corner#1485 were that, twice, and both stayed open.
        """
        if run.parent_run_id:
            return ()
        numbers: list[int] = []
        seen: set[str] = {attempt.branch or ""}
        with contextlib.suppress(Exception):
            for other in await self.store.list_runs_for_issue(run.repo, run.issue):
                if other.id == run.id:
                    continue
                for att in await self.store.list_attempts(run_id=other.id):
                    branch = att.branch or ""
                    if not branch or branch in seen:
                        continue
                    seen.add(branch)
                    pr = await self.gitea.get_pr_for_branch(run.repo, branch)
                    if pr is not None and pr.user == self.cfg.gitea.bot_login and pr.number not in numbers:
                        numbers.append(pr.number)
        return tuple(numbers)

    async def _gate_findings_addressed(
        self, run: Run | None, attempt: Attempt, result: SentinelResult | None
    ) -> tuple[bool, str]:
        """A re-attempt must name every located `[BLOCKING]` finding it was given (#198).

        The pod's final message becomes the PR body (`_open_pr`), so "your report
        must contain a finding → change table" and "the PR says what happened to
        each finding" are the same requirement. Only findings that carry a
        `file:line` are checked: matching prose would gate on wording, and a pod
        that learns to quote rather than to fix is worse than no gate.

        An attempt with no hold behind it passes trivially — which is every
        first attempt, and every workflow that never held.
        """
        run = run or await self.store.get_run(attempt.run_id)
        if run is None:
            return False, "findings check has no owning run"
        hold, _ = await self._hold_comment(run)
        summary = result.summary if result else ""
        if not result and attempt.branch:
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
            summary = pr.body if pr else ""
        missing = unaddressed(parse_findings(hold), summary)
        if not missing:
            return True, ""
        named = ", ".join(f.location for f in missing[:5])
        return False, f"the report does not address {len(missing)} blocking finding(s): {named}"

    async def _open_pr(self, run: Run, attempt: Attempt, result: SentinelResult) -> Any:
        """Open or update the PR for the branch, from the #201 body template.

        The body a *human* reads is the one artefact of an attempt that is not
        checked by anything else, and it was the one that read worst: two of the
        2026-09-06 sweep's PRs opened with a transcript fragment. So it is
        generated here, from `gates.render_pr_body`, and the `pr-body` gate is
        recorded from a body that passed its own validator rather than from the
        fact that a PR exists. `closes #N` is stripped as always — fleet does
        not decide what closes an issue.
        """
        issue_title = run.name.replace("-", " ")
        with contextlib.suppress(Exception):
            issue_title = (await self._get_issue(run.repo, run.issue)).title
        title = strip_closes(f"fix: {issue_title}")
        changed = await self._commit_paths(attempt)
        body = strip_closes(
            gates.render_pr_body(
                issue=run.issue,
                problem=issue_title,
                root_cause=result.summary or "",
                changes=changed or [f"see the diff on `{result.branch or attempt.branch}`"],
                tests=[f"evidence recorded by attempt {attempt.n}: {e}" for e in result.evidence],
                evidence=result.evidence,
                risks="",
                footer=[
                    f"- run `{run.id}` attempt {attempt.n} on `{self.node}`",
                    f"<!-- fleet:run={run.id} -->",
                ],
            )
        )
        body += "\n\n" + strip_closes(render_plan(await self.store.acceptance_plan(run.id)))

        prepared = await self._prepared_pr(run, attempt, result.head_sha)
        if prepared is not None:
            # The governed PR tool already published this exact body for this
            # head. A terminal summary must not overwrite its detailed report.
            body, title = prepared.body, prepared.title
        body_ok, why = gates.validate_pr_body(body)
        base = "master"
        sentinel = self._sentinels.get(attempt.id)
        if sentinel is not None and sentinel.workspace is not None:
            base = sentinel.workspace.base
        pr = await self.gitea.open_or_update_pr(
            run.repo, head=result.branch or attempt.branch or "", base=base, title=title, body=body
        )
        await self.store.add_event(
            attempt.id, EventKind.PUSH, {"attempt": attempt.id, "pr": pr.number, "url": pr.html_url}
        )
        # A push that opened a replacement PR retires the earlier ones, so the
        # issue converges on one open fleet PR whether or not it merges.
        await self._supersede_other_prs(run, pr)

        await self.store.add_event(
            attempt.id,
            EventKind.EVIDENCE,
            {"type": gates.GATE_PR_BODY, "ok": body_ok, "artifact_path": None, "pr": pr.number, "why": why},
        )
        return pr

    async def _prepared_pr(self, run: Run, attempt: Attempt, head_sha: str | None) -> Any | None:
        """A still-valid PR body published through this attempt's governed tool."""
        if not head_sha or not attempt.branch:
            return None
        pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
        if pr is None or pr.head_sha != head_sha or not gates.validate_pr_body(pr.body)[0]:
            return None
        digest = hashlib.sha256(pr.body.encode()).hexdigest()
        for event in await self.store.list_events(attempt.id, kind=EventKind.EVIDENCE, limit=500):
            payload = event.payload
            if payload.get("type") != gates.GATE_PR_BODY or not payload.get("body_sha256"):
                continue
            binding = payload.get("provenance") or {}
            if (payload.get("ok") and payload.get("pr") == pr.number
                    and payload.get("body_sha256") == digest and binding.get("clean")
                    and binding.get("head_sha") == head_sha):
                return pr
            return None
        return None

    async def _commit_paths(self, attempt: Attempt) -> list[str]:
        """Files this attempt committed, from its own `tool.call` ledger."""
        paths: list[str] = []
        for event in await self.store.list_events(attempt_id=attempt.id, kind=EventKind.TOOL_CALL, limit=200):
            for path in event.payload.get("paths") or []:
                if isinstance(path, str) and path not in paths:
                    paths.append(path)
        return paths

    # -------------------------------------------------------------------- 6. CI

    def notify_ci(self) -> bool:
        """Coalesce webhook bursts without keeping the HTTP delivery open.

        A notification received during a scan sets dirty again, guaranteeing
        one follow-up pass even if that scan already read the affected PR.
        """
        if self._shutting_down:
            return False
        self._ci_dirty = True
        if self._ci_notification_task is None or self._ci_notification_task.done():
            self._ci_notification_task = asyncio.create_task(self._drain_ci_notifications())
        return True

    async def _drain_ci_notifications(self) -> None:
        try:
            while self._ci_dirty and not self._shutting_down:
                self._ci_dirty = False
                try:
                    await self.poll_ci()
                except Exception:  # noqa: BLE001 - periodic reconciliation recovers a failed scan
                    log.exception("CI notification reconciliation failed")
        finally:
            self._ci_notification_task = None

    async def _gated_ci(self, repo: str, sha: str) -> CIStatus:
        """The CI state a gate should act on (cornerstone/fleet#111).

        The raw combined state, narrowed to what this repo actually waits on:
        `ci.required_contexts` when the operator named the set, otherwise every
        context whose job the Actions run did not mark `skipped` — a job
        Gitea skipped by `if:` keeps its commit status at `pending` forever,
        and is not a job Gitea still owes.
        """
        status = await self.gitea.combined_status(repo, sha)
        required = self.cfg.ci.required_for(repo)
        if required is None and status.state == "pending":
            # Only a pending reading can hide a skipped job; success, failure
            # and unknown cannot change under the narrowing, so the Actions
            # lookup (two API calls) is spent only where it can matter.
            skipped = await self.gitea.skipped_status_contexts(repo, sha)
        else:
            skipped = None
        if skipped:
            skipped |= {name for name in status.contexts if name.rsplit(" / ", 1)[-1] in skipped}
        reduced = reduce_for_gating(status.contexts, required, skipped)
        return reduced.model_copy(update={"checks": status.checks})

    async def _ci_wait_overdue(self, attempt: Attempt) -> tuple[bool, float]:
        """`(overdue, waited_s)` for an attempt sitting in `ci_wait`.

        Use the latest push or current-head watch, falling back to the attempt
        start for hand-driven runs without a push. A refreshed head or accepted
        infrastructure rerun supersedes the old clock. A non-positive deadline
        disables this guard.
        """
        deadline = self.cfg.ci.wait_deadline_s
        if deadline <= 0:
            return False, 0.0
        anchor: datetime | None = None
        for event in await self.store.list_events(attempt_id=attempt.id, kind=EventKind.PUSH, limit=2):
            if anchor is None or event.ts > anchor:
                anchor = event.ts
        if anchor is None:
            anchor = attempt.started_at
        # A new PR head (including a base refresh) starts a fresh CI wait.
        # Both deadline guards must use that same durable clock; otherwise
        # the older push expires the new head on its second polling pass.
        watch = await self.store.kv_get(f"ci.watch:{attempt.id}")
        anchor_ts = anchor.timestamp() if anchor is not None else None
        if watch and watch.get("head_sha") and isinstance(watch.get("started"), (int, float)):
            anchor_ts = max(anchor_ts or 0, watch["started"])
        if anchor_ts is None:
            return False, 0.0
        waited = datetime.now(UTC).timestamp() - anchor_ts
        return waited > deadline, waited

    async def poll_ci(self, report: TickReport | None = None) -> int:
        """Reconcile owned PRs against current-head evidence, on event or fallback tick."""
        # Webhook wakeups and the periodic tick can overlap on one daemon.
        if not hasattr(self, "_ci_lock"):
            self._ci_lock = asyncio.Lock()
        if report is not None and self._ci_lock.locked():
            # A webhook already owns the scan. Let admission, reviews, native
            # jobs and the scheduler heartbeat advance while it reconciles CI.
            report.ci_scan_busy = True
            return 0
        async with self._ci_lock:
            return await self._poll_ci_locked(report or TickReport())

    async def _ci_poll_candidates(self) -> list[Attempt]:
        """Current CI waits first; rotate a bounded batch of parked history."""
        active = await self.store.list_attempts([State.CI_WAIT])
        parked = await self.store.list_attempts([State.PARKED])
        if not parked:
            return active
        parked.sort(key=lambda attempt: attempt.id)
        cursor = await self.store.kv_get("ci.parked_cursor", "")
        start = next((i for i, attempt in enumerate(parked) if attempt.id > cursor), 0)
        rotated = parked[start:] + parked[:start]
        batch = rotated[:self.cfg.ci.parked_poll_batch]
        await self.store.kv_set("ci.parked_cursor", batch[-1].id)
        return active + batch

    async def _poll_ci_locked(self, report: TickReport) -> int:
        for attempt in await self._ci_poll_candidates():
            await self.progress.advance("poll_ci", attempt.id)
            run = await self.store.get_run(attempt.run_id)
            if run is None or not attempt.branch or attempt.policy.paused:
                continue
            attempts = await self.store.list_attempts(run_id=run.id)
            if attempt.id != max(attempts, key=lambda a: a.n).id or run.state == State.DONE:
                continue
            events = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.CI, limit=100)
            watch_key = f"ci.watch:{attempt.id}"
            watch = await self.store.kv_get(watch_key)
            if watch is None:
                watch = {"started": datetime.now(UTC).timestamp(), "head_sha": None}
                await self.store.kv_set(watch_key, watch)
            elapsed = datetime.now(UTC).timestamp() - watch["started"]
            overdue, _ = await self._ci_wait_overdue(attempt)
            timeout = elapsed >= self.cfg.ci_wait_timeout_s or overdue
            try:
                pr = None
                # A PR identity survives branch deletion and an external merge.
                for previous in reversed(attempts):
                    pushes = await self.store.list_events(attempt_id=previous.id, kind=EventKind.PUSH, limit=100)
                    number = next((e.payload.get("pr") for e in pushes if e.payload.get("pr")), None)
                    if number:
                        pr = await self.gitea.get_pr(run.repo, int(number))
                        break
                if pr is None:
                    pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
                if pr is None:
                    if timeout and attempt.state == State.CI_WAIT:
                        await self._park(
                            run, attempt, "CI timeout: owned PR missing; check branch and PR", FailureClass.INFRA
                        )
                    continue
                if pr.merged:
                    await self.store.add_event(
                        attempt.id,
                        EventKind.MERGE,
                        {
                            "pr": pr.number,
                            "sha": pr.head_sha,
                            "external": True,
                            "reason": "PR merged outside Fleet; no Fleet review or landing claimed",
                        },
                    )
                    # Retain failed attempts as history; update the current run only.
                    await self.store.set_run_state(run.id, State.DONE)
                    try:
                        await self._close_landed_issue(run, attempt, pr, landed_by="outside the fleet")
                    except Exception as exc:  # noqa: BLE001 - the unworked sweep retries the close
                        log.warning("could not close %s#%s after external merge: %s", run.repo, run.issue, exc)
                    continue
                if pr.state != "open":
                    if attempt.state != State.PARKED:
                        await self._park(run, attempt, f"PR #{pr.number} closed externally without merge", None)
                    continue
                status = await self._gated_ci(run.repo, pr.head_sha)
                diagnostics = await self.gitea.ci_diagnostics(run.repo, pr.head_sha)
                # Network reads are not atomic: discard a snapshot if someone pushed.
                current_pr = await self.gitea.get_pr(run.repo, pr.number)
                if current_pr.head_sha != pr.head_sha or current_pr.state != "open":
                    continue
            except Exception as exc:  # noqa: BLE001 - provider failure is not a product attempt
                log.warning("CI poll failed for %s: %s", attempt.id, exc)
                if timeout and attempt.state == State.CI_WAIT:
                    await self._park(run, attempt, f"CI timeout: provider unavailable: {exc}"[:500], FailureClass.INFRA)
                continue
            try:
                report.ci_polled += 1
                await self._settle_ci(run, attempt, pr, status, diagnostics, events, watch, watch_key, timeout)
            except Exception as exc:  # noqa: BLE001 - a stage handler must not abort the scan (#109)
                await self._attempt_error(run, attempt, exc)
        return report.ci_polled

    async def _settle_ci(
        self,
        run: Run,
        attempt: Attempt,
        pr: Any,
        status: Any,
        diagnostics: dict[str, Any],
        events: list[Any],
        watch: dict[str, Any],
        watch_key: str,
        timeout: bool,
    ) -> None:
        """Walk one polled attempt to its next state (or park it).

        Extracted from the scan loop so the whole settle is one guarded unit:
        a stage handler that raises is a per-attempt harness error, not a
        reason to leave the attempts behind it — and the rest of the tick —
        unpolled (cornerstone/fleet#109).
        """
        decision = classify_ci(status, diagnostics)
        latest = next((e for e in events if "head_sha" in e.payload), None)
        if watch["head_sha"] != pr.head_sha:
            if watch["head_sha"] is not None:
                watch["started"] = datetime.now(UTC).timestamp()
                timeout = False
            watch["head_sha"] = pr.head_sha
            await self.store.kv_set(watch_key, watch)
        payload = {
            "attempt": attempt.id,
            "status": status.state,
            "contexts": status.contexts,
            "checks": status.checks,
            "pr": pr.number,
            "head_sha": pr.head_sha,
            "classification": decision,
            "diagnostics": diagnostics,
        }
        if latest is None or latest.payload != payload:
            await self.store.add_event(attempt.id, EventKind.CI, payload)
        if decision == "success":
            if attempt.state == State.PARKED:
                # Green CI cannot substitute for missing verification evidence.
                route = await self.store.get_route(run.repo, run.issue)
                ok, _ = await self.verify_gates(attempt, None, route, self.workflow_for(run).stage("verify"))
                if not ok or not (attempt.reason or "").startswith("CI "):
                    return
                await self.store.set_run_state(run.id, State.CI_WAIT, close=False)
            await self.advance(run, attempt, after="ci")
        elif attempt.state == State.PARKED:
            return
        elif decision == "product":
            failed = ", ".join(k for k, v in status.contexts.items() if v == "failure")
            await self._consume_attempt(run, attempt, f"CI failure at {pr.head_sha}: {failed}", FailureClass.TASK)
        elif decision in {"infra", "cancelled"}:
            retries = [e for e in events if e.payload.get("infra_retry") and e.payload.get("sha") == pr.head_sha]
            if len(retries) >= self.cfg.ci_infra_retries:
                await self._park(
                    run,
                    attempt,
                    "CI infrastructure retry limit reached; inspect runner/job logs",
                    FailureClass.INFRA,
                )
                return
            # Do not re-request a rerun while Gitea still serves the same failure.
            signature = json.dumps(diagnostics, sort_keys=True)
            if any(e.payload.get("signature") == signature for e in retries):
                if timeout:
                    await self._park(run, attempt, "CI timeout: requested rerun never reported", FailureClass.INFRA)
                return
            run_ids = {int(j["run_id"]) for j in diagnostics.get("jobs", []) if j.get("run_id")}
            if not run_ids:
                if timeout:
                    await self._park(
                        run,
                        attempt,
                        "CI timeout: infrastructure failure without runnable job IDs",
                        FailureClass.INFRA,
                    )
                return
            # Persist intent before the provider mutation; restart must not duplicate it.
            await self.store.add_event(
                attempt.id,
                EventKind.CI,
                {
                    "infra_retry": len(retries) + 1,
                    "sha": pr.head_sha,
                    "signature": signature,
                },
            )
            try:
                for run_id in sorted(run_ids):
                    await self.gitea.retry_ci(run.repo, run_id, sha=pr.head_sha)
                watch["started"] = datetime.now(UTC).timestamp()
                await self.store.kv_set(watch_key, watch)
            except Exception as exc:  # noqa: BLE001 - bounded provider blocker
                await self.store.add_event(attempt.id, EventKind.CI, {"rerun_error": str(exc)[:500]})
        elif timeout:
            await self._park(
                run, attempt, f"CI timeout: {decision}; inspect outstanding checks and job logs", FailureClass.INFRA
            )

    # ------------------------------------------------- 6b. the base branch gate

    async def poll_base_runs(self, report: TickReport | None = None) -> int:
        """Resolve every merge's base push run, and re-check the bases that are red (#200).

        A merge is not finished when Gitea accepts it. Twenty individually green
        PRs merged in an hour left corner's master red three times on
        2026-09-06 — two PRs that were green apart and red together, a lint
        budget pinned in one PR and busted by another, a new e2e gate applied to
        a spec merged before it — and every time `deploy-staging` and
        `deploy-prod` silently skipped while the fleet merged the next PR onto
        the wreck. So each merge leaves a `base_watch:` row, and this sweep
        follows the push run it names until it is green, red or gone.
        """
        report = report or TickReport()
        for key, watch in (await self.store.kv_prefix(BASE_WATCH_PREFIX)).items():
            await self.progress.advance("poll_base_runs", key)
            try:
                if await self._resolve_base_watch(key, dict(watch or {})):
                    report.base_runs += 1
            except Exception as exc:  # noqa: BLE001 - a stuck watch must not kill the tick
                log.warning("base run watch %s failed: %s", key, exc)
        await self._refresh_red_bases()
        return report.base_runs

    async def _resolve_base_watch(self, key: str, watch: dict[str, Any]) -> bool:
        """One watch: find the *push* run for the merge commit and read its jobs. True when it is done with.

        Push runs only: a `schedule` run can land on the merged sha too (corner
        run 4539 on `0dbb0d7b`, 2026-09-17, next to the green push run 4538),
        and reading it would record a failing probe as the merge's own verdict.
        """
        repo = str(watch.get("repo") or "")
        base = str(watch.get("branch") or "master")
        sha = str(watch.get("sha") or "")
        attempt_id = str(watch.get("attempt") or "") or None
        age = self._age_s(watch.get("since"))
        if not repo or not sha:
            await self.store.kv_delete(key)
            return True

        runs = await self.gitea.list_action_runs(repo, branch=base, limit=BASE_RUN_LIMIT)
        match = next((r for r in runs if r.head_sha == sha and is_push_run(r)), None)
        if match is None:
            if age > BASE_RUN_TIMEOUT_S:
                log.warning("no push run for %s %s@%s after %ds; dropping the watch", repo, base, sha[:8], int(age))
                await self._record_master_run(attempt_id, repo, base, sha, None, [], state="missing")
                await self.store.kv_delete(key)
                return True
            if age > BASE_RUN_GRACE_S:
                log.info("still no push run for %s %s@%s (%ds)", repo, base, sha[:8], int(age))
            return False

        jobs = await self.gitea.list_action_jobs(repo, match.id)
        state = run_state(jobs)
        if state == "unknown":
            # No jobs yet: the run exists but the runner has not claimed it.
            state = "pending" if match.status != "completed" else (match.conclusion or "unknown")
        if state == "pending":
            if age > BASE_RUN_TIMEOUT_S:
                await self._record_master_run(attempt_id, repo, base, sha, match, jobs, state="timeout")
                await self.store.kv_delete(key)
                return True
            return False

        await self._record_master_run(attempt_id, repo, base, sha, match, jobs, state=state)
        if state == "success":
            await self._clear_base_red(repo, base, match)
        else:
            await self._mark_base_red(repo, base, match, jobs, watch)
        await self.store.kv_delete(key)
        return True

    async def _record_master_run(
        self,
        attempt_id: str | None,
        repo: str,
        base: str,
        sha: str,
        match: Any | None,
        jobs: Sequence[Any],
        *,
        state: str,
    ) -> None:
        """`master_run` evidence on the attempt that merged — the run's proof it landed clean."""
        by_name = {str(getattr(j, "name", "")): str(getattr(j, "conclusion", "") or "") for j in jobs}
        payload = {
            "type": "master_run",
            "ok": state == "success",
            "repo": repo,
            "branch": base,
            "sha": sha,
            "state": state,
            "run": getattr(match, "id", None),
            "url": getattr(match, "html_url", ""),
            "deploy-staging": by_name.get("deploy-staging"),
            "deploy-prod": by_name.get("deploy-prod"),
            "failing": [str(getattr(j, "name", "")) for j in failing_jobs(jobs)],
        }
        if attempt_id is None:
            log.info("master run %s %s@%s: %s (no attempt to attach it to)", repo, base, sha[:8], state)
            return
        await self.store.add_event(attempt_id, EventKind.EVIDENCE, payload)

    async def _mark_base_red(
        self, repo: str, base: str, match: Any, jobs: Sequence[Any], watch: dict[str, Any]
    ) -> None:
        """Withhold every merge into `base` until a base push run is green again."""
        key = base_red_key(repo, base)
        existing = dict(await self.store.kv_get(key) or {})
        now = datetime.now(UTC).isoformat()
        failing = failing_jobs(jobs)
        excerpt = await self._failing_job_excerpt(repo, match, failing)
        record = {
            "repo": repo,
            "branch": base,
            # The clock runs from the *first* red run, not the newest: "master
            # has been red for 40 minutes" is the number an operator needs.
            "since": existing.get("since") or now,
            "run": getattr(match, "id", None),
            "url": getattr(match, "html_url", ""),
            "sha": getattr(match, "head_sha", ""),
            "workflow": getattr(match, "workflow", ""),
            "jobs": [str(getattr(j, "name", "")) for j in failing],
            "excerpt": excerpt,
            "merge": {k: watch.get(k) for k in ("attempt", "run", "pr", "issue")},
            "issue": existing.get("issue"),
        }
        await self.store.kv_set(key, record)
        log.error(
            "%s %s is red (push run %s, jobs %s): merges withheld",
            repo,
            base,
            record["run"],
            ", ".join(record["jobs"]) or "?",
        )
        if existing.get("run") != record["run"]:
            with contextlib.suppress(Exception):
                await self.notifier.alert(
                    f"{repo} {base} is red after merging PR #{watch.get('pr')} "
                    f"({', '.join(record['jobs']) or 'unknown job'}) — merges withheld: {record['url']}",
                    title="fleet: base branch red",
                )
        await self._escalate_base_red_issue(repo, key, record)

    async def _clear_base_red(self, repo: str, base: str, match: Any = None) -> None:
        """A green push run on `base` releases the gate."""
        key = base_red_key(repo, base)
        record = await self.store.kv_get(key)
        if not record:
            return
        await self.store.kv_delete(key)
        log.info("%s %s is green again (push run %s): merges resume", repo, base, getattr(match, "id", None))
        with contextlib.suppress(Exception):
            await self.notifier.alert(f"{repo} {base} is green again — merges resume", title="fleet: base branch green")

    async def _refresh_red_bases(self) -> None:
        """Clear a red base when its newest completed *push* run is green.

        The run that clears it is usually a *human's* fix, which no watch row
        knows about: while a base is red the fleet merges nothing into it, so
        without this the gate could only ever be released by hand.

        Push runs only. corner's master carries scheduled probes
        (llm-path-probe, deploy-test) that fail routinely, so "the newest
        completed run" is often a red `schedule` run: on 2026-09-17 the gate
        sat on run 5402 for hours while push run 4538 on the newer sha was
        green, and nine approved attempts waited in `review` behind it.

        A `workflow_dispatch` of the red run's own workflow counts too: on
        corner it runs the full pipeline including deploys and is the
        documented recovery lever, which the push-only filter made useless on
        2026-09-23. The recorded run itself is re-read as well, so a rule
        change (a release-gate-only failure is green) releases a gate that an
        older rule set.
        """
        for record in (await self.store.kv_prefix(BASE_RED_PREFIX)).values():
            repo = str((record or {}).get("repo") or "")
            base = str((record or {}).get("branch") or "master")
            if not repo:
                continue
            await self.progress.advance("poll_base_runs", f"{repo}:{base}")
            try:
                runs = await self.gitea.list_action_runs(repo, branch=base, limit=BASE_RUN_LIMIT)
                workflow = str((record or {}).get("workflow") or "")
                workflows = {workflow} if workflow else {str(r.workflow) for r in runs if is_push_run(r)}
                newest = next(
                    (r for r in runs if r.status == "completed" and is_base_verdict_run(r, workflows)),
                    None,
                )
                if newest is None:
                    continue
                jobs = await self.gitea.list_action_jobs(repo, newest.id)
            except Exception as exc:  # noqa: BLE001 - Gitea being down leaves the gate exactly as it is
                log.warning("could not re-check %s %s: %s", repo, base, exc)
                continue
            if run_state(jobs) == "success":
                await self._clear_base_red(repo, base, newest)

    async def _failing_job_excerpt(self, repo: str, match: Any, failing: Sequence[Any]) -> str:
        """The log window around the failure, for the fix prompt (#200 §4)."""
        for job in failing:
            try:
                lines = await self.gitea.action_job_log_tail(repo, getattr(match, "id", 0), job.id, BASE_RUN_LOG_LINES)
            except Exception as exc:  # noqa: BLE001 - an unreadable log is not a reason to lose the gate
                log.warning("could not read the log of %s job %s: %s", repo, getattr(job, "id", "?"), exc)
                continue
            excerpt = log_excerpt(list(lines))
            if excerpt:
                return excerpt
        return ""

    async def _escalate_base_red_issue(self, repo: str, key: str, record: dict[str, Any]) -> None:
        """Put the failing job's log on the red-master issue and make it `priority:critical`.

        The issue itself is the ci-failure originator's to file (#160/#167);
        what this does is *find* it — the one whose body names this run or this
        commit — and make it the next thing the fleet picks up, with the
        excerpt where the fixer will read it. Nothing else in the repo can
        merge until it lands, so it outranks the whole queue.
        """
        sha = str(record.get("sha") or "")
        url = str(record.get("url") or "")
        try:
            issues = await self.gitea.list_issues(repo, labels=[CI_FAILURE_LABEL], state="open")
        except Exception as exc:  # noqa: BLE001 - no originator, or Gitea down: the gate stands regardless
            log.info("could not look for the ci-failure issue on %s: %s", repo, exc)
            return
        needles = [n for n in (url, sha, sha[:8]) if n]
        issue = next((i for i in issues if any(n in (i.body or "") for n in needles)), None)
        if issue is None:
            return

        record["issue"] = issue.number
        await self.store.kv_set(key, record)
        if CRITICAL_LABEL not in issue.labels:
            with contextlib.suppress(Exception):
                await self.gitea.set_labels(repo, issue.number, add=[CRITICAL_LABEL])
        # Admission reads the route's labels, not Gitea's, so the escalation has
        # to land there too or the issue is critical everywhere except in the
        # one place that decides what runs next.
        route = await self.store.get_route(repo, issue.number)
        if route is not None and CRITICAL_LABEL not in (route.labels_seen or []):
            with contextlib.suppress(Exception):
                await self.store.upsert_route(
                    route.model_copy(update={"labels_seen": [*(route.labels_seen or []), CRITICAL_LABEL]})
                )

        marker = f"fleet:base-red:{record.get('run')}"
        with contextlib.suppress(Exception):
            comments = await self.gitea.list_comments(repo, issue.number)
            if any(marker in (c.body or "") for c in comments):
                return
            excerpt = str(record.get("excerpt") or "")
            await self.gitea.comment(
                repo,
                issue.number,
                "\n".join(
                    [
                        f"`{record.get('branch')}` is red in `{repo}` and the fleet is withholding every merge "
                        f"into it until a push run is green.",
                        "",
                        f"- Run: {url or '(unknown)'} — failing jobs: "
                        f"{', '.join(str(j) for j in record.get('jobs') or []) or '(none named)'}",
                        f"- Commit: `{sha[:8] or '?'}`",
                        "",
                        "Failing job log (tail around the error, secrets masked):",
                        "",
                        "```text",
                        excerpt or "(the job produced no log output)",
                        "```",
                    ]
                ),
                marker=marker,
            )

    async def _withhold_for_red_base(self, run: Run, attempt: Attempt) -> bool:
        """True when this merge is withheld because its base is red.

        The attempt stays in `review` with the reason on it — not parked: a red
        base is not a verdict on this change, and when the base goes green
        again `review()` re-drives the merge without a second critic.

        The ci-failure issue attached to the red record is the exception:
        `_escalate_base_red_issue` exists so that one PR can land and unred
        the base. Withholding it is a deadlock (corner#2770 sat approved
        behind this gate for hours).
        """
        base = await self._base_branch_of(run, attempt)
        record = await self.store.kv_get(base_red_key(run.repo, base))
        if not record:
            return False
        designated = record.get("issue")
        try:
            designated_n = int(designated) if designated is not None and not isinstance(designated, bool) else None
        except (TypeError, ValueError):
            designated_n = None
        if designated_n is not None and run.issue == designated_n:
            log.info(
                "merge of %s proceeds: it is the designated red-base issue #%s on %s",
                attempt.id,
                designated_n,
                run.repo,
            )
            return False
        since = str(record.get("since") or "")
        reason = f"merges withheld: {base} red since {since[:19] or 'unknown'} (run {record.get('run')})"
        if (attempt.reason or "") != reason:
            await self.store.update_attempt_state(attempt.id, State.REVIEW, reason=reason)
            await self.store.add_event(
                attempt.id,
                EventKind.MERGE,
                {
                    "attempt": attempt.id,
                    "run": run.id,
                    "withheld": True,
                    "base": base,
                    "base_run": record.get("run"),
                    "reason": reason,
                },
            )
            await self._comment(run, f"Not merging yet: {reason}. The merge is retried when {base} is green.")
        log.info("merge of %s withheld: %s", attempt.id, reason)
        return True

    async def _base_branch_of(self, run: Run, attempt: Attempt) -> str:
        """The branch this attempt's PR targets (`master` when there is no PR to ask)."""
        with contextlib.suppress(Exception):
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
            if pr is not None and pr.base_branch:
                return pr.base_branch
        return DEFAULT_BASE_BRANCH

    async def _base_freshness(self, run: Run, attempt: Attempt) -> tuple[bool | None, Any, str]:
        """`(fresh, pr, base)` — whether the PR head already contains the base head.

        `fresh` is `None` when the question cannot be answered (no PR, a Gitea
        that will not say, a server that omits `merge_base`); the caller treats
        that as "not my call" and lets Gitea's own mergeable check decide,
        because a gate that cannot read is a gate that never opens.
        """
        try:
            listed = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
            if listed is None:
                return None, None, DEFAULT_BASE_BRANCH
            pr = await self.gitea.get_pr(run.repo, listed.number)
            base = pr.base_branch or DEFAULT_BASE_BRANCH
            base_sha = await self.gitea.branch_sha(run.repo, base)
        except Exception as exc:  # noqa: BLE001 - unreadable is not stale
            log.warning("could not read the base of %s: %s", attempt.id, exc)
            return None, None, DEFAULT_BASE_BRANCH
        if not base_sha or not pr.merge_base:
            return None, pr, base
        return (pr.merge_base == base_sha), pr, base

    async def _require_up_to_date(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        """The PR head must contain the current base head.

        Gitea's `mergeable` is not this: it is "these two trees do not conflict",
        which a branch cut a week ago satisfies right up to the moment it lands
        untested code on a master that moved. This is the requirement whose
        *unmet* case is not a park — `_stage_merge` merges the base in and
        re-enters CI — so by the time `merge_requirements` asks, the answer is
        almost always yes.
        """
        fresh, _pr, base = await self._base_freshness(run, attempt)
        if fresh is None:
            return False, "cannot verify the current base head"
        return fresh, f"the branch does not contain the current `{base}` head"

    async def _ensure_up_to_date(self, run: Run, attempt: Attempt) -> bool:
        """True when the head is current; False when the branch was just updated (or could not be).

        False always means the attempt has left the merge stage: it is back in
        `ci_wait` waiting for CI on the merged head, or parked because the base
        merge conflicts and a human has to unpick it.
        """
        fresh, pr, base = await self._base_freshness(run, attempt)
        if fresh is None:
            await self.store.update_attempt_state(
                attempt.id, State.REVIEW, reason="cannot verify the current base head"
            )
            return False
        if fresh:
            return True

        try:
            updated = await self._merger_client().update_pr_branch(run.repo, pr.number, style="merge")
        except Exception as exc:  # noqa: BLE001 - cannot update: do not merge a stale head either
            log.warning("could not update %s from %s: %s", attempt.branch, base, exc)
            await self._comment(
                run, f"Not merging: `{attempt.branch}` is behind `{base}` and the update failed ({exc})."
            )
            await self._park(run, attempt, f"stale base and the update failed: {exc}"[:500], None, label=ADVISORY_LABEL)
            return False

        await self.store.add_event(
            attempt.id,
            EventKind.REBASE,
            {
                "attempt": attempt.id,
                "run": run.id,
                "reason": "stale-base",
                "base": base,
                "pr": pr.number,
                "updated": bool(updated),
            },
        )
        if not updated:
            await self._comment(run, f"Not merging: `{attempt.branch}` is behind `{base}` and will not merge cleanly.")
            await self._park(
                run, attempt, f"stale base: merging {base} into the branch conflicts", None, label=ADVISORY_LABEL
            )
            return False

        await self.store.update_attempt_state(
            attempt.id, State.CI_WAIT, reason=f"stale base: merged {base} into the branch; waiting for CI"
        )
        await self._comment(
            run,
            f"`{attempt.branch}` was behind `{base}`, so the fleet merged `{base}` in. "
            "Merging again once CI is green on the updated head.",
        )
        return False

    @staticmethod
    def _age_s(since: Any) -> float:
        """Seconds since an ISO timestamp; 0 when it is unreadable (never "ancient")."""
        try:
            when = datetime.fromisoformat(str(since))
        except (TypeError, ValueError):
            return 0.0
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return max(0.0, (datetime.now(UTC) - when).total_seconds())

    async def _watch_base_run(self, run: Run, attempt: Attempt, pr: Any) -> None:
        """Record the merge commit whose base push run must be watched (#200 §2)."""
        base = getattr(pr, "base_branch", "") or DEFAULT_BASE_BRANCH
        try:
            sha = await self.gitea.branch_sha(run.repo, base)
        except Exception as exc:  # noqa: BLE001 - no sha, no watch; the merge still stands
            log.warning("merged %s but could not read %s's head: %s", attempt.id, base, exc)
            return
        if not sha:
            log.warning("merged %s but %s has no head sha; not watching the push run", attempt.id, base)
            return
        await self.store.kv_set(
            base_watch_key(run.repo, base, sha),
            {
                "repo": run.repo,
                "branch": base,
                "sha": sha,
                "attempt": attempt.id,
                "run": run.id,
                "issue": run.issue,
                "pr": getattr(pr, "number", None),
                "since": datetime.now(UTC).isoformat(),
            },
        )

    # ---------------------------------------------------------------- 7. review

    async def review(self, report: TickReport | None = None) -> int:
        """Spawn the independent critic for every attempt waiting on review (spec §8b).

        The critic is a real pod on the same `Harness` protocol as the author,
        run read-only against the pushed branch. Independence is mechanical: if
        its (model, prompt version) equals the author's, its verdict is recorded
        as `advisory` and does not gate — a reviewer that is the same
        configuration as the author is not a second opinion.
        """
        report = report or TickReport()
        pending = await self._pending_reviews()
        cods_pending = any(run.repo in self.cfg.scheduling.priority_repos for _, run in pending)
        for attempt, run in pending:
            await self.progress.advance("review", attempt.id)
            if cods_pending and run.repo not in self.cfg.scheduling.priority_repos:
                continue
            if attempt.id in self._tasks:
                continue
            if (await self.store.get_policy(attempt.id)).paused or await crew_blocker(self.store, run):
                continue
            if await self.store.kv_get("paused", False) or await self.is_draining():
                continue
            if await self._already_approved(attempt):
                # This attempt has been reviewed. What put it back in `review`
                # was the merge stage waiting — a red base, or a branch that
                # went back through CI after the fleet merged the base into it
                # (#200) — so re-drive the merge rather than paying for a second
                # opinion on a head the critic has already approved.
                self._tasks[attempt.id] = asyncio.create_task(self._drive_merge(run, attempt))
                continue
            # A critic is a pod like any other: it runs as a task so a slow
            # review never freezes admission, CI polling or the rest of a tick.
            self._tasks[attempt.id] = asyncio.create_task(self._drive_critic(run, attempt))
            report.reviewed += 1
        return report.reviewed

    async def _already_approved(self, attempt: Attempt) -> bool:
        """Has the critic already approved this attempt?"""
        verdicts = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=1)
        if not verdicts:
            return False
        run = await self.store.get_run(attempt.run_id)
        approved, _ = await self._require_approved(run, attempt)
        return approved

    async def _drive_merge(self, run: Run, attempt: Attempt) -> None:
        """Re-enter the stages after `review` for an attempt that is already approved."""
        try:
            await self.advance(run, attempt, after="review")
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - a retried merge must not take the loop down
            log.exception("re-driving the merge of %s failed", attempt.id)
        finally:
            self._tasks.pop(attempt.id, None)

    async def _drive_critic(self, run: Run, attempt: Attempt) -> None:
        try:
            await self.run_critic(run, attempt)
        except asyncio.CancelledError:
            log.info("critic on %s cancelled (daemon shutdown)", attempt.id)
            raise
        except Exception:  # noqa: BLE001 - a broken critic must not take the loop down
            log.exception("critic failed on %s", attempt.id)
        finally:
            self._tasks.pop(attempt.id, None)

    # ------------------------------------------------- 7c. stale-base sweep (#408)

    #: The zone the merge stage's own `_ensure_up_to_date` updates from: the
    #: fix has landed, the branch is pushed, and nothing is mid-flight on it.
    #: A sweep that merged base into a `running` or `verifying` branch would
    #: move the ground out from under a live pod.
    _SWEEP_STATES: ClassVar[frozenset[State]] = frozenset({State.CI_WAIT, State.REVIEW, State.PUSHED})

    async def sweep_stale_prs(self, report: TickReport | None = None) -> int:
        """Merge the base into approved-and-green fleet PRs whose head fell behind (#408).

        The review feeder re-drives the merge stage only for attempts it still
        owns, and the merge stage updates a branch only from inside the merge
        itself — so a PR whose attempt the merge stage has *left* (parked after
        a hold, escalated, …) rots behind a moving base until a human updates
        it by hand: corner PR #2392 sat approved and green for 17 hours. This
        sweep is the same action from the loop instead of from inside an
        attempt, on the review feeder's cadence (every tick):

        * open, fleet-authored, mergeable PRs on the trigger repos,
        * carrying the fleet reviewer's approval on the current head,
        * whose head is behind base (`merge_base` lags the base tip)

        each get `POST /pulls/{n}/update?style=merge` — **merge, never
        rebase**: on this Gitea a rebase rewrites the head and invalidates
        the approval riding on it, which is exactly the treadmill that
        consumed the incident. The update moves the head, records a `rebase`
        ledger event, and an attempt in the post-fix zone goes to `ci_wait`,
        so the ordinary loop waits for CI and re-enters the merge stage.

        Bounded: at most `stale_prs.max_updates_per_tick` updates per tick,
        and a PR updated `stale_prs.park_after_updates` times without merging
        is parked with a comment naming the treadmill — a head that keeps
        falling behind a moving base is a human's decision, not a retry loop.
        """
        report = report or TickReport()
        if await self.is_draining() or await self.store.kv_get("paused", False):
            return 0
        budget = int(self.cfg.stale_prs.max_updates_per_tick)
        if budget <= 0:
            return 0
        park_after = int(self.cfg.stale_prs.park_after_updates)
        reviewer = self.cfg.gitea.reviewer_login
        author = self.cfg.gitea.bot_login

        # branch -> latest attempt, one query for the whole sweep (the store
        # lists by run_id, n, so a later attempt on the same branch wins).
        latest_by_branch: dict[str, Attempt] = {}
        for attempt in await self.store.list_attempts():
            if attempt.branch:
                latest_by_branch[attempt.branch] = attempt

        updated = 0
        for repo in self.cfg.repo_names:
            try:
                prs = await self.gitea.list_prs(repo, state="open")
            except Exception as exc:  # noqa: BLE001 - one unreadable repo must not stop the sweep
                log.warning("stale-base sweep: could not list PRs on %s: %s", repo, exc)
                continue
            for pr in prs:
                if pr.merged or pr.state != "open" or not pr.mergeable:
                    continue
                if pr.user != author or not pr.base_branch or not pr.merge_base:
                    continue
                attempt = latest_by_branch.get(pr.head_branch)
                if attempt is None or attempt.policy.paused:
                    continue
                run = await self.store.get_run(attempt.run_id)
                if run is None or run.repo != repo:
                    continue
                if attempt.state not in (self._SWEEP_STATES | TERMINAL_STATES):
                    continue  # mid-attempt: the merge stage owns that branch's freshness
                # behind base? `merge_base` lags the base tip — the same read
                # the merge stage's own `_base_freshness` makes.
                try:
                    base_sha = await self.gitea.branch_sha(repo, pr.base_branch)
                except Exception as exc:  # noqa: BLE001 - unreadable is not stale
                    log.warning("stale-base sweep: could not read %s's head on %s: %s", pr.base_branch, repo, exc)
                    continue
                if not base_sha or pr.merge_base == base_sha:
                    continue
                # the fleet reviewer's approval on the current head — the one
                # fact the merge stage cannot re-check once it has left the PR
                try:
                    reviews = await self.gitea.list_reviews(repo, pr.number)
                except Exception as exc:  # noqa: BLE001 - no review read, no update
                    log.warning("stale-base sweep: could not read reviews on %s#%s: %s", repo, pr.number, exc)
                    continue
                if not self._fleet_reviewer_approval(reviews, reviewer_login=reviewer, head_sha=pr.head_sha):
                    continue
                count = await self._stale_base_update_count(attempt, pr.number)
                if count >= park_after:
                    await self._park_stale_base_treadmill(run, attempt, pr, count)
                    continue
                if updated >= budget:
                    continue
                try:
                    ok = await self._merger_client().update_pr_branch(repo, pr.number, style="merge")
                except Exception as exc:  # noqa: BLE001 - one refused update must not stop the sweep
                    log.warning("stale-base sweep: update of %s#%s refused: %s", repo, pr.number, exc)
                    continue
                if not ok:
                    continue  # Gitea 409: nothing to update, the head was already current
                await self.store.add_event(
                    attempt.id,
                    EventKind.REBASE,
                    {
                        "attempt": attempt.id,
                        "run": run.id,
                        "reason": "stale-base sweep",
                        "base": pr.base_branch,
                        "pr": pr.number,
                        "style": "merge",
                        "swept": True,
                    },
                )
                if attempt.state in self._SWEEP_STATES:
                    # Re-enter the merge stage the ordinary way: wait for CI on
                    # the updated head, then the review feeder re-drives it.
                    await self.store.update_attempt_state(
                        attempt.id,
                        State.CI_WAIT,
                        reason=f"stale-base sweep: merged {pr.base_branch} into the branch; waiting for CI",
                    )
                    await self._comment(
                        run,
                        f"Stale-base sweep: `{pr.head_branch}` was behind `{pr.base_branch}`, so the fleet "
                        f"merged the base in (merge style — the approval on the head is preserved). "
                        "Merging again once CI is green on the updated head.",
                    )
                updated += 1
                log.info(
                    "stale-base sweep: %s#%s merged %s into the approved head (attempt %s)",
                    repo,
                    pr.number,
                    pr.base_branch,
                    attempt.id,
                )
        report.stale_prs_updated += updated
        return updated

    @staticmethod
    def _fleet_reviewer_approval(
        reviews: Sequence[Mapping[str, Any]], *, reviewer_login: str, head_sha: str
    ) -> bool:
        """The fleet reviewer's newest review on the PR is an approval bound to `head_sha`."""
        for review in reversed(list(reviews)):
            user = review.get("user") or {}
            if user.get("login") != reviewer_login:
                continue
            return review.get("state") == "approved" and review.get("commit_id") == head_sha
        return False

    async def _stale_base_update_count(self, attempt: Attempt, pr_number: int) -> int:
        """Base updates of this PR recorded on the attempt — the merge stage's
        `stale-base` merges and this sweep's updates alike are treadmill turns."""
        events = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.REBASE, limit=100)
        return sum(1 for e in events if e.payload.get("pr") == pr_number)

    async def _park_stale_base_treadmill(self, run: Run, attempt: Attempt, pr: Any, count: int) -> None:
        """A PR updated repeatedly without merging is a human's decision, once, loudly.

        A terminal attempt (already parked/declined) gets the comment and the
        ledger event and keeps its state; a live one is parked under
        `needs-human`. The `treadmill` ledger event dedupes: the sweep runs
        every tick and must say this exactly once per PR.
        """
        events = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.MERGE, limit=20)
        if any(e.payload.get("treadmill") and e.payload.get("pr") == pr.number for e in events):
            return
        reason = (
            f"stale-base treadmill: PR #{pr.number} updated {count} times against "
            f"a moving {pr.base_branch} without merging"
        )
        await self.store.add_event(
            attempt.id,
            EventKind.MERGE,
            {"pr": pr.number, "treadmill": True, "count": count, "reason": reason, "as": self.cfg.gitea.merger_login},
        )
        await self._comment(
            run,
            f"**Treadmill**: the fleet has now merged `{pr.base_branch}` into `{pr.head_branch}` {count} times "
            "without this PR landing — the base keeps moving. A human needs to decide: land it now "
            "(the head is up to date and approved) or close it.",
        )
        if attempt.state not in TERMINAL_STATES:
            await self._park(run, attempt, reason, None, label=NEEDS_HUMAN_LABEL)

    async def sweep_park_churn(self, report: TickReport | None = None) -> int:
        """Park budget-parked branches whose attempt chain stopped converging.

        A budget kill parks the tree as a WIP commit so the next attempt resumes
        it — the chain is how multi-hour work lands. But a chain whose parks
        rewrite each other, whose attempts die in setup, or that re-presents
        the same blockers is a retry loop, not progress. Every tick the sweep
        judges each branch's trailing window of `wip.carried` parks on four
        triggers — empty attempts, displacement/path oscillation, repeated
        located `[BLOCKING]` findings, repeated failing CI contexts — and parks
        the branch's latest attempt under `needs-human` with the evidence when
        any one fires.

        Bounded: at most `park_churn.max_parks_per_tick` parks per tick, one
        verdict per branch per attempt, and a branch the sweep cannot fully
        read is skipped rather than judged.
        """
        report = report or TickReport()
        if await self.is_draining() or await self.store.kv_get("paused", False):
            return 0
        cfg = self.cfg.park_churn
        budget = int(cfg.max_parks_per_tick)
        if budget <= 0:
            return 0

        # branch -> latest attempt, one query for the whole sweep (the store
        # lists by run_id, n, so a later attempt on the same branch wins).
        latest_by_branch: dict[str, Attempt] = {}
        for attempt in await self.store.list_attempts():
            if attempt.branch:
                latest_by_branch[attempt.branch] = attempt

        parked = 0
        for branch, judged, bound in await self._park_churn_windows(cfg.window):
            attempt = latest_by_branch.get(branch)
            if attempt is None or attempt.policy.paused:
                continue
            run = await self.store.get_run(attempt.run_id)
            if run is None or run.repo not in self.cfg.repo_names:
                continue
            if attempt.state not in (self._SWEEP_STATES | {State.PARKED}):
                # Mid-attempt the chain is still moving — judge it when it
                # rests; decided or landed (done, merged, declined, escalated)
                # converged or ended by definition and is never churn.
                continue
            if await self._park_churn_said(attempt, branch):
                continue
            try:
                verdict = await self._judge_park_churn(run, judged, bound)
            except Exception as exc:  # noqa: BLE001 - one unreadable branch must not stop the sweep
                log.warning("park-churn sweep: could not judge %s: %s", branch, exc)
                continue
            if verdict is None:
                continue  # progressing, watching, or unreadable — not stuck
            if parked >= budget:
                continue
            await self._park_park_churn(run, attempt, branch, verdict)
            parked += 1
            log.warning(
                "park-churn sweep: %s parked under needs-human (%s: %s)",
                branch,
                verdict.trigger,
                verdict.detail,
            )
        report.park_churn_parked += parked
        return parked

    async def _park_churn_windows(self, window: int) -> list[tuple[str, list[Event], str | None]]:
        """Trailing judged parks per branch plus the older bound park, if any.

        Each branch with 2+ parks yields its newest `window` parks oldest-first
        and, when the branch has an older park still, that park's SHA — the
        lower bound for the oldest judged attempt's commit walk. A park without
        a branch or SHA is not a savepoint and is ignored.
        """
        by_branch: dict[str, list[Event]] = {}
        for event in await self.store.list_events(kind=WIP_CARRIED_EVENT, limit=200):
            payload = event.payload or {}
            if not payload.get("branch") or not payload.get("sha"):
                continue
            bucket = by_branch.setdefault(payload["branch"], [])
            if len(bucket) < window + 1:
                bucket.append(event)
        out: list[tuple[str, list[Event], str | None]] = []
        for branch in sorted(by_branch):
            # newest first so far; the judged window is the newest `window`.
            newest = by_branch[branch][:window]
            if len(newest) < 2:
                continue
            judged = list(reversed(newest))
            bound = by_branch[branch][window].payload["sha"] if len(by_branch[branch]) > window else None
            out.append((branch, judged, bound))
        return out

    async def _judge_park_churn(
        self, run: Run, judged: list[Event], bound: str | None
    ) -> ParkChurnVerdict | None:
        """Judge one branch's window; `None` is progressing, watching, or unreadable."""
        cfg = self.cfg.park_churn
        repo = run.repo
        shas = [event.payload["sha"] for event in judged]
        if any(not sha for sha in shas):
            return None

        # Contributions: each park's own stats plus the fleet-authored
        # single-parent commits between it and the previous park. The oldest
        # judged park is fully bounded only when an older park exists; without
        # the bound its real commits are unknowable, so it can neither prove
        # nor disprove emptiness — incomplete data weakens a trigger here,
        # never strengthens one.
        contributions: list[tuple[int, bool]] = []
        touched: set[str] = set()
        prev: str | None = bound
        for event in judged:
            sha = event.payload["sha"]
            lines, files = await self._park_churn_contribution(repo, prev, sha)
            contributions.append((lines, prev is not None))
            touched |= files
            prev = sha
        path = sum(lines for lines, _ in contributions)

        # Displacement over the whole window, agent-touched files only — a
        # master merge landing between two parks moves the tree without moving
        # the work, and must not read as progress. The base is the older bound
        # park when there is one, so the oldest attempt's own landing counts.
        base = bound or shas[0]
        displacement = await self._park_churn_displacement(repo, base, shas[-1], touched)
        if displacement is None:
            return None
        efficiency = (displacement / path) if path else 0.0

        floor = int(cfg.empty_attempt_lines)
        pairs = list(zip(contributions, contributions[1:], strict=False))
        if any(a < floor and b < floor and bounded_a and bounded_b for (a, bounded_a), (b, bounded_b) in pairs):
            return ParkChurnVerdict(
                trigger="empty-attempts",
                detail=(
                    f"consecutive parks carried under {floor} lines each — "
                    "the budget went to setup and retries, not the fix"
                ),
                efficiency=efficiency,
                path_lines=path,
                displacement_lines=displacement,
                park_shas=tuple(shas),
            )
        if path >= int(cfg.min_path_lines) and efficiency < float(cfg.min_efficiency):
            return ParkChurnVerdict(
                trigger="oscillation",
                detail=(
                    f"net {displacement} lines over a {path}-line path "
                    f"(efficiency {efficiency:.2f} < {float(cfg.min_efficiency):.2f}) — "
                    "the attempts rewrote each other"
                ),
                efficiency=efficiency,
                path_lines=path,
                displacement_lines=displacement,
                park_shas=tuple(shas),
            )

        verdicts = await self.store.list_run_events(run.id, kind=EventKind.VERDICT, limit=2)
        if len(verdicts) >= 2:
            sigs = [self._blocking_signature((v.payload or {}).get("reason")) for v in verdicts]
            if sigs[0] is not None and sigs[0] == sigs[1]:
                return ParkChurnVerdict(
                    trigger="repeat-blockers",
                    detail=(
                        f"the newest two verdicts repeat the same {len(sigs[0])} "
                        "located [BLOCKING] finding(s)"
                    ),
                    efficiency=efficiency,
                    path_lines=path,
                    displacement_lines=displacement,
                    park_shas=tuple(shas),
                )

        if len(judged) >= int(cfg.window):
            failing: list[frozenset[str] | None] = []
            for sha in shas:
                status = await self.gitea.combined_status(repo, sha)
                if status.state in ("failure", "error"):
                    failing.append(
                        frozenset(
                            context
                            for context, state in status.contexts.items()
                            if state not in ("success", "skipped")
                        )
                    )
                else:
                    failing.append(None)
            if failing[0] and all(each == failing[0] for each in failing[1:]):
                contexts = ", ".join(f"`{c}`" for c in sorted(failing[0]))
                return ParkChurnVerdict(
                    trigger="repeat-ci",
                    detail=f"{contexts} failing on all {len(shas)} parks",
                    efficiency=efficiency,
                    path_lines=path,
                    displacement_lines=displacement,
                    park_shas=tuple(shas),
                )
        return None

    async def _park_churn_contribution(self, repo: str, prev: str | None, sha: str) -> tuple[int, set[str]]:
        """Added + deleted lines one park attempt put on the branch, and the files.

        The park commit's own stats plus fleet-authored single-parent commits
        between the previous park and this one, whose stats ride the walk.
        Merges and other authors' commits are the base moving — never the
        attempt working. A walk that omits the park itself is incomplete and
        raises, like any other partial read.
        """
        if prev is None:
            commit = await self.gitea.get_commit(repo, sha)
            return commit.lines, set(commit.files)
        walked = await self.gitea.compare(repo, prev, sha)
        if all(commit.sha != sha for commit in walked.commits):
            raise GiteaError(502, f"compare {prev}...{sha} omitted the park")
        lines = 0
        touched: set[str] = set()
        for commit in walked.commits:
            if len(commit.parents) != 1:
                continue
            if commit.author_name != GIT_AUTHOR_NAME and commit.author_email != GIT_AUTHOR_EMAIL:
                continue
            lines += commit.lines
            touched.update(commit.files)
        return lines, touched

    async def _park_churn_displacement(
        self, repo: str, base: str, head: str, touched: set[str]
    ) -> int | None:
        """Net added + deleted lines across the window on the touched files.

        The comparison carries no net diff on this Gitea, so the sweep reads
        both ends of each touched path and diffs them locally. A path missing
        at either end counts its known side whole. `None` is unreadable — too
        many files, too many bytes, or a blob that refused — and the branch is
        skipped, never half-judged.
        """
        if len(touched) > int(self.cfg.park_churn.max_displacement_files):
            log.warning("park-churn sweep: %s touches %d files, over the displacement cap", head, len(touched))
            return None
        displacement = 0
        spent = 0
        for path in sorted(touched):
            before = await self.gitea.file_content(repo, path, base)
            after = await self.gitea.file_content(repo, path, head)
            spent += len(before or b"") + len(after or b"")
            if spent > MAX_DISPLACEMENT_BYTES:
                log.warning("park-churn sweep: %s over the displacement byte cap", head)
                return None
            displacement += _diff_lines(before, after)
        return displacement

    @staticmethod
    def _blocking_signature(reason: str | None) -> tuple[tuple[str, str], ...] | None:
        """Located `[BLOCKING]` findings as a comparable signature, or `None`.

        Locations normalize to the bare path — line numbers shift as the code
        moves — and prose to digits-folded lowercase. A verdict with no located
        blockers has no signature: unlocated findings cannot gate, because a
        paraphrase match would teach pods to quote rather than to fix.
        """
        located = [f for f in blocking(parse_findings(reason)) if f.location]
        if not located:
            return None
        return tuple(sorted((f.location.split(":")[0], re.sub(r"\d+", "#", f.text.lower())) for f in located))

    async def _park_churn_said(self, attempt: Attempt, branch: str) -> bool:
        """Has this attempt already heard the churn verdict for this branch?"""
        events = await self.store.list_events(attempt_id=attempt.id, kind=PARK_CHURN_EVENT, limit=10)
        return any((event.payload or {}).get("branch") == branch for event in events)

    async def _park_park_churn(self, run: Run, attempt: Attempt, branch: str, verdict: ParkChurnVerdict) -> None:
        """A chain that stopped converging is a human's decision, once, loudly.

        A terminal attempt gets the comment and the ledger event and keeps its
        state; a live one is parked under `needs-human`.
        """
        reason = (
            f"park churn ({verdict.trigger}): {branch} parked {len(verdict.park_shas)} times "
            f"without converging — {verdict.detail}"
        )
        await self.store.add_event(
            attempt.id,
            PARK_CHURN_EVENT,
            {
                "branch": branch,
                "trigger": verdict.trigger,
                "detail": verdict.detail,
                "efficiency": round(verdict.efficiency, 3),
                "path_lines": verdict.path_lines,
                "displacement_lines": verdict.displacement_lines,
                "park_shas": list(verdict.park_shas),
            },
        )
        parks = ", ".join(f"`{sha[:12]}`" for sha in verdict.park_shas)
        await self._comment(
            run,
            f"**Park-churn**: `{branch}` has parked {len(verdict.park_shas)} times without converging "
            f"({verdict.trigger}: {verdict.detail}). Parks oldest first: {parks}; displacement "
            f"{verdict.displacement_lines} lines over a {verdict.path_lines}-line path "
            f"(efficiency {verdict.efficiency:.2f}). "
            "A human needs to decide: split the task so an attempt fits its budget, unblock the "
            "environment, or close it.",
        )
        if attempt.state not in TERMINAL_STATES:
            await self._park(run, attempt, reason, None, label=NEEDS_HUMAN_LABEL)

    async def run_critic(self, run: Run, attempt: Attempt) -> Verdict | None:
        """Run the critic pod and act on its verdict.

        Returns `None` when no verdict was recorded — the no-room wait and an
        interrupted critic (#256) leave the attempt in `review` for the next
        tick instead of parking it.
        """
        self._review_heads.pop(attempt.id, None)
        head = await self.review_head_sha(run, attempt)
        if head and await self.held_head_sha(run) == head:
            if not await self._evidence_hold_ready(run, attempt, head):
                return await self._refuse_unchanged_head(run, attempt, head)
        wf = self.workflow_for(run)
        stage = wf.stage("review") or fallback_workflow(wf.name).stage("review")
        pod = stage.pod or PodSpec(read_only=True)
        route = await self.store.get_route(run.repo, run.issue)
        risks = sorted(set(route.risk if route else []) & set(self.cfg.review_routing.paid_risks))
        paid_reason = ("risk requires paid review: " + ", ".join(risks)) if risks else ""
        escalation = await self.store.kv_get(f"review.escalation:{run.id}", {})
        if escalation.get("reason"):
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
            if pr and pr.head_sha == escalation.get("head_sha"):
                paid_reason = "operator escalation: " + escalation["reason"]
        # A cloud review costs a credit (spec 13b); at a zero balance the
        # explicit paid reason degrades to the local reviewer, visibly.
        paid_allowed = (
            not self.cfg.credits.enabled
            or (await self._credit_balance(attempt.model_name, attempt.prompt_version, attempt.area)) > 0
        )
        if paid_reason and not paid_allowed:
            await self.store.add_event(
                attempt.id,
                "review.waiting",
                {"reason": f"no credits for the review tier ({paid_reason}); required paid review remains withheld"},
            )
        model, harness_name, fell_back = await self.select_critic_model(
            pod, paid_reason=paid_reason, paid_allowed=paid_allowed, run=run
        )
        critic_prompt = wf.resolve_prompt(stage)
        author_stage = wf.stage(stage.independent_of or "fix")
        author_prompt_version = prompt_version(wf.resolve_prompt(author_stage) if author_stage else None)
        critic_prompt_version = prompt_version(critic_prompt)

        if model is None:
            # A full model plane is a busy night, not a verdict (#242): the
            # attempt stays `review` and the next tick picks it up again,
            # instead of "no room" being read as "the reviewer found nothing"
            # and parking a run a human then has to un-park. The wait is
            # bounded by `call_wall_s` — a reviewer that never becomes
            # available degrades to the advisory park, so it cannot hold a
            # review open forever.
            waited = await self._review_wait_s(attempt.id)
            if waited is not None and waited >= self.cfg.review_routing.call_wall_s:
                return await self._record_verdict(
                    run,
                    attempt,
                    Verdict.ADVISORY,
                    f"no reviewer model is available (waited {int(waited)}s for room)",
                    independent=False,
                )
            if waited is None:
                await self.store.add_event(attempt.id, "review.waiting", {"reason": "no reviewer model is available"})
            log.warning(
                "no reviewer model is available for %s%s; staying in review for the next tick",
                attempt.id,
                f" (waited {int(waited)}s of {self.cfg.review_routing.call_wall_s}s)" if waited is not None else "",
            )
            return None

        independent = model.name != (attempt.model_name or "") or critic_prompt_version != author_prompt_version
        local = await self._run_critic_pod(
            run, attempt, stage, pod, model, harness_name, critic_prompt, paid_reason=paid_reason
        )
        if escalation.get("reason"):
            await self.store.kv_set(f"review.escalation:{run.id}", {})
        if local.interrupted:
            # The critic reviewed nothing: not a verdict, and not grounds to
            # spend a paid escalation on (#256). Stay in `review`; the next
            # tick re-drives it.
            return await self._review_interrupted(run, attempt, local)
        verdict, reasons = local.verdict, local.reasons
        if (
            verdict in (None, Verdict.ADVISORY)
            and not paid_reason
            and paid_allowed
            and self.cfg.review_routing.paid_on_advisory
        ):
            paid_reason = "local reviewer could not judge: " + (reasons or "missing verdict")[:500]
            upgraded, upgraded_harness, _ = await self.select_critic_model(pod, paid_reason=paid_reason, run=run)
            if upgraded:
                await self.store.add_event(attempt.id, "review.escalation", {"reason": paid_reason})
                model, harness_name = upgraded, upgraded_harness
                paid = await self._run_critic_pod(
                    run, attempt, stage, pod, model, harness_name, critic_prompt, paid_reason=paid_reason
                )
                if paid.interrupted:
                    return await self._review_interrupted(run, attempt, paid)
                verdict, reasons = paid.verdict, paid.reasons
                independent = model.name != (attempt.model_name or "") or critic_prompt_version != author_prompt_version
        if verdict is None:
            # Only a critic that *ran to completion* may be read as "no
            # verdict line": the model finished and never said its verdict.
            # A crashed or interrupted pod takes the `_review_interrupted`
            # path above instead.
            verdict, reasons = Verdict.ADVISORY, reasons or "the critic returned no verdict line"
        if verdict is Verdict.APPROVED and not independent:
            verdict = Verdict.ADVISORY
            reasons = (
                f"{reasons}\n\n_Recorded as advisory: the critic ran the same configuration as the author "
                f"({model.name}, prompt {critic_prompt_version}), so it is not an independent review._"
            ).strip()
        reviewed_sha = self._review_heads.pop(attempt.id, None)
        if verdict is Verdict.APPROVED and independent:
            await self._approve_on_gitea(
                run, attempt, reasons, model=model.name, prompt=critic_prompt_version, reviewed_sha=reviewed_sha
            )
        return await self._record_verdict(
            run,
            attempt,
            verdict,
            reasons,
            independent=independent,
            model=model.name,
            prompt=critic_prompt_version,
            fell_back=fell_back,
            stage=stage,
            reviewed_sha=reviewed_sha,
        )

    async def _rebind_unchanged_review_inputs(self, attempt: Attempt, workspace: Path, sentinel: Sentinel) -> None:
        """A metadata-only head update preserves proof only for the identical tree/base."""
        from fleet.evidence import provenance, same_inputs

        base = sentinel.workspace.base if sentinel.workspace else DEFAULT_BASE_BRANCH
        current = await asyncio.to_thread(
            provenance, workspace, base, "", self.cfg.sandbox.docker_bin, self.cfg.sandbox.evidence_image()
        )
        if not current.get("clean"):
            return
        from fleet.evidence import is_infra_record

        seen: set[str] = set()
        for event in await self.store.list_events(attempt.id, kind=EventKind.EVIDENCE, limit=500):
            payload = event.payload
            kind = str(payload.get("type"))
            if kind in seen or is_infra_record(payload):
                continue
            seen.add(kind)
            old = payload.get("provenance") or {}
            if payload.get("ok") and old.get("clean") and same_inputs(old, current) and old != current:
                await self.store.add_event(
                    attempt.id, EventKind.EVIDENCE, {**payload, "provenance": current, "bound_from": event.id}
                )

    async def _review_interrupted(self, run: Run, attempt: Attempt, outcome: CriticOutcome) -> Verdict | None:
        """A critic that never ran to completion is not a verdict (#256).

        The attempt stays `review` and the next tick re-drives it — the same
        shape the no-room wait has (#246). The partial output is never parsed
        for a verdict line, and the retry is bounded by `call_wall_s`: a
        critic that keeps dying of infrastructure degrades to the
        operator-visible advisory park, tagged with its failure class so a
        review can be told from a crash, instead of spinning a new pod every
        tick forever.
        """
        waited = await self._review_clock_s(attempt.id, "review.interrupted")
        if not self._shutting_down and waited is not None and waited >= self.cfg.review_routing.call_wall_s:
            return await self._record_verdict(
                run,
                attempt,
                Verdict.ADVISORY,
                f"the critic kept failing for {int(waited)}s: {outcome.reasons[:500]}",
                independent=False,
                failure_class=outcome.failure_class,
            )
        await self.store.add_event(
            attempt.id,
            "review.interrupted",
            {
                "reason": outcome.reasons[:500],
                "failure_class": str(outcome.failure_class) if outcome.failure_class else None,
            },
        )
        log.warning(
            "critic on %s did not complete (%s); staying in review for the next tick",
            attempt.id,
            outcome.reasons[:200],
        )
        return None

    async def _approve_on_gitea(
        self,
        run: Run,
        attempt: Attempt,
        reasons: str,
        *,
        model: str,
        prompt: str | None,
        reviewed_sha: str | None,
    ) -> None:
        """Submit the critic's approval to Gitea as the reviewer identity.

        A verdict in fleet's ledger is invisible to branch protection. corner's
        master requires one approval from a whitelisted approver, so without
        this the merge stage is answered 405 "Does not have enough approvals"
        forever (#247). The token must belong to a *different* account than the
        PR's author: Gitea rejects a self-approval.

        Nothing here may fail the run. The verdict is already the fleet's own
        record; a Gitea that will not take the review only means the merge stage
        will be refused, which it handles.
        """
        global _REVIEWER_TOKEN_WARNED
        token = self.cfg.gitea.reviewer_token()
        if not token:
            if not _REVIEWER_TOKEN_WARNED:
                _REVIEWER_TOKEN_WARNED = True
                log.warning(
                    "no reviewer token: approvals cannot satisfy branch protection (set %s to a token for %r)",
                    self.cfg.gitea.reviewer_token_env,
                    self.cfg.gitea.reviewer_login,
                )
            return
        try:
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
            if pr is None:
                log.info("no open PR for %s; nothing to approve", attempt.branch)
                return
            head = reviewed_sha or pr.head_sha
            await self.gitea.with_token(token).submit_review(
                run.repo,
                pr.number,
                event="APPROVED",
                body=f"fleet critic ({model}@{prompt}): approved\n\n{reasons}"[:60000],
                commit_id=head,
            )
        except Exception as exc:  # noqa: BLE001 - an unapproved PR is a refused merge, not a failed run
            log.warning("could not submit the critic's approval for %s: %s", attempt.id, exc)
            return
        await self.store.add_event(
            attempt.id,
            EventKind.REVIEW,
            {"pr": pr.number, "head_sha": head, "event": "APPROVED", "as": self.cfg.gitea.reviewer_login},
        )

    async def review_head_sha(self, run: Run, attempt: Attempt) -> str | None:
        """The head the critic is about to read — the PR's, best effort (#197).

        Gitea's PR head is the right anchor rather than the workspace's: it is
        what a merge would land, and it is the thing that did *not* move in
        corner#1519. An unavailable Gitea means an unpinned verdict, which is
        the pre-#197 behaviour and never blocks on its own.
        """
        if not attempt.branch:
            return None
        try:
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch)
        except Exception as exc:  # noqa: BLE001 - no sha is worse than no review, but not by much
            log.warning("could not read the PR head for %s: %s", attempt.id, exc)
            return None
        return (getattr(pr, "head_sha", "") or None) if pr is not None else None

    async def held_head_sha(self, run: Run) -> str | None:
        """The head a standing hold is pinned to, or `None` (#197).

        Only the run's *newest* verdict counts: a hold that a later review of a
        newer head cleared is history, not a standing objection.
        """
        events = await self.store.list_run_events(run.id, kind=EventKind.VERDICT, limit=1)
        if not events:
            return None
        payload = events[0].payload
        if payload.get("verdict") != str(Verdict.HELD):
            return None
        return str(payload.get("head_sha") or "") or None

    async def _refuse_unchanged_head(self, run: Run, attempt: Attempt, head_sha: str) -> Verdict:
        """A hold stands at this exact head: park instead of reviewing it again.

        Spending a second review on a head that has not moved buys nothing — the
        critic has already read this code — and an approval on it would clear a
        hold the change never answered. Parking is visible, costs no tokens, and
        the next push (a real fix) moves the head and lets the critic back in.
        """
        verdicts = await self.store.list_run_events(run.id, kind=EventKind.VERDICT, limit=1)
        evidence_only = bool(verdicts and self._is_evidence_only_hold(verdicts[0].payload.get("reason", "")))
        if evidence_only:
            reason = f"held at {head_sha[:12]}: evidence correction has not established readiness for another review"
            message = (
                f"Not re-reviewing `{head_sha[:12]}` yet: correct the outstanding evidence or resolve the "
                "reviewer's objection to already-verified evidence. An evidence-only correction needs no new commit."
            )
        else:
            reason = f"held at {head_sha[:12]} and the head has not moved: only a review of a newer head clears it"
            message = (
                f"Not re-reviewing `{head_sha[:12]}`: the standing review hold was written about this exact head. "
                "Push a change and the critic reviews it again."
            )
        await self._comment(run, message)
        await self._park(run, attempt, reason, None, label=HELD_LABEL)
        return Verdict.HELD

    async def _run_critic_pod(
        self,
        run: Run,
        attempt: Attempt,
        stage: Any,
        pod: PodSpec,
        model: Any,
        harness_name: str,
        prompt: Any,
        *,
        paid_reason: str = "",
        workspace_suffix: str = ".review",
    ) -> CriticOutcome:
        """Read-only pod against the pushed branch; its policy is the stage's tool list.

        Every ending where the critic did not run to completion is returned
        with `interrupted=True` (#256): a paused review, a paid review that
        could not start, a pod that crashed. `run_critic` re-drives those on
        the next tick instead of reading them as a verdict.
        """
        before = await self.store.get_policy(attempt.id)
        if before.paused or await crew_blocker(self.store, run):
            return CriticOutcome(None, "review paused by operator or crew policy", interrupted=True)
        routing = self.cfg.review_routing
        paid = harness_name == "claude-code" or model.name != self.cfg.models.ic and str(model.tier) == "review"
        # A stage may widen its own call cap (fleet#302): a fan-out review is one
        # harness call and dozens of model calls. Run and day caps still apply.
        cap = pod.call_tokens or (routing.paid_call_tokens if paid else routing.local_call_tokens)
        call_id = f"review:{attempt.id}:{uuid.uuid4().hex}"
        harness = None
        if paid:
            ok, why = await self._require_ci_green(run, attempt)
            if not ok:
                return CriticOutcome(None, f"paid review not ready: {why}", interrupted=True)
            ok, why = await self._prepare_review_evidence(run, attempt)
            if not ok:
                return CriticOutcome(None, f"paid review not ready: {why}", interrupted=True)
            try:
                harness = self.critic_factory(attempt, pod.model_copy(update={"harness": harness_name}))
                if hasattr(harness, "preflight"):
                    ready, why = await harness.preflight()
                    if not ready:
                        return CriticOutcome(None, f"paid review not ready: {why}", interrupted=True)
            except Exception as exc:  # noqa: BLE001 - no provider call or reservation yet
                return CriticOutcome(None, f"paid review not ready: {exc}", interrupted=True)
            root = await self.store.crew_root(run.id)
            if not await self.store.reserve_paid_call(
                call_id,
                attempt.id,
                root,
                cap,
                routing.paid_day_tokens,
                routing.paid_run_tokens,
                paid_reason or "operator configured paid-first review",
                model=model.name,
                provider=harness_name,
            ):
                return CriticOutcome(None, "paid review allowance exhausted; no provider call made", interrupted=True)
            # A cloud review is a credit spend (spec 13b), debited once the
            # paid allowance actually accepted the call.
            async with self.store.transaction() as conn:
                await conn.execute("SELECT pg_advisory_xact_lock(hashtext('fleet:credits'))")
                if self.cfg.credits.enabled and await self._credit_balance(*self._credit_key(attempt)) <= 0:
                    return CriticOutcome(None, "review credits exhausted; no provider call made", interrupted=True)
                await self._credit_move(attempt.id, self._credit_key(attempt), -1, "review_tier")
        started = datetime.now(UTC)
        initial = await self.store.get_attempt(attempt.id)
        # Empty policy.tools means unrestricted to the dispatcher. A reviewer
        # always gets a concrete, read-only list, including for old workflows.
        review_tools = [name for name in (pod.tools or CRITIC_TOOLS) if name in REVIEW_TOOLS]
        if harness_name == "claude-code" and not self.cfg.sandbox.enabled:
            # Claude runs on the host. Without a container sandbox, arbitrary
            # shell through tests.run/build.run would bypass its native read-only tool
            # restriction, so it reads CI evidence instead. With one enabled,
            # the sentinel gives the critic an exec-only pod and tests.run
            # executes in it (#88).
            review_tools = [name for name in review_tools if name not in {"tests.run", "build.run"}]
        if not review_tools:
            review_tools = ["git.status", "review.verdict"]
        reviewer_policy = before.model_copy(
            update={
                "tools": review_tools,
                "tokens": cap,
                "enforce_usage": True,
                "review_session": call_id,
                "wall_s": min(before.wall_s or routing.call_wall_s, routing.call_wall_s),
            }
        )
        sentinel = None
        try:
            sentinel = self.sentinel_factory()
            # begin_shutdown must mark critics as well as implementation pods.
            self._sentinels[attempt.id] = sentinel
            sentinel.shutting_down = self._shutting_down
            if harness is None:
                harness = self.critic_factory(attempt, pod.model_copy(update={"harness": harness_name}))
            route = await self.store.get_route(run.repo, run.issue)
            # Push can bind evidence after the earlier verify snapshot. A
            # retried critic must see today's gaps, not the old held review's.
            verified, why = await self._prepare_review_evidence(run, attempt)
            gaps = evidence_gaps(why)
            await self._record_review_evidence(run, attempt, gaps, why, verified=verified)
            await self.store.set_policy(attempt.id, reviewer_policy, by="fleet:review")
            leased = await self._acquire_model_lease(attempt, run, model, self.reservation("review"), state=None)
            if leased is None:
                return CriticOutcome(None, "waiting for model capacity reserved for urgent work", interrupted=True)
            result = await self._run_review_with_lease(
                sentinel,
                run,
                attempt,
                model=model,
                harness=harness,
                route=route,
                prompt_path=prompt,
                read_only=True,
                workspace_suffix=workspace_suffix,
                pod=pod,
            )
            if result.outcome == Outcome.DONE and not result.interrupted and result.workspace:
                await self._rebind_unchanged_review_inputs(attempt, result.workspace, sentinel)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.exception("critic pod failed on %s", attempt.id)
            return CriticOutcome(
                None,
                f"the critic pod failed: {exc}",
                interrupted=True,
                failure_class=FailureClass.INFRA if isinstance(exc, LeaseLost) else None,
            )
        finally:
            if sentinel is not None and self._sentinels.get(attempt.id) is sentinel:
                self._sentinels.pop(attempt.id, None)
            await self.lease.release(attempt.id, reason="review done")
            # Preserve a pause or permission change made during the review.
            current = await self.store.get_policy(attempt.id)
            changes = {
                key: value
                for key, value in current.model_dump().items()
                if value != reviewer_policy.model_dump()[key] and key != "review_session"
            }
            restored = before.model_copy(update=changes)
            await self.store.set_policy(attempt.id, restored, by="fleet:review-restore")
            if paid:
                final = await self.store.get_attempt(attempt.id)
                usage = (final.tokens_in + final.tokens_out + final.tokens_cache) - (
                    initial.tokens_in + initial.tokens_out + initial.tokens_cache
                )
                await self.store.finish_paid_call(
                    call_id,
                    usage or None,
                    tokens_in=max(0, final.tokens_in - initial.tokens_in),
                    tokens_out=max(0, final.tokens_out - initial.tokens_out),
                    tokens_cache=max(0, final.tokens_cache - initial.tokens_cache),
                )
            with contextlib.suppress(Exception):
                await sentinel.cleanup(pushed=True)
        if self._shutting_down or (sentinel is not None and sentinel.shutting_down):
            return CriticOutcome(
                None, "interrupted: fleetd shutdown", interrupted=True, failure_class=FailureClass.INFRA
            )
        if result.interrupted or result.failure_class is not None or result.outcome != Outcome.DONE:
            # The critic pod did not finish a review (fleetd stopped it, it
            # crashed, it was interrupted). Its partial output is never parsed
            # for a verdict line — a failed reviewer has not reviewed (#256).
            return CriticOutcome(
                None,
                f"the critic pod failed ({result.failure_class or result.outcome}): {result.reason}",
                interrupted=True,
                failure_class=result.failure_class,
            )
        records = await self.store.list_events(attempt.id, kind="review.result", since=started, limit=None)
        matching = [
            e.payload
            for e in records
            if e.payload.get("head_sha") == result.head_sha and e.payload.get("session") == call_id
        ]
        if matching:
            verdicts = {p["verdict"] for p in matching}
            if len(verdicts) != 1:
                # It ran to completion and contradicted itself: the model's
                # fault, not a crash — a reviewer that said both has not
                # reviewed, and the caller may treat that as "could not judge".
                return CriticOutcome(None, "critic recorded conflicting structured verdicts")
            self._review_heads[attempt.id] = result.head_sha
            return CriticOutcome(Verdict(matching[0]["verdict"]), matching[0]["reason"])
        verdict, reason = parse_verdict(result.summary)
        if verdict:
            self._review_heads[attempt.id] = result.head_sha
            await self.store.add_event(
                attempt.id,
                "review.result",
                {
                    "verdict": str(verdict),
                    "reason": reason,
                    "head_sha": result.head_sha,
                    "source": "legacy final line",
                },
            )
        # Ran to completion and said no verdict: the "no verdict line" case,
        # which the caller parks as advisory (the model's formatting, not a
        # crash).
        return CriticOutcome(verdict, reason)

    async def _run_review_with_lease(self, sentinel, run, attempt, **kwargs) -> SentinelResult:
        """Keep the review lease alive during clone/container setup as well as inference."""
        task = asyncio.create_task(
            sentinel.run_attempt(run, attempt, budget=self.workflow_for(run).pod_budget, **kwargs)
        )
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=self.lease.heartbeat_interval_s)
                if done:
                    return task.result()
                if await self.lease.heartbeat(attempt.id) is None:
                    raise LeaseLost(f"review lease lost for {attempt.id}")
        finally:
            if not task.done():
                task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    async def _record_verdict(
        self,
        run: Run,
        attempt: Attempt,
        verdict: Verdict,
        reasons: str,
        *,
        independent: bool,
        model: str | None = None,
        prompt: str | None = None,
        fell_back: bool = False,
        stage: Any | None = None,
        reviewed_sha: str | None = None,
        head_sha: str | None = None,
        failure_class: FailureClass | None = None,
    ) -> Verdict:
        """Write the verdict, comment it on the issue, and do what it says.

        `failure_class` is set only when the verdict was produced by a failure
        rather than by a review — the deadline park after repeated critic
        crashes (#256) — so an operator can tell a review from a crash.
        """
        reviewed_sha = reviewed_sha or head_sha
        verification = await self.store.list_events(attempt.id, kind=EventKind.VERIFY, limit=1)
        evidence_verified = bool(verification and verification[0].payload.get("outcome") == "passed")
        await self.store.add_event(
            attempt.id,
            EventKind.VERDICT,
            {
                "attempt": attempt.id,
                "run": run.id,
                "verdict": str(verdict),
                # Persist every finding so retries and daemon restarts retain
                # the complete review, including blockers near the end.
                "reason": reasons,
                "independent": independent,
                "critic_model": model,
                "critic_prompt": prompt,
                "head_sha": reviewed_sha,
                "fallback": fell_back,
                "evidence_verified": evidence_verified,
                "failure_class": str(failure_class) if failure_class else None,
            },
        )
        if verdict is Verdict.HELD:
            # A held verdict burns a credit on top of the merit score's −2
            # (spec 13b): the view's `burned` column reads this debit.
            await self._credit_move(attempt.id, self._credit_key(attempt), -1, "held_verdict")
        await self._comment(
            run,
            "\n".join(
                [
                    f"Review: **{verdict}**"
                    + (f" of `{reviewed_sha[:12]}`" if reviewed_sha else "")
                    + (f" — critic `{model}` / `{prompt}`" if model else "")
                    + ("" if independent else " (same configuration as the author: advisory only)"),
                    "",
                    reasons or "_no reasons given_",
                ]
            ),
        )
        action = (stage.verdicts if stage else {}).get(str(verdict)) or DEFAULT_VERDICT_ACTIONS[str(verdict)]
        if action == "merge":
            await self.advance(run, attempt, after="review")
        elif action == "fix":
            await self._hold(run, attempt, reasons, stage)
        else:
            await self._park(run, attempt, f"review advisory: {reasons[:200]}", None, label=ADVISORY_LABEL)
        return verdict

    async def _repair_unbound_evidence(self, run: Run, attempt: Attempt, gaps: list[str]) -> bool:
        """Re-run the last evidence commands against frozen HEAD. Do not commit.

        A critic hold whose only problem is unbound `tests-red-green` / `build-log`
        used to start a new author. That is the 24-of-25-holds leak: the tree was
        already correct. Tests may replace this with `evidence_repair`.
        """
        hook = getattr(self, "evidence_repair", None)
        if callable(hook):
            return bool(await hook(run, attempt, gaps))
        return await self._replay_evidence_tools(run, attempt, gaps)

    async def _replay_evidence_tools(self, run: Run, attempt: Attempt, gaps: list[str]) -> bool:
        """Replay governed evidence tools in an immutable checkout's exec pod."""
        policy = await self.store.get_policy(attempt.id)
        if policy.paused or await self.store.kv_get("paused", False) or await self.is_draining():
            return False
        if not self.cfg.sandbox.enabled:
            log.info("evidence repair skipped for %s: no container sandbox", attempt.id)
            return False
        from fleet.evidence import is_infra_record, localize_command

        commands: dict[str, str] = {}
        seen: set[str] = set()
        needed = {"tests-red-green": "tests.run", "build-log": "build.run"}
        # The command that produced the evidence is the one to replay: the
        # newest `tests.run` call can be a reviewer's own check, which passes
        # on base and so can never re-form a red/green pair.
        for event in await self.store.list_events(attempt.id, kind=EventKind.EVIDENCE, limit=500):
            payload = event.payload
            tool = needed.get(str(payload.get("type")))
            if tool is None or tool in seen or is_infra_record(payload):
                continue
            seen.add(tool)
            cmd = str(payload.get("cmd") or "")
            if payload.get("ok") and cmd and (not policy.tools or tool in policy.tools):
                commands[tool] = cmd
        seen = set(commands)
        # list_events is newest first. Never fall back from a truncated newest
        # command to an obsolete one. New tool events retain the full command.
        for event in await self.store.list_events(attempt.id, kind=EventKind.TOOL_CALL, limit=500):
            payload = event.payload
            tool = str(payload.get("tool") or "")
            if tool not in {"tests.run", "build.run"} or tool in seen or payload.get("ok") is not True:
                continue
            seen.add(tool)
            args = payload.get("args") or {}
            cmd = str(payload.get("cmd") or args.get("cmd") or "")
            if cmd and (payload.get("cmd") or not cmd.endswith("…")) and (not policy.tools or tool in policy.tools):
                commands[tool] = cmd
        # A recorded `cd <the attempt's own worktree>` would fail in this
        # separate checkout before anything ran; replay from its root instead.
        selected = {
            kind: localize_command(commands[tool], self.cfg.node.workdir, attempt.id)
            for kind, tool in needed.items()
            if kind in gaps and tool in commands
        }
        if not selected:
            return False
        box = None
        ws = None
        try:
            from fleet.mcp_tools import HANDLERS
            from fleet.mcp_tools.context import ToolContext
            from fleet.sandbox import build as build_sandbox

            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
            if pr is None:
                return False
            # A swept author workspace is not a reason to lose the repair.
            # Provision a separate checkout and never merge master into it.
            ws = await self.sentinel_factory().provision(
                run, attempt, branch=attempt.branch or "", suffix=".evidence", update_base=False
            )
            if ws.start_sha != pr.head_sha:
                log.info("evidence repair skipped for %s: PR head moved", attempt.id)
                return False
            box = build_sandbox(
                self.cfg.sandbox, attempt_id=attempt.id + ".evidence", workspace=ws.path,
                dsh_home=ws.dsh_home, read_only=True, exec_only=True, image=self.cfg.pod_image(run.repo),
            )
            await box.start()
            ctx = ToolContext(
                store=self.store, attempt_id=attempt.id, workdir=ws.path, base=ws.base,
                repo=run.repo, branch=attempt.branch or "", issue=int(run.issue or 0),
                gitea=self.gitea, handlers=HANDLERS, fences=self.cfg.fences_for(run.repo),
                sandbox_container=box.id, sandbox_docker=self.cfg.sandbox.docker_bin,
                sandbox_image=getattr(box, "image", ""), sandbox_uid=getattr(box, "uid", None),
                sandbox_gid=getattr(box, "gid", None), sandbox_required=True, readonly_workspace=True,
                cmd_timeout_s=max(60, min(900, int(self.cfg.budgets.per_run.wall_s or 900))),
            )
            wrote: list[str] = []
            infra: dict[str, str] = {}
            env_classes = {str(FailureClass.INFRA), str(FailureClass.HARNESS)}
            for kind, cmd in selected.items():
                # Recheck the global pause between commands; call() separately
                # enforces the current attempt policy and records each result.
                if await self.store.kv_get("paused", False) or await self.is_draining():
                    break
                if kind == "tests-red-green":
                    red = await ctx.call("tests.run", {"cmd": cmd, "against": "base"})
                    if not red.get("counts_as_red"):
                        if red.get("failure_class") in env_classes:
                            infra[kind] = str(red.get("reason") or red.get("red_excluded_reason") or "")[:300]
                        continue
                    if await self.store.kv_get("paused", False) or await self.is_draining():
                        break
                    result = await ctx.call("tests.run", {"cmd": cmd, "against": "branch"})
                else:
                    result = await ctx.call("build.run", {"cmd": cmd})
                if result.get("passed") and result.get("evidence") == kind:
                    wrote.append(kind)
                elif result.get("failure_class") in env_classes:
                    infra[kind] = str(result.get("reason") or "")[:300]
            await self.store.add_event(
                attempt.id, EventKind.VERIFY,
                {"attempt": attempt.id, "run": run.id, "gaps": gaps,
                 "outcome": "repair-ran", "wrote": wrote, "infra": infra, "head_sha": pr.head_sha},
            )
            return set(gaps).issubset(wrote)
        except Exception as exc:  # noqa: BLE001 - a failed repair must not take the critic down
            log.warning("evidence repair failed for %s: %s", attempt.id, exc)
            return False
        finally:
            if box is not None:
                with contextlib.suppress(Exception):
                    await box.stop()
            if ws is not None:
                await asyncio.to_thread(shutil.rmtree, ws.path, ignore_errors=True)
                await asyncio.to_thread(shutil.rmtree, ws.dsh_home, ignore_errors=True)

    async def _last_replay(self, attempt: Attempt) -> Event | None:
        """The newest host-side evidence replay on this attempt, if any."""
        for event in await self.store.list_events(attempt.id, kind=EventKind.VERIFY, limit=50):
            if event.payload.get("outcome") == "repair-ran":
                return event
        return None

    async def _replayed_recently(self, attempt: Attempt, head: str | None, gaps: list[str]) -> bool:
        """The same replay already ran at this head moments ago and closed nothing.

        A review waiting for model capacity re-enters `_prepare_review_evidence`
        every tick; on run 3c32 that replayed an identical `uv sync` + build ten
        times in twenty minutes. Replay is deterministic enough that repeating
        it within `EVIDENCE_REPLAY_COOLDOWN_S` at an unchanged head buys nothing.
        """
        last = await self._last_replay(attempt)
        if last is None or not head or last.payload.get("head_sha") != head:
            return False
        if set(last.payload.get("gaps") or []) != set(gaps) or last.payload.get("wrote"):
            return False
        return self._age_s(last.ts.isoformat()) < EVIDENCE_REPLAY_COOLDOWN_S

    async def _hold_saw_verified_evidence(self, run: Run) -> bool:
        """The newest verdict was written with evidence already passing (a substantive objection)."""
        events = await self.store.list_run_events(run.id, kind=EventKind.VERDICT, limit=1)
        return bool(events) and events[0].payload.get("evidence_verified") is True

    async def _infra_gaps(self, attempt: Attempt, head: str | None) -> dict[str, str]:
        """Gaps the latest replay at `head` could not close only because of the environment."""
        last = await self._last_replay(attempt)
        if last is None or not head or last.payload.get("head_sha") != head:
            return {}
        infra = dict(last.payload.get("infra") or {})
        remaining = [g for g in (last.payload.get("gaps") or []) if g not in (last.payload.get("wrote") or [])]
        return infra if remaining and all(g in infra for g in remaining) else {}

    def _is_evidence_only_hold(self, reasons: str) -> bool:
        """Only explicitly identified evidence objections qualify; unknown holds stand."""
        def evidence(text: str) -> bool:
            text = text.lower()
            return any(term in text for term in (
                "evidence gate", "evidence-only", "evidence only", "evidence binding only",
                "missing evidence", "not bound to the final commit", "no current workspace provenance",
            ))

        findings = blocking(parse_findings(reasons))
        if findings:
            return all(not finding.location and evidence(finding.text) for finding in findings)
        return evidence(reasons)

    async def _prepare_review_evidence(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        """Refresh derived checks and replay stale commands before spending a review.

        A daemon base merge changes the whole tested tree. Never relabel old
        evidence: use a separate frozen checkout and the governed command tools.
        """
        route = await self.store.get_route(run.repo, run.issue)
        stage = self.workflow_for(run).stage("verify")
        ok, why = await self.verify_gates(attempt, None, route, stage=stage)
        if ok:
            return ok, why
        if (await self.store.get_policy(attempt.id)).paused or await self.store.kv_get("paused", False):
            return False, "evidence repair paused"
        if await self.is_draining() or await crew_blocker(self.store, run):
            return False, "evidence repair paused by drain or crew policy"
        ws = None
        try:
            # No author tree is edited; provision does not merge or push this branch.
            ws = await self.sentinel_factory().provision(
                run, attempt, branch=attempt.branch or "", suffix=".verify", update_base=False
            )
            ok, why = await self.verify_gates(
                attempt, None, route, stage=stage, workspace=ws.path, workspace_base=ws.base
            )
            gaps = evidence_gaps(why)
            if gaps and not await self._replayed_recently(attempt, ws.start_sha, gaps):
                await self._repair_unbound_evidence(run, attempt, gaps)
                ok, why = await self.verify_gates(
                    attempt, None, route, stage=stage, workspace=ws.path, workspace_base=ws.base
                )
            return ok, why
        except Exception as exc:  # noqa: BLE001 - unavailable proof never clears a gate
            log.warning("review evidence preparation failed for %s: %s", attempt.id, exc)
            return False, f"checklist inputs unavailable: {exc}"
        finally:
            # A frozen checkout is an input, not a workspace: nothing resumes
            # from it, and the ones left behind were 650 MB of `.git` each.
            if ws is not None:
                await asyncio.to_thread(shutil.rmtree, ws.path, ignore_errors=True)
                await asyncio.to_thread(shutil.rmtree, ws.dsh_home, ignore_errors=True)

    async def _evidence_hold_ready(self, run: Run, attempt: Attempt, head: str) -> bool:
        """A corrected evidence-only hold may receive a new independent review.

        No label edit, requeue, unchanged failed verification or code objection
        qualifies. The hold remains in the ledger until the critic clears it.
        """
        events = await self.store.list_run_events(run.id, kind=EventKind.VERDICT, limit=1)
        if not events:
            return False
        held = events[0]
        # A reviewer who already saw passing evidence has a substantive objection;
        # repeating the same successful verification buys no new review.
        if held.payload.get("evidence_verified") is True:
            return False
        if held.payload.get("head_sha") != head or not self._is_evidence_only_hold(held.payload.get("reason", "")):
            return False
        ok, why = await self._prepare_review_evidence(run, attempt)
        await self._record_review_evidence(run, attempt, evidence_gaps(why), why, verified=ok)
        if not ok or await self.review_head_sha(run, attempt) != head:
            return False
        await self.store.add_event(
            attempt.id, "review.evidence-repaired",
            {"hold_event": held.id, "head_sha": head,
             "reason": "current evidence verified; independent review required"},
        )
        return True

    async def _hold(
        self,
        run: Run,
        attempt: Attempt,
        reasons: str,
        stage: Any | None,
        *,
        kind: EventKind | str = EventKind.VERDICT,
    ) -> None:
        """A held review sends the author back in at `n+1`, up to `max_holds`.

        `kind` is the event kind whose holds count against this stage's budget:
        the adversary keeps its own ledger, so a run held once by each reviewer
        has one hold against each and not two against the critic.
        """
        if kind == EventKind.VERDICT and self._is_evidence_only_hold(reasons):
            head = await self.review_head_sha(run, attempt)
            # One deterministic repair per held verdict; it never changes the
            # commit or grants approval. Unrepairable gaps stay visible.
            if head and await self._evidence_hold_ready(run, attempt, head):
                await self.store.update_attempt_state(
                    attempt.id, State.REVIEW, reason="evidence repaired at the held head; awaiting independent review"
                )
            elif not await self._hold_saw_verified_evidence(run) and (infra := await self._infra_gaps(attempt, head)):
                # The replay could not run the recorded commands (swept
                # worktree, missing toolchain): an infrastructure error, not a
                # result. The fleet re-runs it with a fresh worktree instead of
                # parking it for a human, bounded by the attempt ceiling.
                detail = "; ".join(f"{kind}: {why}" for kind, why in sorted(infra.items()))
                await self._consume_attempt(
                    run, attempt, f"evidence re-run after an infrastructure error ({detail})"[:500],
                    FailureClass.INFRA,
                )
            else:
                await self._park(run, attempt, f"evidence repair required: {reasons[:300]}", None, label=HELD_LABEL)
            return
        max_holds = stage.max_holds if stage is not None else 2
        holds = len(
            [
                e
                for e in await self.store.list_run_events(run.id, kind=kind, limit=100)
                if e.payload.get("verdict") == str(Verdict.HELD)
            ]
        )
        # max_holds counts recorded holds, including this one.
        if holds >= max_holds:
            await self._park(
                run, attempt, f"held {holds} times (max {max_holds}): {reasons[:200]}", None, label=HELD_LABEL
            )
            return
        await self._consume_attempt(run, attempt, f"review held: {reasons[:200]}", None)

    async def _landing_blocker(self, run: Run, attempt: Attempt) -> str | None:
        if (await self.store.get_policy(attempt.id)).paused or await self.store.kv_get("paused", False):
            return "landing is deliberately paused"
        return await crew_blocker(self.store, run)

    async def merge_requirements(self, run: Run, attempt: Attempt, stage: Any | None = None) -> tuple[bool, str]:
        """Check each named requirement of the `merge` stage (spec §8b)."""
        blocker = await self._landing_blocker(run, attempt)
        if blocker:
            return False, blocker
        if run.overrides.get("crew_inputs"):
            pending = await self.store.pending_input_handoffs(run.id)
            if pending:
                return False, "pending dependency handoffs: " + ", ".join(str(p) for p in pending)
        required = list(stage.requires) if stage is not None and stage.requires else list(DEFAULT_MERGE_REQUIRES)
        for name in required:
            check = getattr(self, f"_require_{name}", None)
            if check is None:
                log.info("merge requirement %r has no check; treating as unmet", name)
                return False, f"unknown requirement {name}"
            ok, why = await check(run, attempt)
            if not ok:
                return False, why
        return True, ""

    async def _head_is_reviewed(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        """The head about to be merged is the head a review actually read (#197).

        Two refusals, both unconditional — they are not part of the workflow's
        `requires` list, because no workflow may opt out of them:

        * the newest verdict is `held`. A hold is an objection to the change,
          and nothing but a newer review clears it; a label edit, a body edit or
          a re-queue must not walk the run past it (corner#1519).
        * the newest verdict names a head that is no longer the PR's head. The
          review is then about code that is not what would land.

        A verdict written before this field existed carries no head, and a Gitea
        that will not answer gives us none either; neither is treated as a
        mismatch, because refusing to merge on missing evidence of a *pin* would
        park every run in flight the day this ships.
        """
        verdicts = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=1)
        if not verdicts:
            return False, "no review verdict"
        payload = verdicts[0].payload
        if payload.get("verdict") == str(Verdict.HELD):
            return False, "the review held this change and no newer review has cleared it"
        reviewed_sha = str(payload.get("head_sha") or "")
        if not reviewed_sha:
            return False, "review has no verified head"
        current = await self.review_head_sha(run, attempt)
        if not current:
            return False, "current PR head is unavailable"
        if current != reviewed_sha:
            return False, f"the reviewed head {reviewed_sha[:12]} is no longer the PR head {current[:12]}"
        return True, ""

    async def _require_approved(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        verdicts = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=10)
        if not verdicts:
            return False, "no review verdict"
        payload = verdicts[0].payload
        if payload.get("verdict") != str(Verdict.APPROVED):
            return False, f"the review verdict is {payload.get('verdict')}"
        if not payload.get("independent"):
            return False, "the review was not independent of the author"
        pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
        if pr is None or not payload.get("head_sha") or payload["head_sha"] != pr.head_sha:
            return False, "review is not bound to the current PR head"
        return True, ""

    async def _require_adversary_approved(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        """`adversary_approved` (#199.3): met for free outside the risk class.

        Inside it, an adversarial verdict has to exist, be `approved`, and be a
        second opinion — an approval recorded as advisory (same configuration as
        the first critic, or no counted cohort behind an id rewrite) does not
        merge.
        """
        route = await self.store.get_route(run.repo, run.issue)
        trigger = await self.adversary_trigger(run, attempt, route)
        if trigger is None:
            return True, ""
        events = await self.store.list_events(attempt_id=attempt.id, kind=ADVERSARY_VERDICT_EVENT, limit=10)
        if not events:
            return False, f"no adversarial review, and {trigger.describe()} requires one"
        payload = events[0].payload
        if payload.get("verdict") != str(Verdict.APPROVED):
            return False, f"the adversarial review verdict is {payload.get('verdict')}"
        if not payload.get("independent"):
            return False, "the adversarial review was not independent of the first critic"
        pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
        if not pr or not payload.get("head_sha") or payload["head_sha"] != pr.head_sha:
            return False, "adversarial review is not bound to the current PR head"
        return True, ""

    async def _require_ci_green(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        try:
            pr = await self.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
            if pr is None:
                return False, "no open PR for the branch"
            # The same gating as `poll_ci`, or a PR that advanced past a
            # skipped job would park at merge with "CI is pending" (#111).
            status = await self._gated_ci(run.repo, pr.head_sha)
        except Exception as exc:  # noqa: BLE001 - cannot confirm green: do not merge
            return False, f"CI status unavailable: {exc}"
        return (status.state == "success"), f"CI is {status.state}"

    async def _require_no_overlap(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        """Hold the merge when this attempt's changed files hit another attempt's active claims.

        The v1 approximation blocked on *any* open run in the repo; the claims
        table (spec §6a) answers the real question — which *files* are in play —
        so unrelated runs in the same repo no longer hold each other.

        An attempt with no commit paths on record is **unknown**, not clear:
        commit events recorded before #108 carry no `paths` payload, and a
        commit that never went through the sentinel's commit hook records
        nothing at all. Neither can be distinguished from "touched nothing",
        so the check falls back to claims alone — other active claims in the
        repo hold the merge, a quiet repo lets it through — and the reason
        says which check ran.
        """
        paths = await self._attempt_changed_files(run, attempt)
        claims = await self.store.active_claims(run.repo, exclude_attempt=attempt.id)
        if not paths:
            if claims:
                first = claims[0]
                name = first.run_name or first.run_id or first.attempt_id
                return (
                    False,
                    "could not determine changed files (no commit paths on record); "
                    "claims-only check held the merge: "
                    f"{len(claims)} other active claim(s) in the repo cannot be ruled out "
                    f"(e.g. {first.path_glob!r} from {name}, attempt {first.attempt_id})",
                )
            return (
                True,
                "could not determine changed files (no commit paths on record); "
                "claims-only check: no other active claims in the repo",
            )
        for claim in claims:
            if not any(globs_overlap(path, claim.path_glob) for path in paths):
                continue
            name = claim.run_name or claim.run_id or claim.attempt_id
            return (
                False,
                f"overlaps active claim {claim.path_glob!r} from {name} (attempt {claim.attempt_id})",
            )
        return True, "no overlapping claim"

    async def _attempt_changed_files(self, run: Run, attempt: Attempt) -> list[str]:
        """All successful commit paths on the run's branch, including earlier retries.

        A later attempt cannot hide an inherited risky change by committing only
        documentation. The store selects commit payloads before materialization.
        """
        return await self.store.run_commit_paths(run.id)

    async def _require_evidence_complete(self, run: Run, attempt: Attempt) -> tuple[bool, str]:
        """The merge-time checklist, on a frozen checkout when the derived gates need one.

        The author's tree goes at push (cornerstone/fleet#419) — the branch on
        the forge is what merges — so a derived gate that needs a tree reads a
        fresh `.landing` checkout of the PR head, the same way the review stage
        reads its `.verify` one, and drops it after. #349 kept every held attempt's clone alive
        for this read instead, and that is what filled the disk.
        """
        route = await self.store.get_route(run.repo, run.issue)
        stage = self.workflow_for(run).stage("verify")
        ok, why = await self.verify_gates(attempt, None, route, stage=stage)
        if ok or not why.startswith("checklist inputs unavailable"):
            return ok, why
        try:
            return await self._verify_on_frozen_checkout(run, attempt, route, stage)
        except Exception as exc:  # noqa: BLE001 - unavailable proof never clears a gate
            return False, f"checklist inputs unavailable: {exc}"

    async def _verify_on_frozen_checkout(self, run: Run, attempt: Attempt, route: Any, stage: Any) -> tuple[bool, str]:
        """`verify_gates` over a fresh `.landing` checkout of the branch head, removed afterwards.

        Its own suffix, not the review stage's `.verify`: two readers of one
        path would each tear down the other's tree.
        """
        ws = await self.sentinel_factory().provision(
            run, attempt, branch=attempt.branch or "", suffix=".landing", update_base=False
        )
        try:
            return await self.verify_gates(
                attempt, None, route, stage=stage, workspace=ws.path, workspace_base=ws.base
            )
        finally:
            await asyncio.to_thread(shutil.rmtree, ws.path, ignore_errors=True)
            await asyncio.to_thread(shutil.rmtree, ws.dsh_home, ignore_errors=True)

    async def may_merge(self, run: Run, attempt: Attempt) -> bool:
        """Convenience wrapper over `merge_requirements` (used by tests and the API)."""
        wf = self.workflow_for(run)
        ok, _ = await self.merge_requirements(run, attempt, wf.stage("merge"))
        return ok

    # --------------------------------------------------------------- 8a. credits

    async def _publish_mint_rate(self) -> None:
        """The daily token budgets become the credit mint rate (spec 13b).

        1 credit per 1M tokens of a tier's daily budget, per namespace (model,
        prompt_version, area), per day the namespace has existed. Published to
        kv so the `fleet.credits` view reads the configured rate; the view's
        40/6 fallback is the config default for a ledger with no daemon.
        """
        rate = {
            "ic": self.cfg.budgets.day_tokens("ic") // 1_000_000,
            "review": self.cfg.budgets.day_tokens("review") // 1_000_000,
        }
        await self.store.kv_set(MINT_RATE_KEY, rate)

    def _credit_key(self, attempt: Attempt) -> tuple[str | None, str | None, str | None]:
        """The configuration a credit movement is attributable to."""
        return (attempt.model_name, attempt.prompt_version, attempt.area)

    async def _credit_balance(
        self,
        model_name: str | None,
        prompt_version: str | None = None,
        area: str | None = None,
    ) -> int:
        """The area's current credit balance; 0 when there is no configuration."""
        if not model_name:
            return 0
        return await self.store.credit_balance(model_name=model_name, prompt_version=prompt_version, area=area)

    async def _credit_move(
        self,
        attempt_id: str | None,
        key: tuple[str | None, str | None, str | None],
        credits: int,
        why: str,
        **extra: Any,
    ) -> None:
        """Record one credit movement as a `budget` event (spec 13b).

        `credits` is the signed delta; the spend and burn hooks pass negatives.
        The event carries the configuration key in the payload — the
        `fleet.credits` view sums it — and deliberately no `total`/`tier`, so
        the tokens/min and budget queries keep reading the token-only budget
        events unchanged. A key without a model has no configuration to debit.
        """
        model_name, prompt_version, area = key
        if not model_name or not credits:
            return
        await self.store.add_event(
            attempt_id,
            EventKind.BUDGET,
            {
                "credits": int(credits),
                "why": why,
                "model": model_name,
                "prompt_version": prompt_version,
                "area": area,
                **extra,
            },
        )

    async def _seated_reserve(
        self,
        stage: str,
        model_name: str,
        keys: Mapping[str, str | None],
        attempt_id: str | None = None,
    ) -> int:
        """The ctx a lease actually books: the default ctx_reserve plus headroom
        seats the area's credits can pay for (spec 13b).

        Each seat costs one credit. The first `subagent_headroom` seats are the
        reservation's headroom above the default ctx_reserve
        (`kv_reserve_above_default`); seats beyond the config cap
        (`subagent_headroom_above_config`) are bounded at twice the cap. A zero
        balance books the default ctx_reserve and writes no debit — credits
        shape the reservation, they are not a second admission gate.
        """
        async with self.store.transaction() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext('fleet:credits'))")
            base = self.cfg.model_plane.reserve_for(stage)
            headroom = self.cfg.model_plane.subagent_headroom
            if headroom <= 0:
                return base
            balance = await self._credit_balance(model_name, keys.get("prompt_version"), keys.get("area"))
            if balance <= 0:
                return base
            seats = min(2 * headroom, balance)
            within = min(seats, headroom)
            beyond = seats - within
            if within:
                await self._credit_move(
                    attempt_id,
                    (model_name, keys.get("prompt_version"), keys.get("area")),
                    -within,
                    "kv_reserve_above_default",
                    seats=within,
                )
            if beyond:
                await self._credit_move(
                    attempt_id,
                    (model_name, keys.get("prompt_version"), keys.get("area")),
                    -beyond,
                    "subagent_headroom_above_config",
                    seats=beyond,
                )
            return base * (1 + seats)

    def _booked_seats(self, attempt: Attempt, stage: str) -> int:
        """The headroom seats an attempt's lease actually booked (spec 13b)."""
        base = self.cfg.model_plane.reserve_for(stage)
        if not base or not attempt.ctx_reserve:
            return self.cfg.model_plane.subagent_headroom
        return max(0, attempt.ctx_reserve // base - 1)

    async def _credit_wall_ceiling(self, run: Run, attempt: Attempt, model_name: str | None = None) -> Attempt:
        """Wall clock past the per-run ceiling is a credit spend (spec 13b).

        A policy wall above `budgets.per_run.wall_s` is granted only while the
        area's balance pays for it — one credit per attempt that runs
        extended; a zero balance clamps the ceiling back to the default. The
        clamp never blocks the run. `model_name` is the selected deployment:
        at admission the attempt row is not stamped yet.
        """
        async with self.store.transaction() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext('fleet:credits'))")
            ceiling = self.cfg.budgets.per_run.wall_s
            policy = attempt.policy
            if not policy.wall_s or policy.wall_s <= ceiling:
                return attempt
            key = (model_name or attempt.model_name, attempt.prompt_version, attempt.area)
            if (await self._credit_balance(*key)) <= 0:
                policy = policy.model_copy(update={"wall_s": None})
                await self.store.set_policy(attempt.id, policy, by="fleet:credits")
                return (await self.store.get_attempt(attempt.id)) or attempt
            await self._credit_move(attempt.id, key, -1, "wall_s_above_ceiling", wall_s=policy.wall_s)
            return attempt

    async def burn_for_revert(self, attempt: Attempt, *, reason: str = "") -> None:
        """A revert signal from the merit ledger burns one credit (spec 13b).

        `EventKind.REVERT` has no writer yet — #9 defines the revert signal
        (−3 merit) but records it as future work — so this is the hook the
        signal lands in the day a writer exists.
        """
        payload: dict[str, Any] = {}
        if reason:
            payload["reason"] = reason[:200]
        await self._credit_move(attempt.id, self._credit_key(attempt), -1, "revert", **payload)

    # --------------------------------------------------------------- 8. budgets

    async def check_budgets(self) -> None:
        """Write one `budget` event per tier per day at 80% and at 100%.

        At 100% the gate is withholding admission for the whole tier, which is
        an operator thing rather than a log thing: a `budget.exhausted` ledger
        event goes out once per tier per day (same kv dedupe as the crossing),
        and `fleet status` reads the state straight from config + ledger.
        """
        today = datetime.now(UTC).date().isoformat()
        for tier in ("ic", "review"):
            ceiling = self.cfg.budgets.day_tokens(tier)
            if not ceiling:
                continue
            spent = await self.store.budget_today(tier)
            crossed = 100 if spent >= ceiling else (80 if spent >= 0.8 * ceiling else 0)
            if not crossed:
                continue
            key = f"budget_crossing:{tier}:{today}"
            recorded = int(await self.store.kv_get(key, 0) or 0)
            if crossed <= recorded:
                continue
            await self.store.kv_set(key, crossed)
            if crossed == 100:
                await self.store.add_event(
                    None,
                    EventKind.BUDGET_EXHAUSTED,
                    {"tier": tier, "spent": spent, "ceiling": ceiling},
                )
            await self.store.add_event(
                None,
                EventKind.BUDGET,
                {"tier": tier, "crossing": crossed, "spent": spent, "ceiling": ceiling},
            )
            await self.notifier.alert(
                f"{tier} tokens at {crossed}% of the daily budget ({spent:,} / {ceiling:,})",
                title="fleet budget",
            )

    # ---------------------------------------------------------------- helpers

    async def _consume_attempt(
        self, run: Run, attempt: Attempt, reason: str, failure_class: FailureClass | None
    ) -> None:
        """Burn attempt `n`: park at the ceiling, otherwise queue `n+1` on the same branch."""
        stage = self.workflow_for(run).stage("fix")
        ceiling = (stage.attempts if stage and stage.attempts else None) or self.cfg.budgets.per_run.attempts
        if attempt.n >= ceiling:
            await self._park(run, attempt, f"{reason} (attempt {attempt.n} of {ceiling})", failure_class)
            return
        async with self.store.transaction():
            # Review temporarily replaces the policy and restores it before
            # handing back to the author. The caller's Attempt can still be
            # an older snapshot; use the restored policy (including any live
            # operator pause/limits), never the critic's tools or token cap.
            policy = await self.store.get_policy(attempt.id)
            await self.store.update_attempt_state(
                attempt.id,
                State.PARKED,
                failure_class=failure_class,
                reason=f"{reason}; superseded by attempt {attempt.n + 1}",
            )
            await self.store.create_attempt(
                run.id,
                attempt.n + 1,
                branch=attempt.branch,
                harness=attempt.harness or self.cfg.harness.ic,
                node=self.node,
                policy=policy.model_copy(
                    deep=True, update={"tools": policy.tools or self._fix_tools(run.workflow)}
                ),
                ctx_reserve=attempt.ctx_reserve,
                area=attempt.area,
                effort=attempt.effort,
            )
            # `create_attempt` mirrors the run to `queued` but the parked
            # attempt closed it; the run is open again because work continues.
            await self.store.set_run_state(run.id, State.QUEUED, close=False)
        # Each attempt n > 1 debits the area's credits (spec 13b). The debit
        # rides the consumed attempt — the one that still carries the
        # configuration key — and never blocks the re-attempt.
        await self._credit_move(attempt.id, self._credit_key(attempt), -1, "attempt_n", attempt_n=attempt.n + 1)
        log.info("attempt %s consumed (%s); queued attempt %s", attempt.id, reason, attempt.n + 1)

    # ------------------------------------------------- REJECT + escalation (§4)

    async def _escalate_reject(self, run: Run, attempt: Attempt, reason: str) -> None:
        """A pod said the task is out of its league. Buy one tier up, or ask a human.

        The rejection itself is *not* a failure and is never punished: the
        attempt lands as `escalated`/`rejected` with `failure_class` NULL, so
        nothing is fingerprinted and the merit ledger reads it as a
        configuration that knew its limits (docs/FLEET_ALGORITHM.md §13).

        What follows costs money — the review tier is Opus through claude-code —
        so it is bounded twice over: `escalation.rejected.max_per_day` counted in
        the kv table, and one rung only. An escalated attempt that rejects again
        parks, because the next tier up is a person.
        """
        reason = (reason or "rejected")[:500]
        rule = self.cfg.escalation.rejected
        model = rule.model or self.cfg.models.review
        harness = rule.harness or self.cfg.harness.review

        quoted = "\n".join(f"> {line}" for line in (reason.splitlines() or [""]))
        with contextlib.suppress(Exception):
            await self.gitea.comment(
                run.repo,
                run.issue,
                f"**Rejected by `{attempt.harness or 'the pod'}` on attempt {attempt.n}** — "
                f"the task is real, but not for this configuration.\n\n{quoted}",
                marker=REJECT_MARKER,
            )

        already_escalated = str((run.overrides or {}).get("by") or "") == ESCALATION_BY
        if already_escalated:
            await self._park(
                run,
                attempt,
                f"rejected again after escalation: {reason}",
                None,
                label=NEEDS_HUMAN_LABEL,
                outcome=Outcome.REJECTED,
            )
            return

        ceiling = int(rule.max_per_day)
        reserved = await self.store.reserve_counter(self._escalation_day_key(), ceiling)
        spent = reserved - 1 if reserved is not None else await self._escalations_today()
        if reserved is None:
            await self._park(
                run,
                attempt,
                f"rejected, and the escalation budget is spent ({spent}/{ceiling} today): {reason}",
                None,
                label=NEEDS_HUMAN_LABEL,
                outcome=Outcome.REJECTED,
            )
            return

        # Reserve the slot *before* the attempt exists. A crash between the two
        # leaves one unused paid slot, which is the safe direction to be wrong
        # in: the alternative overspends the cap on a restart loop.
        await self.store.set_run_overrides(run.id, {"by": ESCALATION_BY, "model": model, "harness": harness})
        async with self.store.transaction():
            await self.store.update_attempt_state(
                attempt.id,
                State.ESCALATED,
                outcome=Outcome.REJECTED,
                reason=f"{reason}; escalated to {model} on {harness} as attempt {attempt.n + 1}",
            )
            escalated = await self.store.create_attempt(
                run.id,
                attempt.n + 1,
                branch=attempt.branch,
                harness=harness,
                node=self.node,
                policy=Policy(tools=self._fix_tools(run.workflow)),
            )
            # `create_attempt` mirrors the run to `queued`, but the escalated
            # attempt closed it a line earlier; work continues, so re-open it.
            await self.store.set_run_state(run.id, State.QUEUED, close=False)
        await self.store.add_event(
            escalated.id,
            EventKind.ATTEMPT_START,
            {
                "attempt": escalated.id,
                "run": run.id,
                "n": escalated.n,
                "state": str(State.QUEUED),
                "reason": "escalated after reject",
                "by": ESCALATION_BY,
                "model": model,
                "harness": harness,
                "rejected_reason": reason,
                "escalation_no": spent + 1,
                "escalation_cap": ceiling,
            },
        )
        log.warning(
            "attempt %s rejected (%s#%s); escalated to %s on %s as attempt %s (%s/%s today)",
            attempt.id,
            run.repo,
            run.issue,
            model,
            harness,
            escalated.n,
            spent + 1,
            ceiling,
        )

    def _escalation_day_key(self) -> str:
        """Today's counter key, in the operator's own timezone, not UTC."""
        return ESCALATION_COUNT_KEY.format(day=datetime.now(self.cfg.tzinfo).date().isoformat())

    async def _escalations_today(self) -> int:
        return int(await self.store.kv_get(self._escalation_day_key(), 0) or 0)

    async def _park(
        self,
        run: Run,
        attempt: Attempt,
        reason: str,
        failure_class: FailureClass | str | None,
        *,
        label: str | None = HELD_LABEL,
        outcome: Outcome | None = None,
    ) -> None:
        """Stop an attempt and hand it to a human — audibly.

        Parking is the loop's main way of saying "a human is needed", and its
        outward signals used to be a best-effort Gitea label and a best-effort
        Gitea comment, both `suppress(Exception)`. With Gitea unwell a run parked
        with no label, no comment and no alert: the state was in the ledger, but
        nobody was told to go and look. That is how this org lost a 34-PR backlog
        once already — hold verdicts that existed only in one box's journal.

        So a park now leaves three marks that do not depend on Gitea being up: a
        `parked` event in the ledger, a WARNING on the daemon's log, and an alert
        through the notifier (which logs the message itself when ntfy is
        disabled). The Gitea label stays best-effort, and the event records
        whether it actually landed.
        """
        await self.store.update_attempt_state(
            attempt.id, State.PARKED, failure_class=failure_class, outcome=outcome, reason=reason
        )

        labelled: bool | None = None
        # Nothing to label when the run is about a document rather than an issue.
        if label and run.issue is not None:
            labelled = False
            try:
                await self.gitea.set_labels(run.repo, run.issue, add=[label])
                labelled = True
            except Exception as exc:  # noqa: BLE001 - the park stands whether or not the label does
                log.warning("could not label %s#%s %s: %s", run.repo, run.issue, label, exc)

        await self.store.add_event(
            attempt.id,
            PARKED_EVENT,
            {
                "attempt": attempt.id,
                "run": run.id,
                "repo": run.repo,
                "issue": run.issue,
                "reason": reason,
                "failure_class": str(failure_class) if failure_class else None,
                "label": label,
                "labelled": labelled,
            },
        )
        log.warning("attempt %s parked (%s%s): %s", attempt.id, run.repo, run.ref, reason)
        with contextlib.suppress(Exception):
            await self.notifier.alert(
                f"{run.repo}{run.ref} parked at attempt {attempt.n}: {reason}",
                title="fleet: run parked",
            )

    # ------------------------------------------------- 7b. human re-queue (#198)

    def is_human(self, login: str | None) -> bool:
        """Is this comment author a person rather than the fleet?

        Everything downstream of the re-queue trigger spends a pod, so the one
        thing it must never do is answer itself: a fleet comment quoting a held
        review contains both "**Review" and the verdict line, and would
        re-queue the run it just parked, forever.
        """
        name = (login or "").strip().lower()
        if not name:
            return False
        bots = set(BOT_LOGINS)
        bots.update((login or "").strip().lower() for login in (
            self.cfg.gitea.bot_login, self.cfg.gitea.reviewer_login, self.cfg.gitea.merger_login,
        ))
        return name not in bots

    @staticmethod
    def is_hold_comment(body: str | None) -> bool:
        """Does this comment read as "here is what to fix"? (#198)"""
        text = (body or "").strip()
        if not text:
            return False
        first = next((line for line in text.splitlines() if line.strip()), "")
        return bool(REQUEUE_FIRST_LINE_RE.match(first) or REQUEUE_VERDICT_RE.search(text))

    async def requeue_parked(self, report: TickReport | None = None) -> int:
        """Admit one more fix attempt when a human asks for one on a held park (#198).

        After `max_holds` a run parks `review:held` and nothing in the loop ever
        moves it again — on 2026-09-06 ten of them were recovered by a human
        running a fixer by hand. The three ways to ask are a hold comment on the
        issue, a hold comment on the PR, and the `fleet:fix` label; all three
        buy **exactly one** attempt, because each is recorded in the ledger by
        the thing that triggered it (`comment:<id>`, `label:<n>`) and a key that
        has been acted on is never acted on twice. A second park therefore needs
        a second comment, which is the whole point: the loop must not be able to
        re-queue itself.
        """
        report = report or TickReport()
        requeued = 0
        if await self.is_draining() or await self.store.kv_get("paused", False):
            return 0
        for run in await self.store.list_runs_in_state([State.PARKED]):
            await self.progress.advance("requeue_parked", run.id)
            try:
                if not await self._parked_held(run):
                    continue
                if run.issue is None:
                    # A subject-keyed run has no issue or PR for a hold comment
                    # or a `fleet:fix` label to sit on (#222): this scan has no
                    # surface for it and never did — asking Gitea about issue
                    # `None` is a 404 the suppressors used to hide as "no
                    # trigger". Its path back is `POST /api/runs/{id}/requeue`
                    # (#303), not a trigger this loop can find.
                    continue
                trigger = await self._requeue_trigger(run)
                if trigger is None:
                    continue
                if await self._requeue(run, **trigger):
                    requeued += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - one unreadable run must not stop the scan
                log.warning("re-queue scan failed on run %s: %s", run.id, exc)
        report.human_requeued += requeued
        return requeued

    async def sweep_resolved_blocked(self, report: TickReport | None = None) -> int:
        """Close out blocked runs whose work the forge already finished.

        A parked or escalated run whose PR merged, or whose issue was closed,
        will never be unblocked by a human reading `fleet held` — there is
        nothing left to decide — yet it counted as blocked forever (a hold on
        an already-merged PR reads "pr-body: current PR unavailable"). The
        closure uses the existing vocabulary: a merged owned PR is recorded as
        an external merge and the run is `done` (as `poll_ci` does), a closed
        issue goes through `_finish_closed_issue` (`issue.resolved`, `done`).
        A PR closed *without* merge on an open issue is left alone: that is a
        human's decision to read. Bounded per tick and re-read at most hourly
        per run, so the sweep never floods Gitea.
        """
        report = report or TickReport()
        if await self.is_draining() or await self.store.kv_get("paused", False):
            return 0
        now = time.monotonic()
        checked = closed = 0
        for run in await self.store.list_runs_in_state([State.PARKED, State.ESCALATED], limit=2000):
            if checked >= RESOLVED_SWEEP_PER_TICK:
                break
            if run.issue is None or run.parent_run_id:
                continue
            last = self._resolved_checked.get(run.id)
            if last is not None and now - last < RESOLVED_RECHECK_S:
                continue
            self._resolved_checked[run.id] = now
            await self.progress.advance("sweep_resolved_blocked", run.id)
            try:
                latest = await self.store.latest_run(run.repo, run.issue)
                if latest is None or latest.id != run.id:
                    continue  # superseded history, not a current blocker
                attempt = await self.store.latest_attempt(run.id)
                if attempt is None or attempt.state not in (State.PARKED, State.ESCALATED):
                    continue
                checked += 1
                pr = await self._owned_pr(run)
                if pr is not None and pr.merged:
                    await self.store.add_event(
                        attempt.id,
                        EventKind.MERGE,
                        {
                            "pr": pr.number,
                            "sha": pr.head_sha,
                            "external": True,
                            "reason": "PR merged outside Fleet while the run was blocked; no Fleet landing claimed",
                        },
                    )
                    await self.store.set_run_state(run.id, State.DONE)
                    closed += 1
                    log.info("blocked run %s closed out: PR #%s already merged", run.id, pr.number)
                    try:
                        await self._close_landed_issue(run, attempt, pr, landed_by="outside the fleet")
                    except Exception as exc:  # noqa: BLE001 - the unworked sweep retries the close
                        log.warning("could not close %s#%s after external merge: %s", run.repo, run.issue, exc)
                elif await self._finish_closed_issue(run, attempt):
                    closed += 1
                    log.info("blocked run %s closed out: %s#%s already closed", run.id, run.repo, run.issue)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - one unreadable run must not stop the sweep
                log.warning("resolved-blocked sweep failed on run %s: %s", run.id, exc)
        report.resolved_blocked += closed
        return closed

    async def _owned_pr(self, run: Run) -> Any:
        """The PR this run pushed (by number, which survives branch deletion), or None."""
        for event in await self.store.list_run_events(run.id, kind=EventKind.PUSH, limit=200):
            number = event.payload.get("pr")
            if number:
                return await self.gitea.get_pr(run.repo, int(number))
        return None

    async def recover_extraction(self, run_id: str, *, attempt_id: str, uri: str) -> dict[str, Any]:
        """Bounded consumer recovery, serialized and tied to the observed attempt.

        The consumer renews its signed input URL. Gate failures remain in the
        attempt/event history; every new attempt must pass the same gates.
        A delivered run is eligible only when its facts file is actually gone.
        """
        from urllib.parse import urlsplit

        if urlsplit(uri).scheme not in {"http", "https"} or not urlsplit(uri).netloc:
            raise RequeueError("a fresh HTTP(S) subject URI is required", status=409)
        async with self.store.transaction():
            await self.store.lock_run(run_id)
            run = await self.store.get_run(run_id)
            if run is None:
                raise RequeueError("no such run", status=404)
            if run.workflow != "plan-extract" or run.issue is not None or not run.subject:
                raise RequeueError("automatic recovery is only for plan-extract documents", status=409)
            attempt = await self.store.latest_attempt(run_id)
            if attempt is None or attempt.id != attempt_id:
                raise RequeueError("the observed attempt is no longer current", status=409)
            ceiling = min(3, self.cfg.budgets.per_run.attempts)
            if attempt.n >= ceiling:
                raise RequeueError(
                    f"automatic recovery exhausted: {ceiling} attempts; operator review required", status=409
                )
            if attempt.policy.paused or await self.is_draining() or await self.store.kv_get("paused", False):
                raise RequeueError("recovery paused or draining", status=503)
            if await crew_blocker(self.store, run):
                raise RequeueError("recovery blocked by crew policy", status=409)
            if run.state is State.DONE and attempt.state is State.DONE:
                # Artifact paths are node-local; another node must not mistake
                # a remote file for a missing file and replay valid work.
                if attempt.node != self.node:
                    raise RequeueError("artifact recovery must run on the owning node", status=409)
                document = await self.store.run_document(run_id)
                artifact = (document or {}).get("artifact") or {}
                path = artifact.get("path")
                if not artifact.get("delivered") or not path or Path(path, "facts.json").is_file():
                    raise RequeueError("the delivered facts artifact is not missing", status=409)
                reason = "delivered facts.json is missing; consumer requested regeneration"
                await self._park(run, attempt, reason, "artifact:missing", label=HELD_LABEL)
            elif run.state is State.PARKED and attempt.state is State.PARKED:
                reason = attempt.reason or "extraction parked without a recorded reason"
                if not (attempt.failure_class or reason.startswith(("gate ", "gates failed:", "data-shaped evidence"))):
                    raise RequeueError("a park without an extraction failure requires operator review", status=409)
            else:
                raise RequeueError("the extraction is not terminal and recoverable", status=409)
            await self.store.refresh_subject_uri(run_id, uri)
            key = f"recovery:{attempt.n}"
            if not await self._requeue(
                run, key=key, findings=reason, by="consumer:automatic-recovery", where="artifact-collector"
            ):
                raise RequeueError("the extraction changed state during recovery", status=409)
            new_attempt = await self.store.latest_attempt(run_id)
            # Invalidate a previous delivery immediately, before the new pod
            # produces anything. Consumers must not collect an old artifact.
            await self.store.add_event(
                new_attempt.id, EventKind.ARTIFACT,
                {"run": run_id, "attempt": new_attempt.id, "delivered": False,
                 "recovery_reason": reason, "previous_attempt": attempt.id},
            )
            return {"run": run_id, "attempt": new_attempt.id, "key": key, "reason": reason}

    async def requeue_run(self, run_id: str, *, by: str = "api", findings: str = "") -> dict[str, Any]:
        """Admit one more attempt on a parked or declined run at a human's request (#303).

        The surface `requeue_parked`'s scan finds is the run's issue and PR (#198),
        and a subject-keyed run has neither by design (#222) — a held gate park on
        one of them therefore has no trigger the scan can act on, and this is the
        path back: `POST /api/runs/{id}/requeue`. The key is attempt-scoped, the
        way `label:<n>` is — one park, one request; a re-park is a different
        attempt and a different request, and a repeated call on the same park
        spends nothing, the same one-key-one-attempt rule as a hold comment.
        """
        run = await self.store.get_run(run_id)
        if run is None:
            raise RequeueError("no such run", status=404)
        attempt = await self.store.latest_attempt(run_id)
        if (attempt is None or run.state not in (State.PARKED, State.DECLINED)
                or attempt.state not in (State.PARKED, State.DECLINED)):
            raise RequeueError("the run is not parked or declined", status=409)
        if await self._finish_closed_issue(run, attempt):
            raise RequeueError("the issue is already closed", status=409)
        if attempt.policy.paused:
            raise RequeueError("the attempt is deliberately paused", status=409)
        if await self.is_draining() or await self.store.kv_get("paused", False):
            raise RequeueError("the daemon is paused or draining", status=503)
        if self.workflow_for(run).executor == "application":
            from fleet.application_store import ApplicationConflict, ApplicationStore

            try:
                retried = await ApplicationStore(self.store).retry(run.id, attempt.id, self.cfg)
            except ApplicationConflict as exc:
                raise RequeueError(str(exc), status=409) from None
            self.notify_application()
            return {"run": run.id, "attempt": retried.id, "key": f"application:{attempt.n}"}
        key = f"api:{attempt.n}"
        if key in await self._requeue_keys(run):
            raise RequeueError("this park has already been re-queued on that request", status=409)
        try:
            ok = await self._requeue(run, key=key, findings=findings, by=by, where="api")
        except ConflictError:
            # A tick scan or a second request created the same attempt between
            # the checks above and the insert: the re-queue happened once, not
            # twice, and this call is the loser of that race.
            raise RequeueError("the run did not re-queue; its state moved", status=409) from None
        if not ok:
            raise RequeueError("the run did not re-queue; its state moved", status=409)
        new_attempt = await self.store.latest_attempt(run_id)
        return {"run": run_id, "attempt": new_attempt.id if new_attempt is not None else None, "key": key}

    async def _parked_held(self, run: Run) -> bool:
        """Did this run park on a held review (rather than advisory, smoke or a failure)?"""
        events = await self.store.list_run_events(run.id, kind=PARKED_EVENT, limit=1)
        return bool(events) and events[0].payload.get("label") == HELD_LABEL

    async def _requeue_keys(self, run: Run) -> set[str]:
        """Every trigger this run has already been re-queued on."""
        events = await self.store.list_run_events(run.id, kind=REQUEUE_EVENT, limit=None)
        return {str(e.payload.get("key")) for e in events if e.payload.get("key")}

    async def _requeue_trigger(self, run: Run) -> dict[str, Any] | None:
        """The newest un-acted-on human request to try again, or `None`."""
        seen = await self._requeue_keys(run)
        attempt = await self.store.latest_attempt(run.id)
        numbers = [run.issue]
        pr = None
        with contextlib.suppress(Exception):
            pr = await self.gitea.get_pr_for_branch(run.repo, (attempt.branch if attempt else "") or "")
        if pr is not None and pr.number != run.issue:
            numbers.append(pr.number)

        newest: dict[str, Any] | None = None
        for number in numbers:
            comments: list[Any] = []
            with contextlib.suppress(Exception):
                comments = list(await self.gitea.list_comments(run.repo, number))
            for comment in comments:
                key = f"comment:{comment.id}"
                if key in seen or not self.is_human(getattr(comment, "user", None)):
                    continue
                if not self.is_hold_comment(comment.body):
                    continue
                if newest is None or comment.created_at >= newest["created_at"]:
                    newest = {
                        "key": key,
                        "findings": comment.body or "",
                        "by": getattr(comment, "user", "") or "human",
                        "where": f"{run.repo}#{number}",
                        "created_at": comment.created_at,
                    }
        if newest is not None:
            newest.pop("created_at", None)
            return newest

        # The label is the no-typing way to ask. Its key carries the attempt it
        # was applied after, so re-applying it later is a *different* request.
        labels: list[str] = []
        with contextlib.suppress(Exception):
            labels = [str(x) for x in (await self.gitea.get_issue(run.repo, run.issue)).labels]
        key = f"label:{attempt.n if attempt else 0}"
        if REQUEUE_LABEL in labels and key not in seen:
            return {"key": key, "findings": "", "by": "label", "where": f"{run.repo}#{run.issue}"}
        return None

    async def _requeue(self, run: Run, *, key: str, findings: str, by: str, where: str) -> bool:
        """Queue attempt `n+1` on the parked branch, with the human's words as its spec."""
        attempt = await self.store.latest_attempt(run.id)
        if attempt is None or attempt.state not in (State.PARKED, State.DECLINED) or attempt.policy.paused:
            return False
        if await self._finish_closed_issue(run, attempt):
            return False
        if await self.is_draining() or await self.store.kv_get("paused", False) or await crew_blocker(self.store, run):
            return False
        n = await self.store.next_attempt_n(run.id)
        if key.startswith("label:"):
            await self.gitea.set_labels(run.repo, run.issue, remove=[REQUEUE_LABEL])
        async with self.store.transaction():
            created = await self.store.create_attempt(
                run.id,
                n,
                branch=attempt.branch,
                harness=attempt.harness or self._fix_harness_name(run.workflow),
                node=self.node,
                policy=attempt.policy.model_copy(update={"tools": self._fix_tools(run.workflow)}),
            )
            await self.store.set_run_state(run.id, State.QUEUED, close=False)
            await self.store.add_event(
                created.id,
                REQUEUE_EVENT,
                {
                    "attempt": created.id,
                    "run": run.id,
                    "source": "automatic" if key.startswith("recovery:") else "human",
                    "key": key,
                    "by": by,
                    "where": where,
                    "findings": findings[:8000],
                },
            )
        for label in (HELD_LABEL, REQUEUE_LABEL):
            with contextlib.suppress(Exception):
                await self.gitea.set_labels(run.repo, run.issue, remove=[label])
        log.warning("run %s re-queued by %s (%s) as attempt %s", run.id, by, key, n)
        await self._comment(
            run,
            f"Re-queued as attempt {n} on `{attempt.branch}` at the request of **{by}** ({key}). "
            "The comment above is this attempt's spec; one comment buys one attempt.",
        )
        return True

    async def _comment(self, run: Run, body: str) -> None:
        # A subject-keyed run has no issue to comment on (#222). The ledger and
        # the daemon log still carry everything a park or a decline says.
        if run.issue is None:
            return
        with contextlib.suppress(Exception):
            await self.gitea.comment(run.repo, run.issue, body, marker=f"fleet:run={run.id}")

    async def _release(
        self, attempt: Attempt, sentinel: Sentinel | None, *, pushed: bool, protect: Sequence[Path] = ()
    ) -> None:
        await self.lease.release(attempt.id, reason="attempt ended")
        if sentinel is None:
            return
        protect_paths = [s.workspace.path for s in self._sentinels.values() if s.workspace and s is not sentinel]
        protect_paths.extend(protect)
        with contextlib.suppress(Exception):
            await sentinel.cleanup(pushed=pushed, protect=protect_paths)

    async def _hold_comment(self, run: Run) -> tuple[str | None, str]:
        """The newest hold on this run and where it came from (spec §8b, #198).

        Two things can hold a run: the critic's `held` verdict, and a human's
        comment on a run that already parked. Whichever is newer is this
        attempt's spec — a human who writes after a held review is correcting
        it, not repeating it.
        """
        for ev in await self.store.list_run_events(
            run.id, kind=[EventKind.VERDICT, ADVERSARY_VERDICT_EVENT, REQUEUE_EVENT], limit=50
        ):
            if str(ev.kind) == REQUEUE_EVENT:
                findings = str(ev.payload.get("findings") or "")
                if findings.strip():
                    return findings, SOURCE_HUMAN
                # A label buys another attempt without replacing its spec.
                continue
            if ev.payload.get("verdict") == str(Verdict.HELD):
                return str(ev.payload.get("reason") or ""), SOURCE_REVIEW
        return None, SOURCE_REVIEW

    async def _review_clock_s(self, attempt_id: str, kind: str) -> float | None:
        """Seconds since this attempt first recorded a `kind` event.

        `None` means it has never recorded one — the current tick is the first
        that found the condition. Measured from the *oldest* event, so the
        clock starts once and re-driving the same review does not reset it.
        Events are keyed by attempt id, so a review re-run at `n+1` starts a
        fresh clock.
        """
        events = await self.store.list_events(attempt_id=attempt_id, kind=kind, limit=None)
        if not events:
            return None
        return (datetime.now(UTC) - min(e.ts for e in events)).total_seconds()

    async def _review_wait_s(self, attempt_id: str) -> float | None:
        """Seconds this attempt has waited for a reviewer model."""
        return await self._review_clock_s(attempt_id, "review.waiting")

    async def select_critic_model(
        self, pod: PodSpec, *, paid_reason: str = "", paid_allowed: bool = True, run: Run | None = None
    ) -> tuple[Any | None, str, bool]:
        """Choose local independent review unless policy explicitly requires paid review."""
        if paid_reason and not paid_allowed:
            return None, pod.harness or self.cfg.harness.review, False
        local = self.cfg.review_routing.local_first and not paid_reason
        group = self.cfg.models.ic if local else (pod.model or self.cfg.models.review)
        harness = self.cfg.harness.ic if local else (pod.harness or self.cfg.harness.review)
        model = await self._pick_deployment(group, self.reservation("review"), run=run)
        # Required stronger review may wait; an unavailable local reviewer is
        # not permission to silently spend paid credits.
        return model, harness, False

    async def _same_n_retries(self, attempt_id: str) -> int:
        """How many times this exact attempt has already been re-queued at the same `n`."""
        return len(await self.store.list_events(attempt_id=attempt_id, kind=RETRY_EVENT, limit=50))

    async def _terminal_partial_reported(self, attempt_id: str) -> bool:
        """Has this attempt already published a terminal partial UI report?

        The sentinel's report finalization records a `report-posted` evidence
        event when the suite's table lands on the issue: the failure-time
        fallback that posts the honest partial, and the gap demotion that
        marks a pod-posted table partial. `partial` says the table carries
        rows that never ran. That table is now frozen for the attempt — the
        publish is idempotent per (run, attempt). Automatic retries stop here;
        an operator can explicitly replay with a new table. Only the report-shaped
        UI path writes this event: a bugfix attempt never trips the check, and a failed
        publish left no event, so an unpublished suite still gets its
        bounded retries.
        """
        for event in await self.store.list_events(attempt_id=attempt_id, kind=EventKind.EVIDENCE, limit=500):
            payload = event.payload or {}
            if payload.get("type") == REPORT_EVIDENCE and payload.get("ok") and payload.get("partial"):
                return True
        return False

    async def _seen_fingerprint_before(self, run_id: str, attempt_id: str, fp: str) -> bool:
        """Has this exact failure already been seen in this run? (spec §3)"""
        if not fp:
            return False
        seen = 0
        for ev in await self.store.list_run_events(run_id, kind=EventKind.FAILURE, limit=200):
            if ev.payload.get("fingerprint") == fp:
                seen += 1
        return seen > 1

    async def eject(self, attempt_id: str, reason: str, *, by: str = "api") -> None:
        """Stop an attempt now and mark it declined (spec §3: `any ──eject──▶ declined`).

        The workspace is deliberately left on disk: an ejected attempt is the
        one a human most often wants to look at.
        """
        self._ejecting.add(attempt_id)
        try:
            sentinel = self._sentinels.get(attempt_id)
            if sentinel is not None:
                # The `shutting_down` precedent: the sentinel must know the
                # ending is an explicit operator eject. Without the flag the
                # cancellation re-raises before the suite's table is
                # published, and the issue stays silent until a human
                # hand-publishes it (cornerstone/fleet#390). Unlike a drain
                # the attempt is not resumable — it is declined below — so
                # the unwind publishes the persisted table first.
                sentinel.ejected = True
            task = self._tasks.pop(attempt_id, None)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            await self.store.add_event(
                attempt_id, EventKind.TOOL_CALL, {"tool": "eject", "ok": True, "reason": reason, "by": by}
            )
            attempt = await self.store.get_attempt(attempt_id)
            if attempt is not None and attempt.state not in (State.DECLINED, State.DONE):
                await self.store.update_attempt_state(
                    attempt_id,
                    State.DECLINED,
                    outcome=Outcome.DECLINED,
                    reason=f"ejected by {by}: {reason}"[:500],
                )
            await self.lease.release(attempt_id, reason="ejected")
        finally:
            self._ejecting.discard(attempt_id)
            self._sentinels.pop(attempt_id, None)

    # --------------------------------------------------------------- factories

    def _default_sentinel(self) -> Sentinel:
        return Sentinel(
            self.store,
            self.cfg,
            lease=self.lease,
            gitea=self.gitea,
            node=self.node,
            origin_for=self.origin_for,
        )

    def _default_critic(self, attempt: Attempt, pod: PodSpec) -> Harness:
        """The critic's harness — `harness.review`, normally claude-code.

        The pod's `read_only` reaches the adapter, not just the tool policy: the
        MCP allowlist governs `mcp__fleet__*` and says nothing about a coding
        agent's own edit tools, so a "read-only" claude-code critic could still
        write files. `ClaudeCodeHarness(read_only=True)` denies them at launch.
        """
        name = (pod.harness or self.cfg.harness.review or "dsh").lower()
        if name == "fake":
            return FakeHarness(_fake_script())
        if name == "claude-code":
            return ClaudeCodeHarness(
                self.cfg, attempt_id=attempt.id, read_only=bool(pod.read_only), native_tools=list(pod.native_tools)
            )
        # Routine review verifies its own findings. Deep fan-out is a
        # separately requested watched run, never a default critic capability.
        return DshHarness(self.cfg, allow_subagents=False)

    def _default_harness(self, attempt: Attempt) -> Harness:
        """`attempts.harness` picks the adapter; `fake` reads its script from the environment.

        `policy.interactive` (set by `fleet run --interactive`) is passed on to
        the adapter, which then hosts the pod in a tmux session `fleet attach`
        can join. It is a property of the attempt, not of the harness: the same
        adapter runs headless for everything the label scan opens.
        """
        name = (attempt.harness or self.cfg.harness.ic or "dsh").lower()
        if name == "fake":
            return FakeHarness(_fake_script())
        if name == "claude-code":
            return ClaudeCodeHarness(self.cfg, interactive=attempt.policy.interactive, attempt_id=attempt.id)
        return DshHarness(self.cfg, interactive=attempt.policy.interactive, attempt_id=attempt.id)


def _fake_script() -> list[tuple[Any, ...]]:
    """Parse `FLEET_FAKE_SCRIPT` (JSON list of steps) for the fake harness."""
    raw = os.environ.get(FAKE_SCRIPT_ENV)
    if not raw:
        return [("sleep", 1.0), ("exit", "done", "fake harness: nothing to do")]
    try:
        steps = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"{FAKE_SCRIPT_ENV} is not valid JSON: {exc}") from exc
    return [tuple(step) for step in steps]


__all__ = [
    "ADVISORY_LABEL",
    "BASE_RUN_GRACE_S",
    "BASE_RUN_TIMEOUT_S",
    "CI_FAILURE_LABEL",
    "CRITICAL_LABEL",
    "DEFAULT_BASE_BRANCH",
    "PRIORITY_ORDER",
    "priority_rank",
    "CRITIC_TOOLS",
    "DEFAULT_MERGE_REQUIRES",
    "DEFAULT_STAGE_IDS",
    "DEFAULT_VERDICT_ACTIONS",
    "FENCE_RE",
    "ReviewVerdict",
    "VERDICT_RE",
    "VERDICT_WORDS",
    "parse_review",
    "SMOKE_RUNNERS",
    "DEFAULT_WORKFLOW",
    "fallback_workflow",
    "parse_verdict",
    "DEFAULT_MAX_SAME_N_RETRIES",
    "DEFAULT_RETRY_BACKOFF_S",
    "FAKE_SCRIPT_ENV",
    "HELD_LABEL",
    "NEEDS_HUMAN_LABEL",
    "MAX_SAME_N_RETRIES_ENV",
    "NEEDS_HUMAN_LABEL",
    "ATTEMPT_ERROR_EVENT",
    "PARKED_EVENT",
    "RETRY_BACKOFF_ENV",
    "RETRY_EVENT",
    "same_n_retry_cap",
    "FLEET_LABELS",
    "HUMAN_REBASE_MARKER",
    "Reconcile",
    "RequeueError",
    "TickReport",
    "area_label",
    "human_labels",
    "in_model_group",
    "retry_backoff_s",
    "triage",
]
