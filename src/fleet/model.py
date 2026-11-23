"""Shared enums and record types (spec §2.1).

Every enum is a `StrEnum` so values round-trip through Postgres `text` columns
and JSON without conversion. Record types are pydantic models: they are built
from asyncpg rows in `store.py` and consumed everywhere else.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, computed_field, field_validator


class State(StrEnum):
    """Attempt (and, denormalized, run) state — spec §3."""

    QUEUED = "queued"
    ADMITTED = "admitted"
    RUNNING = "running"
    NEEDS_ANSWER = "needs_answer"
    VERIFYING = "verifying"
    PUSHED = "pushed"
    CI_WAIT = "ci_wait"
    REVIEW = "review"
    MERGED = "merged"
    DONE = "done"
    PARKED = "parked"
    DECLINED = "declined"
    ESCALATED = "escalated"


#: States a run never leaves.
TERMINAL_STATES: frozenset[State] = frozenset({State.DONE, State.PARKED, State.DECLINED, State.ESCALATED})

#: States in which a pod may still be writing to the attempt's tree under
#: `node.workdir`. Only these — plus any attempt holding a lease, which is what
#: a running critic has — protect a workspace from the sweep. `queued` is in
#: because a same-id retry after a failed push resumes the tree it left (its
#: local commits never reached the forge); `pushed`/`ci_wait`/`review`/`merged`
#: are out because the branch on the forge is the source of truth from the
#: push on. #349 protected every non-terminal attempt instead, and 387 held
#: attempts × ~1.5 GB of clone is what pinned 100 over the disk gate with
#: nothing running (cornerstone/fleet#419).
WORKSPACE_OWNING_STATES: frozenset[State] = frozenset(
    {State.QUEUED, State.ADMITTED, State.RUNNING, State.NEEDS_ANSWER, State.VERIFYING}
)

#: States in which an attempt owns its branch (the partial unique index).
ACTIVE_BRANCH_STATES: frozenset[State] = frozenset({State.RUNNING, State.NEEDS_ANSWER, State.VERIFYING})


class FailureClass(StrEnum):
    """Failure axis — spec §4.8. NULL in the DB when there was no failure."""

    INFRA = "infra"
    HARNESS = "harness"
    MODEL = "model"
    TASK = "task"


#: Failure classes that retry the same attempt `n` (they never consume an attempt).
NON_CONSUMING_FAILURES: frozenset[FailureClass] = frozenset({FailureClass.INFRA, FailureClass.HARNESS})


class Outcome(StrEnum):
    """Closed vocabulary for how an attempt ended."""

    DONE = "done"
    DECLINED = "declined"
    #: The task is real, but this configuration is not the one to do it
    #: (docs/AUTOMATIONS.md §4). Not a failure — `failure_class` stays NULL, no
    #: fingerprint is taken, and the loop escalates to the review tier instead.
    REJECTED = "rejected"
    PARTIAL = "partial"
    NEEDS_ANSWER = "needs_answer"
    ERROR = "error"
    INTERRUPTED = "interrupted"


class Verdict(StrEnum):
    APPROVED = "approved"
    HELD = "held"
    ADVISORY = "advisory"


class Tier(StrEnum):
    """A cost column, not a hierarchy."""

    IC = "ic"
    REVIEW = "review"
    HUMAN = "human"


class EventKind(StrEnum):
    RUN_START = "run.start"
    RUN_END = "run.end"
    ATTEMPT_START = "attempt.start"
    ATTEMPT_END = "attempt.end"
    TOOL_CALL = "tool.call"
    EVIDENCE = "evidence"
    QUESTION = "question"
    ANSWER = "answer"
    VERDICT = "verdict"
    #: What the verify stage decided about an attempt's evidence. Written when
    #: the gates fail on a branch that is already pushed with an open PR: the
    #: attempt still goes to the critic, carrying the gap list (#241).
    VERIFY = "verify"
    #: A review fleet submitted to Gitea itself (`POST /pulls/{n}/reviews`), as
    #: distinct from VERDICT which is fleet's own record of the critic (#247).
    REVIEW = "review"
    PUSH = "push"
    CI = "ci"
    MERGE = "merge"
    BUDGET = "budget"
    #: A tier has reached 100% of its daily token ceiling, so admission is
    #: withholding every queued pod for it. Written once per tier per day by
    #: `Reconcile.check_budgets` (same kv dedupe as the 80/100 crossing) — a
    #: ledger record the operator can see and `fleet status` can read, not only
    #: a per-tick debug line (cornerstone/fleet#105).
    BUDGET_EXHAUSTED = "budget.exhausted"
    LEASE = "lease"
    ROUTE = "route"
    POLICY = "policy"
    #: A human talking to a running pod (`fleet say`). Delivered on the pod's
    #: next fleet-mcp tool call; see `mcp_tools.context.ToolContext.take_messages`.
    MESSAGE = "message"
    FAILURE = "failure"
    #: The fleet going from admitting to fully withheld (queued > 0, admitted == 0):
    #: one daemon-level event on the transition, carrying the whole verdict. The
    #: per-tick verdict itself lives in kv `admission` (#176).
    ADMISSION = "admission"
    #: A pod-to-pod broadcast (§6a), written by `mcp_tools.coord_ops.announce`.
    ANNOUNCE = "announce"
    #: A claim is a `fleet.claims` row today; the kind is here for the event
    #: shape §6a sketched, in case a writer ever lands.
    CLAIM = "claim"
    #: The result of an `extract` run (#222): where the artifact directory is,
    #: which gates ran over it, and whether it was delivered. `run_document`
    #: surfaces the newest one as the run's `artifact`.
    ARTIFACT = "artifact"
    #: A "what was learned" note an attempt leaves for the next attempt in the
    #: same area (spec §13b), written by `sentinel.Sentinel._record_lesson`.
    LESSON = "lesson"
    #: One firing of one automation: what it proposed, filed and deduped
    #: (docs/AUTOMATIONS.md §2.3). `attempt_id` is NULL — it is fleet-level.
    ORIGINATE = "originate"
    #: The clock's own record: fired / skipped / error, per automation.
    SCHEDULE = "schedule"

    #: A merged PR was reverted. #9 defines the revert signal (−3 merit) but
    #: ships no writer yet; the kind exists so the signal lands the day a
    #: writer does, and the credits burn hook (`Reconcile.burn_for_revert`)
    #: debits the area when it does.
    REVERT = "revert"

    #: The fleet merged the base branch into a PR head that had fallen behind
    #: it (#200). `payload.reason` is `stale-base`.
    REBASE = "rebase"


class ModelRef(BaseModel):
    """What a lease hands a pod. A pod never holds a model name from config."""

    name: str
    #: Logical model this deployment belongs to (`Qwen3.8-27B-FP8` for
    #: `Qwen3.8-27B-FP8@a`). None means "group is the name" — see
    #: `Reconcile._pick_deployment`.
    group_name: str | None = None
    endpoint: str
    tier: Tier = Tier.IC
    ctx_tokens: int = 0
    caps: list[str] = Field(default_factory=list)
    probe_ok: bool | None = None
    probed_at: datetime | None = None

    @property
    def served_name(self) -> str:
        """The id the *serving* process answers to — what goes on the wire.

        `fleet.models` holds one row per deployment (`Qwen3.8-27B-FP8@a`), but
        vLLM only knows the model it was started with (`Qwen3.8-27B-FP8`), so a
        probe or a harness that sends the row name gets a 404 and the whole
        group reads as unhealthy. `name` stays the ledger key (pins, seats, KV
        reservations, `attempts.model_name`); `served_name` is the only thing
        that may leave this process for the model plane.
        """
        return self.group_name or self.name


class Limits(BaseModel):
    """Per-attempt budget the sentinel enforces."""

    wall_s: int = 1800
    tokens: int = 2_000_000
    stall_s: int = 900


class Policy(BaseModel):
    """`attempts.policy` — re-read before every tool call served by fleet-mcp."""

    paused: bool = False
    #: The pod runs inside a tmux session a human can `fleet attach` to. Set by
    #: `fleet run --interactive`, read by the harness factory.
    interactive: bool = False
    enforce_usage: bool = False
    review_session: str | None = None
    tools: list[str] = Field(default_factory=list)
    egress: list[str] = Field(default_factory=list)
    tier_ceiling: Tier | None = None
    stall_s: int | None = None
    wall_s: int | None = None
    tokens: int | None = None

    def limits(self, defaults: Limits | None = None) -> Limits:
        """Overlay the policy's overrides on top of `defaults`."""
        base = defaults or Limits()
        return Limits(
            wall_s=self.wall_s if self.wall_s is not None else base.wall_s,
            tokens=self.tokens if self.tokens is not None else base.tokens,
            stall_s=self.stall_s if self.stall_s is not None else base.stall_s,
        )

    def allows(self, tool: str) -> bool:
        """Empty allowlist means 'nothing declared yet' → allow; a non-empty one is exact."""
        if self.paused:
            return False
        return not self.tools or tool in self.tools


class Admission(BaseModel):
    """The answer from `admit.admit()` — withhold on any uncertainty."""

    ok: bool
    reason: str = ""
    ctx_reserve: int = 0


class Route(BaseModel):
    """One row per (repo, issue): the routing decision everything downstream reads."""

    id: int | None = None
    repo: str
    issue: int
    labels_seen: list[str] | dict[str, Any] = Field(default_factory=list)
    workflow: str
    change_class: str
    risk: list[str] = Field(default_factory=list)
    owner: str = "agent"
    required_evidence: list[str] = Field(default_factory=list)
    decided_by: str = "triage:rules"
    created_at: datetime | None = None


#: How much of a subject's digest the short display form keeps. Four bytes of
#: sha256 is already more than enough to separate the documents one batch holds.
SUBJECT_REF_DIGEST_CHARS = 8


class Subject(BaseModel):
    """What a submit-triggered run is *about*, when it is not a Gitea issue.

    `{kind: "document", ref: "sha256:<hash>", source: "pprbd", uri: "s3://…"}`
    (cornerstone/fleet#222). Only `ref` is required — it is the identity the
    submitter and the ledger agree on — and extra keys are kept verbatim,
    because the submitter knows things about its own subject that fleet does
    not and must not have to teach fleet before it can queue work.
    """

    model_config = ConfigDict(extra="allow")

    kind: str = "document"
    ref: str
    source: str = ""
    uri: str = ""


def subject_ref(subject: Mapping[str, Any] | None) -> str:
    """The short display form of a subject: `document:sha256:abcd1234…`.

    Long enough to tell two documents apart at a glance, short enough to sit in
    the column where an issue number goes.
    """
    if not subject:
        return ""
    ref = str(subject.get("ref") or "")
    kind = str(subject.get("kind") or "subject")
    head, sep, digest = ref.partition(":")
    if sep and len(digest) > SUBJECT_REF_DIGEST_CHARS:
        ref = f"{head}:{digest[:SUBJECT_REF_DIGEST_CHARS]}…"
    return f"{kind}:{ref}" if ref else kind


def run_ref(issue: int | None, subject: Mapping[str, Any] | None = None) -> str:
    """How a run names its target — `#1420` for an issue, the subject otherwise.

    Every surface that used to print `#{issue}` calls this instead, so a
    subject-keyed run reads as itself rather than as `#None` (#222).
    """
    if issue is not None:
        return f"#{issue}"
    return subject_ref(subject) or "(no target)"


class Run(BaseModel):
    id: str
    repo: str
    #: None for a submit-triggered run: its target is `subject`, not an issue.
    issue: int | None = None
    workflow: str
    #: hyphen slug from the issue title, <= SLUG_MAX_LEN chars
    name: str = ""
    #: The document/record a `submit` workflow was queued for (#222). NULL for
    #: every issue-keyed run, which is still all of them on a code workflow.
    subject: dict[str, Any] | None = None
    #: Groups the runs one `POST /api/runs` with `subjects: [...]` created, so a
    #: batch of 200 documents can be followed as one thing.
    batch_id: str | None = None
    route_id: int | None = None
    parent_run_id: str | None = None
    task_id: str | None = None
    state: State = State.QUEUED
    #: Operator overrides from `fleet run`: harness, model, interactive, by.
    #: Empty for every run the label scan opens.
    overrides: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime | None = None
    closed_at: datetime | None = None

    # A computed field, not a plain property: every panel and every API consumer
    # reads a serialized run, and a subject-keyed run whose dump carried only
    # `issue: null` renders as `#None` — which would be the first thing anyone
    # saw of this feature (#222).
    @computed_field  # type: ignore[prop-decorator]
    @property
    def ref(self) -> str:
        """`#1420`, or `document:sha256:…` for a subject-keyed run."""
        return run_ref(self.issue, self.subject)


class Attempt(BaseModel):
    id: str
    run_id: str
    n: int
    state: State = State.QUEUED
    #: The `FailureClass` closed vocabulary, or a free-form `gate:<name>` when a
    #: named check parked the run (#305) — so a parked extract run is not NULL on
    #: a failure-class dashboard. Read back from a `text` column, hence `str`.
    failure_class: FailureClass | str | None = None
    outcome: Outcome | None = None
    reason: str | None = None
    node: str | None = None
    branch: str | None = None
    harness: str | None = None
    model_name: str | None = None
    model_endpoint: str | None = None
    ctx_reserve: int | None = None
    #: Merit-ledger keys (spec 13b). Recorded in phase 1 so the phase-2
    #: `fleet.merit` view has history; nothing reads them yet.
    prompt_version: str | None = None
    effort: str | None = None
    area: str | None = None
    #: Path to the harness transcript (the file `fleet watch`'s `t` tails).
    session_log: str | None = None
    lease_expires: datetime | None = None
    policy: Policy = Field(default_factory=Policy)
    tokens_in: int = 0
    tokens_out: int = 0
    tokens_cache: int = 0
    wall_s: int = 0
    started_at: datetime | None = None
    ended_at: datetime | None = None

    @field_validator("failure_class", mode="before")
    @classmethod
    def _coerce_failure_class(cls, value: FailureClass | str | None) -> FailureClass | str | None:
        """Keep the closed vocabulary as the `FailureClass` enum, accept the rest.

        Without this, a `FailureClass | str` union reads the four standard values
        back as plain strings and `is FailureClass.INFRA` stops holding; and a
        `FailureClass`-only field rejects the free-form `gate:<name>` a named
        check writes on a park (#305). So a value that is a member of the enum
        stays the member, and anything else passes through as the string it is.
        """
        if value is None or isinstance(value, FailureClass):
            return value
        if isinstance(value, str):
            try:
                return FailureClass(value)
            except ValueError:
                return value
        return value

    @property
    def tokens_total(self) -> int:
        return self.tokens_in + self.tokens_out + self.tokens_cache


class Event(BaseModel):
    id: int
    attempt_id: str | None = None
    ts: datetime
    kind: str
    payload: dict[str, Any] = Field(default_factory=dict)


class Question(BaseModel):
    """A `question` event, joined with its `answer` event if one exists."""

    qid: str
    attempt_id: str | None = None
    ts: datetime
    summary: str = ""
    q_class: str = ""
    category: str = "other"
    answer_route: str = "human"
    options: list[str] = Field(default_factory=list)
    ttl_s: int = 14400
    answered: bool = False
    answer: str | None = None
    answered_by: str | None = None
    answered_at: datetime | None = None
    # Joined from the run when listing: a question outlives the attempt in
    # `active` (parked, declined, TTL), and the panel still has to say which
    # issue it is about rather than a 4-hex attempt id.
    repo: str | None = None
    issue: int | None = None
    run_name: str | None = None
    attempt_state: str | None = None


SLUG_MAX_LEN = 40
_SLUG_STRIP_RE = re.compile(r"[^a-z0-9]+")


def slugify(title: str, max_len: int = SLUG_MAX_LEN) -> str:
    """`"Dead package-report button" -> "dead-package-report-button"`.

    Lowercase, ASCII, `[a-z0-9-]` only, never longer than `max_len`, and
    truncation happens on a word boundary when there is one, so the slug still
    reads as words rather than a cut-off token.
    """
    ascii_title = unicodedata.normalize("NFKD", title or "").encode("ascii", "ignore").decode()
    slug = _SLUG_STRIP_RE.sub("-", ascii_title.lower()).strip("-")
    if len(slug) <= max_len:
        return slug
    cut = slug[:max_len]
    if "-" in cut and slug[max_len] != "-":
        cut = cut.rsplit("-", 1)[0]
    return cut.strip("-")


#: How one tool call reads on the panel. `{}` is filled from the event payload.
_TOOL_PHRASES: dict[str, str] = {
    "git.status": "Checking git status",
    "git.diff": "Reading the diff",
    "git.commit": "Committed changes",
    "git.push": "Pushed the branch",
    "gitea.comment": "Commented on the issue",
    "gitea.label": "Edited labels",
    "gitea.pr.open": "Opened the PR",
    "gitea.issue.create": "Filed a child issue",
    "ci.status": "Checking CI status",
    "tests.run": "Running tests.run",
    "build.run": "Running build.run",
    "browser.screenshot": "Taking a screenshot",
    "eject": "Ejecting",
    "partial": "Marking partial",
    "ask": "Asking a question",
    "request_approval": "Requesting approval",
}


def _tool_phrase(payload: Mapping[str, Any]) -> str:
    tool = str(payload.get("tool") or "a tool")
    args = payload.get("args") or {}
    if not isinstance(args, Mapping):
        args = {}
    phrase = _TOOL_PHRASES.get(tool, f"Called {tool}")
    if tool == "git.commit":
        paths = args.get("paths") or payload.get("paths") or []
        if isinstance(paths, list) and paths:
            phrase = f"Committed {len(paths)} file{'s' if len(paths) != 1 else ''}"
    elif tool in ("tests.run", "build.run"):
        against = args.get("against") or payload.get("against")
        if against:
            phrase = f"{phrase} against {against}"
    if payload.get("ok") is False:
        err = payload.get("error")
        return f"{phrase} — failed{f': {err}' if err else ''}"
    return phrase


def activity_phrase(kind: str | None, payload: Mapping[str, Any] | None = None) -> str:
    """A short verb phrase describing one event, for the pods row/tile.

    Pure and total: an unknown kind degrades to the kind itself rather than
    raising, because this renders a live panel.
    """
    p: Mapping[str, Any] = payload or {}
    k = str(kind or "")
    if k == EventKind.TOOL_CALL:
        return _tool_phrase(p)
    if k == EventKind.EVIDENCE:
        etype = p.get("type", "artifact")
        return f"Recorded evidence {etype}" if p.get("ok", True) else f"Evidence {etype} failed"
    if k == EventKind.QUESTION:
        qid = str(p.get("qid", "")).upper()
        qclass = p.get("class") or p.get("q_class")
        return f"Asked {qid} ({qclass})" if qclass else f"Asked {qid}".strip()
    if k == EventKind.ANSWER:
        return f"Answered {str(p.get('qid', '')).upper()}".strip()
    if k == EventKind.VERDICT:
        return f"Review {p.get('verdict', 'recorded')}"
    if k == EventKind.VERIFY:
        gaps = ", ".join(str(g) for g in (p.get("gaps") or []))
        return f"Verified with gaps ({gaps})" if gaps else "Verified"
    if k == EventKind.PUSH:
        return "Pushed the branch"
    if k == EventKind.CI:
        return f"CI {p.get('status', 'pending')}"
    if k == EventKind.MERGE:
        return "Merged"
    if k == EventKind.FAILURE:
        return f"Failed ({p.get('failure_class', 'unknown')})"
    if k == EventKind.ADMISSION:
        return f"Nothing admitted ({p.get('reason') or 'reason unknown'})"
    if k == EventKind.LEASE:
        return {"acquire": "Leased", "release": "Released the lease"}.get(str(p.get("action")), "Renewed the lease")
    if k == EventKind.BUDGET:
        return f"Spent {int(p.get('total', 0)):,} tokens"
    if k == EventKind.POLICY:
        return "Policy updated"
    if k == EventKind.MESSAGE:
        return f"Message from {p.get('by') or 'a human'}"
    if k == EventKind.ROUTE:
        return "Routed"
    if k == EventKind.ORIGINATE:
        filed = int(p.get("filed", 0) or 0)
        return f"{p.get('automation', 'an automation')} filed {filed} issue{'' if filed == 1 else 's'}"
    if k == EventKind.SCHEDULE:
        return f"{p.get('automation', 'an automation')} {p.get('status', 'fired')}"
    if k in (EventKind.ATTEMPT_START, EventKind.RUN_START):
        return f"Entered {p.get('state', 'queued')}"
    if k in (EventKind.ATTEMPT_END, EventKind.RUN_END):
        return f"Finished: {p.get('state', 'done')}"
    return k or ""


__all__ = [
    "ACTIVE_BRANCH_STATES",
    "NON_CONSUMING_FAILURES",
    "SLUG_MAX_LEN",
    "SUBJECT_REF_DIGEST_CHARS",
    "TERMINAL_STATES",
    "Admission",
    "Attempt",
    "Event",
    "EventKind",
    "FailureClass",
    "Limits",
    "ModelRef",
    "Outcome",
    "Policy",
    "Question",
    "Route",
    "Run",
    "State",
    "Subject",
    "Tier",
    "Verdict",
    "activity_phrase",
    "run_ref",
    "slugify",
    "subject_ref",
]
