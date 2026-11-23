"""`logsweep` — sweep corner's prod logs and file correlated, prioritised bugs (§5.2).

Deterministic and host-side: no model is called anywhere in this file. It reads a
window of Loki, normalises and clusters the lines, ranks the clusters against a
fixed rubric, correlates each one against the issues `logsweep` already filed,
and returns `Proposal`s. The loop does the filing.

Three things about the real log stream drove the design; all three were checked
against prod (`corn3r-ingest`, 2026-09-04) rather than assumed:

* **corner-client and corner-mcp emit one JSON object per line** — `ts, level,
  component, msg, request_id, route, method, status, duration_ms, user_id,
  username` — so clustering is done on *fields*, not on a normalised blob. The
  blob normaliser is the fallback for everything else.
* **corner-mcp carries its traceback inside the JSON `exc` field**, one string
  with embedded newlines, so a real traceback cluster key (exception type + last
  frame) is recoverable from a single Loki entry.
* **dagster's tracebacks are not.** journald ships each frame as its own entry,
  and Loki hands them back out of order. Standalone frames and Python source
  scaffolding are discarded; the exception line is recognised and keyed by type.
  Actionable detail lines still cluster independently. We do not infer a shared
  traceback from timestamps or discard actual errors to coalesce those clusters.
* **a dagster run failure is several lines, not one.** corner's ingest logger
  emits one failed run as a JSON PIPELINE_FAILURE with a structured
  `dagster_event` payload, a JSON STEP_FAILURE whose traceback sits in `msg`,
  the sensor's `{"msg": "dagster run failed", "job": …}` line, and journald's
  plain `<ts> - dagster - ERROR - …` copies of the first two — so those lines
  are keyed by the structured `(unit, job_name, step_key)` triple (from the
  payload, or from `msg` when it is absent), never by the message text, and a
  RUN/PIPELINE_FAILURE line folds into a STEP_FAILURE cluster from the same
  window when its failed steps are covered there (corner #2359-#2363: one
  failure used to file five issues).

Secrets are masked before a line is ever put in a proposal body, and user
identifiers (the `user_id` sha and `username`) are masked too: an issue is a
public artifact in a repo the customer can read, and "who hit the bug" is not what makes
the bug fixable.
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from fleet.loki import LokiClient, LokiEntry, LokiLike, LokiUnreachable
from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

# --------------------------------------------------------------------- defaults
# Every one of these is overridable as a `params:` key; the values here are the
# defaults written into docs/FLEET_ALGORITHM.md §14.

#: The §5.2 sweep query, verbatim. `error` is what catches the client's JSON
#: `"status":500` lines in practice — those carry the word in `msg` — so the
#: `status=5\d\d` alternative is for plain-text units, not for the JSON ones.
DEFAULT_QUERY = (
    '{host="corn3r-ingest", unit=~"corner-client.service|corner-mcp.service|dagster.*"} '
    r'|~ "(?i)error|traceback|exception|status=5\\d\\d"'
)
DEFAULTS: dict[str, Any] = {
    "query": DEFAULT_QUERY,
    #: Sweep window. The cron is every 2 h, so the window is 2 h: overlapping
    #: windows would double-count into the "+N" bump comments.
    "window_h": 2.0,
    #: Lines pulled from Loki per firing (§5.2 step 1).
    "line_limit": 5000,
    #: Byte budget for those lines. 5000 prod JSON lines average ~700 B.
    "max_bytes": 4_000_000,
    #: A cluster that is neither a traceback nor a 5xx needs this many hits to
    #: be worth a human's attention at all (§5.2 step 3, "noise floor").
    "noise_floor": 3,
    #: Traceback hits at or above this in one window are `critical`.
    "critical_traceback_count": 10,
    #: Any cluster at or above this is at least `high`.
    "high_count": 5,
    #: Proposals per firing, highest count first (§5.2 cap).
    "max_proposals": 10,
    #: Raw sample lines quoted in an issue body.
    "sample_lines": 5,
    #: Routes that are *supposed* to be hit constantly and whose failures are
    #: monitoring noise, not bugs.
    "health_routes": ["/health", "/ready", "/api/mcp/health", "/api/health"],
    #: A cluster first seen this many hours after a deploy names that deploy.
    "deploy_window_h": 2.0,
    #: Loki HTTP timeout, host-side.
    "timeout_s": 30.0,
    #: The label every issue this originator files carries; also how it finds
    #: its own prior issues to correlate against.
    "source_label": "source:telemetry",
}

#: `unit` -> the `area:` label. First matching prefix wins.
AREA_BY_UNIT: tuple[tuple[str, str], ...] = (
    ("corner-client", "area:client"),
    ("corner-mcp", "area:mcp"),
    ("dagster", "area:pipeline"),
)

#: Traceback scaffolding that carries no signal on its own. journald ships these
#: as standalone entries, and a cluster of 40 "Traceback (most recent call
#: last):" lines is a fact about journald, not about corner.
SCAFFOLDING = (
    "traceback (most recent call last):",
    "the above exception was caused by the following exception:",
    "during handling of the above exception, another exception occurred:",
    "the above exception was the direct cause of the following exception:",
)

# ---------------------------------------------------------------------- masking

_MASKS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 ***"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]+"), "***jwt***"),
    (
        re.compile(
            r"(?i)\b((?:api[_-]?key|access[_-]?token|secret|token|password|passwd|authorization)"
            r"\"?\s*[:=]\s*\"?)(?!null\b|none\b|bearer\b|\*\*\*)[^\s\"',}]{4,}"
        ),
        r"\1***",
    ),
    (re.compile(r"://([^:/@\s\"]+):([^@/\s\"]+)@"), "://***:***@"),
    (re.compile(r"(?i)\"(user_?(?:id|name)|username|email)\"\s*:\s*\"[^\"]*\""), r'"\1": "***"'),
    (re.compile(r"\b[0-9a-fA-F]{32,}\b"), "***"),
)


def mask(text: str) -> str:
    """Strip secrets and user identifiers out of a log line."""
    out = text
    for pattern, repl in _MASKS:
        out = pattern.sub(repl, out)
    return out


# ------------------------------------------------------------------ normalising

_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_ISO_TS = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|\s?[+-]\d{2}:?\d{2})?")
_UUID = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
_HEXID = re.compile(r"\b(?=[0-9a-fA-F]*\d)[0-9a-fA-F]{8,}\b")
_IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")
#: A trailing `\b` would miss `12.5ms`, which is exactly the shape durations have.
_FLOAT = re.compile(r"\b\d+\.\d+")
#: "numbers >3 digits" (§5.2 step 2) — 4 digits and up.
_LONGNUM = re.compile(r"\b\d{4,}\b")
_WS = re.compile(r"\s+")


def normalise(text: str) -> str:
    """Collapse a line to the shape it shares with every other instance of itself."""
    out = _ANSI.sub("", text)
    out = _ISO_TS.sub("<ts>", out)
    out = _UUID.sub("<uuid>", out)
    out = _IPV4.sub("<ip>", out)
    out = _HEXID.sub("<id>", out)
    out = _FLOAT.sub("<f>", out)
    out = _LONGNUM.sub("<n>", out)
    return _WS.sub(" ", out).strip()


_FRAME = re.compile(r'File "([^"]+)", line \d+, in (\S+)')
_EXC_LINE = re.compile(r"^([A-Za-z_][\w.]*(?:Error|Exception))\s*:")
_SOURCE_OPEN_CALL = re.compile(r"(?:raise\s+|(?:self|cls)\.)(?:[A-Za-z_]\w*\.)*[A-Za-z_]\w*\(\s*")


def _standalone_scaffolding(line: str) -> bool:
    """Recognise isolated Python traceback syntax, never a whole error record."""
    text = line.strip()
    if "\n" in text or "\r" in text:
        return False
    if text.lower() in SCAFFOLDING or _FRAME.fullmatch(text):
        return True
    # Source excerpts are indented. Ordinary messages mentioning `raise` or a
    # method remain signals, including prose after a call ("self.f() failed").
    if not line[:1].isspace() or not text.startswith(("raise ", "self.", "cls.")):
        return False
    if _SOURCE_OPEN_CALL.fullmatch(text):
        return True
    try:
        statements = ast.parse(text).body
    except SyntaxError:
        return False
    if len(statements) != 1:
        return False
    statement = statements[0]
    return isinstance(statement, ast.Raise) or (
        text.startswith(("self.", "cls.")) and isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Call)
    )


def _frames(text: str) -> list[str]:
    """`file.py:function` for every `File "...", line N, in f` in `text`, in order."""
    out = []
    for path, func in _FRAME.findall(text):
        out.append(f"{path.rsplit('/', 1)[-1]}:{func}")
    return out


def _exception_type(text: str) -> str | None:
    """The exception type a traceback ends on."""
    for line in reversed([ln.strip() for ln in text.splitlines() if ln.strip()]):
        hit = _EXC_LINE.match(line)
        if hit:
            return hit.group(1)
    return None


# ------------------------------------------------- the dagster failure shapes
# Dagster emits one run failure as several differently-shaped lines (the
# 2026-09-15 find-buyers incident: five clusters, five issues, one root
# cause — corner #2359-#2363): the structured JSON PIPELINE_FAILURE with its
# `dagster_event` payload, the STEP_FAILURE whose traceback sits inside
# `msg`, the sensor's `{"msg": "dagster run failed", "job": …, "error": …}`,
# and journald's plain `<ts> - dagster - ERROR - <job> - <run_id> - <id> -
# [<step> - ] RUN_FAILURE|STEP_FAILURE - …` variants of the first two. The
# cluster key is the structured (unit, job, step) triple, never the message
# text, and a run-level line folds into a STEP_FAILURE cluster from the same
# window when its failed steps are covered there.

#: `job - run_id - event_id - [step - ] KIND - ` — the wire shape every
#: dagster failure line carries, structured or not. The run_id is a UUID,
#: which is what anchors the match: a line that merely *mentions* a job
#: name does not carry one.
_DAGSTER_EVENT_RE = re.compile(
    r"\b(?P<job>[A-Za-z_][\w.]*)\s+-\s+"
    r"(?P<run_id>[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\s+-\s+"
    r"\d+\s+-\s+"
    r"(?:(?P<step>[A-Za-z_][\w.]*)\s+-\s+)?"
    r"(?P<kind>RUN_FAILURE|PIPELINE_FAILURE|STEP_FAILURE)(?:\s+-|\s*$)"
)
#: `Steps failed: ['campaign_candidate_checks']` — the step list a run-level
#: line prints in human-readable text, present in every RUN_FAILURE shape.
_STEPS_FAILED_RE = re.compile(r"Steps failed:\s*\[([^\]]*)\]")
_QUOTED_NAME = re.compile(r"['\"]([A-Za-z_][\w.]*)['\"]")


def _dagster_event_fields(event: Any) -> tuple[str | None, str | None, tuple[str, ...]]:
    """`(job, step, steps)` out of a structured `dagster_event` payload.

    The payload is a nested wire-format list whose exact depth varies by event
    type, so this walks it recursively: the first dict carrying `job_name`
    names the job, the first dict carrying `step_key` names the failed step,
    and every `[name, None]` pair is a failed-step entry. A payload with no
    job at all yields `(None, None, ())` and the caller falls back to text.
    """
    job: str | None = None
    step: str | None = None
    steps: list[str] = []

    def walk(node: Any) -> None:
        nonlocal job, step
        if isinstance(node, dict):
            for key, value in node.items():
                if isinstance(value, str) and value:
                    if key == "job_name" and job is None:
                        job = value
                    elif key == "step_key" and value.lower() != "none" and step is None:
                        step = value
                walk(value)
        elif isinstance(node, (list, tuple)):
            if len(node) == 2 and isinstance(node[0], str) and node[1] is None:
                name = node[0]
                if name and name.lower() != "none" and name != job and name not in steps:
                    steps.append(name)
            for value in node:
                walk(value)

    walk(event)
    return job, step, tuple(steps)


def _dagster_identities(doc: Mapping[str, Any]) -> tuple[str | None, str | None, tuple[str, ...], str | None]:
    """`(job, step, steps, kind)` for one `component=ingest` JSON line.

    The structured `dagster_event` payload is authoritative; when it is
    absent (or carries no job) the identity comes from the line's own text —
    the `job` field and the `job - run_id - event_id - [step - ] KIND` shape
    in `msg`/`error`. `(None, …)` means the line is not a dagster failure
    line at all and must keep its ordinary key.
    """
    job: str | None = None
    step: str | None = None
    kind: str | None = None
    steps: tuple[str, ...] = ()
    event = doc.get("dagster_event")
    if isinstance(event, (list, tuple, dict)):
        job, step, steps = _dagster_event_fields(event)
        if isinstance(event, list) and event and isinstance(event[0], str):
            kind = event[0]
    if job is None:
        for field in ("job", "job_name"):
            value = doc.get(field)
            if isinstance(value, str) and value:
                job = value
                break
    text = " ".join(str(doc.get(k)) for k in ("msg", "error", "message") if doc.get(k))
    hit = _DAGSTER_EVENT_RE.search(text)
    if hit:
        job = job or hit.group("job")
        step = step or hit.group("step")
        kind = kind or hit.group("kind")
    if not steps:
        failed = _STEPS_FAILED_RE.search(text)
        if failed:
            steps = tuple(dict.fromkeys(_QUOTED_NAME.findall(failed.group(1))))
    return job, step, steps, kind


def _dagster_sample(
    entry: LokiEntry,
    *,
    masked: str,
    job: str,
    step: str | None,
    steps: tuple[str, ...],
    kind: str | None,
) -> Sample:
    """One dagster failure line, keyed by (unit, job, step) — never by message text."""
    unit = entry.unit or "unknown"
    target = step or (steps[0] if steps else "-")
    if step:
        signature = f"{job} / {step} failed"
    else:
        signature = f"{job}: {kind}" if kind else f"{job}: run failure"
    return Sample(
        ts=entry.ts,
        unit=unit,
        raw=masked,
        key=f"{unit}|dagster|{job}|{target}",
        signature=signature,
        dagster_job=job,
        dagster_step=step,
        dagster_steps=() if step else steps,
        dagster_kind=kind,
    )


# ------------------------------------------------------------------- one sample


@dataclass(frozen=True)
class Sample:
    """One log line, reduced to the facts clustering and ranking need."""

    ts: datetime
    unit: str
    raw: str
    key: str
    signature: str
    is_traceback: bool = False
    is_5xx: bool = False
    exc_type: str | None = None
    frames: tuple[str, ...] = ()
    route: str | None = None
    status: int | None = None
    user: str | None = None
    # Dagster failure identity (corner #2359-#2363): one Dagster run failure
    # is emitted as several differently-shaped lines (PIPELINE_FAILURE,
    # STEP_FAILURE, the sensor's "dagster run failed", with and without the
    # `<ts> - dagster - ERROR -` journald prefix), so the cluster key is the
    # structured (unit, job, step) triple, never the message text.
    dagster_job: str | None = None
    #: Set on a STEP_FAILURE line — the anchor of the cluster.
    dagster_step: str | None = None
    #: The failed steps a RUN/PIPELINE_FAILURE line lists; used to fold the
    #: line into a STEP_FAILURE cluster from the same window.
    dagster_steps: tuple[str, ...] = ()
    dagster_kind: str | None = None


def _route_is_health(route: str | None, health_routes: Sequence[str]) -> bool:
    if not route:
        return False
    bare = route.split("?", 1)[0].rstrip("/") or "/"
    return any(bare == h.rstrip("/") or bare.endswith(h.rstrip("/")) for h in health_routes)


def _json_doc(line: str) -> dict[str, Any] | None:
    stripped = line.lstrip()
    if not stripped.startswith("{"):
        return None
    try:
        doc = json.loads(stripped)
    except (ValueError, TypeError):
        return None
    return doc if isinstance(doc, dict) else None


def parse_entry(entry: LokiEntry, *, health_routes: Sequence[str]) -> Sample | None:
    """Turn one Loki entry into a `Sample`, or `None` when it should be swept out.

    Dropped: health-check routes, and traceback scaffolding lines that journald
    ships on their own.
    """
    unit = entry.unit or "unknown"
    masked = mask(entry.line)
    doc = _json_doc(entry.line)

    if doc is not None:
        route = doc.get("route") or doc.get("path")
        route = str(route) if route else None
        if _route_is_health(route, health_routes):
            return None
        status = doc.get("status")
        status = status if isinstance(status, int) else None
        msg = str(doc.get("msg") or "")
        exc = str(doc.get("exc") or doc.get("exception") or doc.get("stack") or "")
        user = doc.get("username") or doc.get("user_id")
        user = "***" if user not in (None, "", "null") else None

        # corner's ingest logger speaks dagster in several line shapes for one
        # run failure; the (unit, job, step) triple is the only key that
        # coalesces them (corner #2359-#2363).
        if doc.get("component") == "ingest":
            job, step, steps, kind = _dagster_identities(doc)
            if job:
                return _dagster_sample(entry, masked=masked, job=job, step=step, steps=steps, kind=kind)

        if exc and ("Traceback" in exc or _FRAME.search(exc)):
            frames = _frames(exc)
            exc_type = _exception_type(exc) or "UnknownError"
            last = frames[-1] if frames else "-"
            return Sample(
                ts=entry.ts,
                unit=unit,
                raw=masked,
                key=f"{unit}|tb|{exc_type}|{last}",
                signature=f"{exc_type} in {last}" + (f" — {normalise(msg)}" if msg else ""),
                is_traceback=True,
                exc_type=exc_type,
                frames=tuple(frames),
                route=route,
                status=status,
                user=user,
            )

        if status is not None and 500 <= status < 600:
            return Sample(
                ts=entry.ts,
                unit=unit,
                raw=masked,
                key=f"{unit}|5xx|{status}|{route or '-'}|{normalise(msg)}",
                signature=normalise(msg) or f"{status} on {route}",
                is_5xx=True,
                route=route,
                status=status,
                user=user,
            )

        body = normalise(msg) or normalise(masked)
        return Sample(
            ts=entry.ts,
            unit=unit,
            raw=masked,
            key=f"{unit}|log|{route or '-'}|{body}",
            signature=body,
            route=route,
            status=status,
            user=user,
        )

    # ---- unstructured (dagster, and anything else journald carries verbatim)
    plain = _ANSI.sub("", entry.line)
    if _standalone_scaffolding(plain):
        return None
    text = plain.strip()
    # journald's `<ts> - dagster - ERROR - …` copy of a failure line is the
    # same dagster event as its JSON twin, keyed the same way.
    if unit.startswith("dagster"):
        hit = _DAGSTER_EVENT_RE.search(text)
        if hit:
            failed = _STEPS_FAILED_RE.search(text)
            steps = tuple(dict.fromkeys(_QUOTED_NAME.findall(failed.group(1)))) if failed else ()
            return _dagster_sample(
                entry, masked=masked, job=hit.group("job"), step=hit.group("step"), steps=steps, kind=hit.group("kind")
            )
    body = normalise(text)
    exc_type = _exception_type(text)
    frames = _frames(text)
    if exc_type:
        last = frames[-1] if frames else "-"
        return Sample(
            ts=entry.ts,
            unit=unit,
            raw=masked,
            key=f"{unit}|tb|{exc_type}|{last}",
            signature=f"{exc_type}: {body[:160]}",
            is_traceback=True,
            exc_type=exc_type,
            frames=tuple(frames),
        )
    return Sample(
        ts=entry.ts,
        unit=unit,
        raw=masked,
        key=f"{unit}|raw|{body}",
        signature=body,
        frames=tuple(frames),
    )


# ---------------------------------------------------------------------- cluster


@dataclass
class Cluster:
    """Every sample that shares a key, plus what the rubric needs to rank it."""

    key: str
    unit: str
    signature: str
    count: int = 0
    first_seen: datetime | None = None
    last_seen: datetime | None = None
    is_traceback: bool = False
    is_5xx: bool = False
    exc_type: str | None = None
    frames: tuple[str, ...] = ()
    samples: list[str] = field(default_factory=list)
    routes: Counter[str] = field(default_factory=Counter)
    statuses: Counter[int] = field(default_factory=Counter)
    users: Counter[str] = field(default_factory=Counter)

    def add(self, sample: Sample, *, sample_lines: int) -> None:
        self.count += 1
        self.first_seen = sample.ts if self.first_seen is None else min(self.first_seen, sample.ts)
        self.last_seen = sample.ts if self.last_seen is None else max(self.last_seen, sample.ts)
        self.is_traceback = self.is_traceback or sample.is_traceback
        self.is_5xx = self.is_5xx or sample.is_5xx
        self.exc_type = self.exc_type or sample.exc_type
        if sample.frames and not self.frames:
            self.frames = sample.frames
        if len(self.samples) < sample_lines:
            self.samples.append(sample.raw)
        if sample.route:
            self.routes[sample.route] += 1
        if sample.status is not None:
            self.statuses[sample.status] += 1
        if sample.user:
            self.users[sample.user] += 1

    @property
    def origin_key(self) -> str:
        """The stable `fleet.origins` key: short, opaque, and derived from `key` only."""
        return hashlib.sha1(self.key.encode("utf-8")).hexdigest()[:16]  # noqa: S324 - dedup id, not a credential

    @property
    def area_label(self) -> str | None:
        for prefix, label in AREA_BY_UNIT:
            if self.unit.startswith(prefix):
                return label
        return None


def cluster(samples: Iterable[Sample], *, sample_lines: int) -> list[Cluster]:
    """Group samples by key; the largest cluster first.

    Dagster run failures fold: a RUN/PIPELINE_FAILURE line whose failed steps
    include a step that has a STEP_FAILURE sample in the same window joins
    that step's cluster (corner #2359-#2363 — one run failure used to file
    five issues, one per message shape). Everything else keys exactly as
    before.
    """
    samples = list(samples)
    step_keys = {
        f"{s.unit}|dagster|{s.dagster_job}|{s.dagster_step}" for s in samples if s.dagster_job and s.dagster_step
    }
    by_key: dict[str, Cluster] = {}
    for sample in samples:
        key = sample.key
        if sample.dagster_job:
            if sample.dagster_step:
                key = f"{sample.unit}|dagster|{sample.dagster_job}|{sample.dagster_step}"
            elif sample.dagster_steps:
                covered = next(
                    (
                        st
                        for st in sample.dagster_steps
                        if f"{sample.unit}|dagster|{sample.dagster_job}|{st}" in step_keys
                    ),
                    sample.dagster_steps[0],
                )
                key = f"{sample.unit}|dagster|{sample.dagster_job}|{covered}"
            else:
                key = f"{sample.unit}|dagster|{sample.dagster_job}|-"
        entry = by_key.get(key)
        if entry is None:
            if sample.dagster_job:
                step = key.rsplit("|", 1)[-1]
                signature = (
                    f"{sample.dagster_job} / {step} failed" if step != "-" else f"{sample.dagster_job}: run failure"
                )
            else:
                signature = sample.signature
            entry = Cluster(key=key, unit=sample.unit, signature=signature)
            by_key[key] = entry
        entry.add(sample, sample_lines=sample_lines)
    return sorted(by_key.values(), key=lambda c: (-c.count, c.key))


def priority(c: Cluster, *, params: Mapping[str, Any]) -> str:
    """§5.2 step 3, in one place.

    critical — a 5xx on a real route (health routes never reach here), or a
    traceback seen `critical_traceback_count`+ times in the window.
    high — any traceback, or any cluster at `high_count`+.
    medium — everything else that cleared the noise floor.
    """
    if c.is_5xx or (c.is_traceback and c.count >= int(params["critical_traceback_count"])):
        return "critical"
    if c.is_traceback or c.count >= int(params["high_count"]):
        return "high"
    return "medium"


def above_noise_floor(c: Cluster, *, params: Mapping[str, Any]) -> bool:
    """Rate-only clusters need `noise_floor` hits; tracebacks and 5xx never do."""
    if c.is_traceback or c.is_5xx:
        return True
    return c.count >= int(params["noise_floor"])


# ------------------------------------------------------------------ correlation

#: The marker the loop writes into every filed issue body (§2.2).
ORIGIN_MARKER = re.compile(r"<!--\s*fleet:origin\s+(\S+)\s+(\S+)\s*-->")
#: The marker *this* originator writes, so a later firing can find shared frames.
FRAMES_MARKER = re.compile(r"<!--\s*logsweep:frames\s+([^>]*?)\s*-->")


@dataclass
class KnownIssue:
    """An open issue this originator (or a sibling sweep) already filed."""

    number: int
    origin_key: str | None
    frames: frozenset[str]


def read_known_issues(issues: Iterable[Any], *, originator: str = "logsweep") -> list[KnownIssue]:
    """Parse the origin/frames markers out of open `source:telemetry` issues."""
    known: list[KnownIssue] = []
    for issue in issues:
        body = getattr(issue, "body", "") or ""
        origin = None
        hit = ORIGIN_MARKER.search(body)
        if hit and hit.group(1) == originator:
            origin = hit.group(2)
        frames_hit = FRAMES_MARKER.search(body)
        frames = frozenset(f.strip() for f in (frames_hit.group(1).split(",") if frames_hit else []) if f.strip())
        known.append(KnownIssue(number=int(getattr(issue, "number", 0)), origin_key=origin, frames=frames))
    return known


async def _recent_deploys(ctx: OriginateContext, repo: str, since: datetime) -> list[tuple[datetime, str]]:
    """`(finished_at, sha)` for successful deploy runs since `since` — best effort.

    The Gitea Actions API is WP-C1's file to add (`gitea.py`), so this reaches for
    it *structurally*: a client that grew `list_action_runs` lights this up, and a
    client that has not simply gets no deploy line in the body. Guessing at C1's
    signature here would be worse than a missing sentence in an issue.
    """
    fetch = getattr(ctx.gitea, "list_action_runs", None)
    if fetch is None:
        return []
    try:
        runs = await fetch(repo, status="success", since=since)
    except Exception as exc:  # noqa: BLE001 - a deploy hint is never worth failing the sweep
        ctx.log.warning("logsweep: deploy correlation unavailable: %s: %s", type(exc).__name__, exc)
        return []
    out: list[tuple[datetime, str]] = []
    for run in runs or []:
        name = str(getattr(run, "name", "") or getattr(run, "workflow", "") or "")
        if "deploy" not in name.lower():
            continue
        when = getattr(run, "finished_at", None) or getattr(run, "updated_at", None)
        sha = str(getattr(run, "head_sha", "") or getattr(run, "sha", "") or "")
        if isinstance(when, str):
            try:
                when = datetime.fromisoformat(when.replace("Z", "+00:00"))
            except ValueError:
                continue
        if isinstance(when, datetime) and sha:
            out.append((when if when.tzinfo else when.replace(tzinfo=UTC), sha))
    return out


# -------------------------------------------------------------------- the body


def _window_label(hours: float) -> str:
    return f"{int(hours)}h" if float(hours).is_integer() else f"{hours}h"


def _distribution(counter: Counter[Any], limit: int = 5) -> str:
    if not counter:
        return "—"
    return ", ".join(f"`{k}` ×{n}" for k, n in counter.most_common(limit))


def build_body(
    c: Cluster,
    *,
    query: str,
    window_h: float,
    prio: str,
    related: Sequence[int],
    deploy_sha: str | None,
    now: datetime,
) -> str:
    """The issue body: what happened, how often, to which routes, and how to re-run it."""
    first = c.first_seen.isoformat(timespec="seconds") if c.first_seen else "?"
    last = c.last_seen.isoformat(timespec="seconds") if c.last_seen else "?"
    samples = "\n".join(line[:1000] for line in c.samples) or "(no sample captured)"
    lines = [
        f"Found by the `logsweep` automation sweeping the last {_window_label(window_h)} of prod logs.",
        "",
        f"- **unit**: `{c.unit}`",
        f"- **count in window**: {c.count}",
        f"- **priority**: `{prio}` "
        f"({'traceback' if c.is_traceback else '5xx' if c.is_5xx else 'rate'}"
        f"{', exception ' + c.exc_type if c.exc_type else ''})",
        f"- **first seen**: {first}",
        f"- **last seen**: {last}",
        f"- **routes**: {_distribution(c.routes)}",
        f"- **status codes**: {_distribution(c.statuses)}",
        f"- **distinct users affected**: {len(c.users)} (identifiers masked)",
    ]
    if c.frames:
        lines.append(f"- **stack**: {' → '.join(f'`{f}`' for f in c.frames[-4:])}")
    if deploy_sha:
        lines.append(f"- **first seen within the deploy window of** `{deploy_sha[:12]}`")
    for number in related:
        lines.append(f"- related: #{number}")
    lines += [
        "",
        "### Sample lines (secrets and user identifiers masked)",
        "",
        "```",
        samples,
        "```",
        "",
        "### Reproduce",
        "",
        "```logql",
        query,
        "```",
        "",
        f"Window: `{(now - timedelta(hours=window_h)).isoformat(timespec='seconds')}` → "
        f"`{now.isoformat(timespec='seconds')}`.",
        "",
        f"<!-- logsweep:cluster {c.key} -->",
        f"<!-- logsweep:frames {','.join(c.frames)} -->",
    ]
    return "\n".join(lines)


def build_title(c: Cluster, *, prio: str) -> str:
    short = c.unit.removeprefix("corner-").removesuffix(".service") or c.unit
    signature = _WS.sub(" ", c.signature).strip() or c.key
    title = f"{short}: {signature}"
    return title[:160]


# --------------------------------------------------------------------- the sweep


@register("logsweep")
class LogSweep:
    """Cron originator (§5.2). One firing = one Loki window = up to 10 proposals."""

    name = "logsweep"

    def __init__(self, loki: LokiLike | None = None) -> None:
        #: Injected in tests (`FakeLoki`); built from config on the real path.
        self._loki = loki

    def _params(self, ctx: OriginateContext) -> dict[str, Any]:
        """The shipped defaults, overridden by the automation's `params:` block."""
        return {**DEFAULTS, **ctx.params}

    def _client(self, ctx: OriginateContext, params: Mapping[str, Any]) -> LokiLike:
        """The injected fake in tests; otherwise a client on `params.loki_url` or config."""
        if self._loki is not None:
            return self._loki
        telemetry = getattr(ctx.cfg, "telemetry", None)
        url = str(params.get("loki_url") or (telemetry.loki_url if telemetry else ""))
        return LokiClient(url, timeout_s=float(params["timeout_s"]))

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        params = self._params(ctx)
        repo = ctx.repo
        window_h = float(params["window_h"])
        end = ctx.now
        start = end - timedelta(hours=window_h)
        query = str(params["query"])

        loki = self._client(ctx, params)
        try:
            result = await loki.query_range(
                query,
                start=start,
                end=end,
                limit=int(params["line_limit"]),
                max_bytes=int(params["max_bytes"]),
            )
        except LokiUnreachable as exc:
            # The relay is the normal reason (app VLAN -> 41). Files nothing, says why.
            ctx.log.warning("logsweep: loki unreachable, filing nothing: %s", exc)
            return []
        except Exception as exc:  # noqa: BLE001 - one automation must never kill the tick
            ctx.log.warning("logsweep: sweep failed (%s): %s", type(exc).__name__, exc)
            return []

        if result.truncated:
            ctx.log.info("logsweep: window truncated at %d lines / %d bytes", len(result.entries), result.bytes_read)

        health = list(params["health_routes"])
        samples = [s for s in (parse_entry(e, health_routes=health) for e in result.entries) if s is not None]
        clusters = [
            c for c in cluster(samples, sample_lines=int(params["sample_lines"])) if above_noise_floor(c, params=params)
        ]
        if not clusters:
            ctx.log.info("logsweep: %d lines, no cluster above the noise floor", len(result.entries))
            return []

        known = await self._known_issues(ctx, repo, str(params["source_label"]))
        by_origin = {k.origin_key: k for k in known if k.origin_key}
        deploys = await _recent_deploys(ctx, repo, start - timedelta(hours=float(params["deploy_window_h"])))

        proposals: list[Proposal] = []
        for c in clusters[: int(params["max_proposals"])]:
            prio = priority(c, params=params)
            existing = by_origin.get(c.origin_key)
            related = sorted(
                k.number
                for k in known
                if k.frames and c.frames and k.frames & set(c.frames) and k.origin_key != c.origin_key
            )
            deploy_sha = self._deploy_for(c, deploys, window_h=float(params["deploy_window_h"]))
            labels = ["bug", str(params["source_label"]), f"priority:{prio}"]
            area = c.area_label
            if area:
                labels.append(area)
            body = build_body(
                c,
                query=query,
                window_h=window_h,
                prio=prio,
                related=related,
                deploy_sha=deploy_sha,
                now=end,
            )
            proposals.append(
                Proposal(
                    title=build_title(c, prio=prio),
                    body=body,
                    labels=labels,
                    key=c.origin_key,
                    repo=repo or None,
                    on_duplicate="comment" if existing else "bump",
                    comment=(
                        f"+{c.count} in the last {_window_label(window_h)} "
                        f"(last seen {c.last_seen.isoformat(timespec='seconds') if c.last_seen else '?'})."
                        if existing
                        else None
                    ),
                )
            )
        ctx.log.info(
            "logsweep: %d lines -> %d clusters -> %d proposals (%d already open)",
            len(result.entries),
            len(clusters),
            len(proposals),
            sum(1 for p in proposals if p.on_duplicate == "comment"),
        )
        return proposals

    async def _known_issues(self, ctx: OriginateContext, repo: str, label: str) -> list[KnownIssue]:
        if not repo or ctx.gitea is None:
            return []
        try:
            issues = await ctx.gitea.list_issues(repo, labels=[label], state="open")
        except Exception as exc:  # noqa: BLE001 - correlation is a bonus, not a precondition
            ctx.log.warning("logsweep: correlation unavailable: %s: %s", type(exc).__name__, exc)
            return []
        return read_known_issues(issues, originator=self.name)

    @staticmethod
    def _deploy_for(c: Cluster, deploys: Sequence[tuple[datetime, str]], *, window_h: float) -> str | None:
        """The sha of a deploy that finished within `window_h` *before* first_seen."""
        if not c.first_seen or not deploys:
            return None
        best: tuple[datetime, str] | None = None
        for when, sha in deploys:
            delta = (c.first_seen - when).total_seconds()
            if 0 <= delta <= window_h * 3600 and (best is None or when > best[0]):
                best = (when, sha)
        return best[1] if best else None


__all__ = [
    "AREA_BY_UNIT",
    "DEFAULTS",
    "DEFAULT_QUERY",
    "Cluster",
    "KnownIssue",
    "LogSweep",
    "Sample",
    "above_noise_floor",
    "build_body",
    "build_title",
    "cluster",
    "mask",
    "normalise",
    "parse_entry",
    "priority",
    "read_known_issues",
]
