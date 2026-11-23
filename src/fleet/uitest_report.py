"""Durable UI-suite progress and the honest partial report (cornerstone/fleet#353).

The 2026-09-13 staging run (7fe9.3) spent 2,465,742 tokens — most of it on the
Authentik continuation screens at sign-in — and exhausted its 2,000,000-token
budget before it ever posted the fifteen-scenario table. The report lived only
in the model's transcript, so a pod that dies mid-suite dies *silent*: no
table, no evidence, nothing a person can read or a resumed attempt can pick up.

This module is the half that spends no tokens. The tool layer
(`mcp_tools/uitest_ops.py`) persists structured progress here **as each
scenario completes**, and the sentinel (`sentinel._publish_ui_report`, shared
by all host-side paths) publishes the report this module renders when the
attempt ends without one — a budget kill, a process exit — and *before* the
attempt ends the moment the suite is terminal (every row a verdict the tools
will not replace), so a pod that keeps asking the browser for refused work
cannot strand the report (cornerstone/fleet#390). An explicit operator eject
publishes during the cancellation unwind, before the attempt is marked
declined. A daemon drain publishes nothing: a drain is resumable, and a stale
partial would sit behind its own marker and block the resumed run's final
table. Three properties are the point:

* **Durable.** The progress file lands in the attempt's workspace, which a
  resumed attempt lands on again, so completed results survive the pod.
* **Honest.** Never-run scenarios are marked `unexecuted`, dependents of a
  failed one `blocked`, and a report that carries either is `partial` — it is
  never a full success, and the run's issue is never closed on its strength.
* **Idempotent.** The report posts at most once per (run, attempt), marked in
  the comment body, so a retry of the publish cannot pile up duplicate tables.

The file is JSON on purpose: it is written by a tool handler and read by the
sentinel, both host-side, and a reader must never die on a torn write — a
corrupt file reads as *absent* and the run starts clean.
"""

from __future__ import annotations

import json
import os
import re
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from fleet.ci_runs import mask

#: A scenario's own clock, when the embedded suite gives none. Reused from the
#: originator — the same default the suite declares for `login` and the issue
#: refers to ("Login exceeded its 180-second scenario limit") — not a number
#: this module invents.
from fleet.originators.uitest import DEFAULT_TIMEOUT_S

#: Version of the on-disk shape; a reader that does not know it starts clean.
REPORT_VERSION = 1
REPORT_DIRNAME = ".fleet"
REPORT_FILENAME = "uitest-progress.json"

#: The closed vocabulary of a scenario row.
STATUSES: tuple[str, ...] = ("pass", "fail", "skipped", "blocked", "unexecuted")
#: What a pod may record for a scenario it ran. `unexecuted` is the honest
#: default a row starts in, and `blocked` is what dependency blocking writes.
RECORDABLE: tuple[str, ...] = ("pass", "fail", "skipped", "blocked")
#: One line per scenario in the table: a detail is what you saw, not an essay.
#: Capped here (not only in the tool) because the file is read by the sentinel
#: and posted to an issue, both outside the pod's control.
DETAIL_CAP_CHARS = 400

#: The run issue embeds the suite as a fenced yaml block (the originator's
#: `render_body`); this is the only block this module cares about.
_YAML_BLOCK_RE = re.compile(r"```ya?ml\s*\n(.*?)```", re.DOTALL)


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def report_path(workdir: Path | str) -> Path:
    """Where the attempt's suite progress lives, inside its workspace."""
    return Path(workdir) / REPORT_DIRNAME / REPORT_FILENAME


@dataclass
class ScenarioResult:
    """One row of the suite table, as persisted."""

    status: str = "unexecuted"
    detail: str = ""
    #: Workspace-relative path of the screenshot, when one was taken.
    screenshot: str | None = None
    screenshot_attempted: bool = False
    #: The issue filed (or re-commented) for a failure.
    filed: int | None = None
    started_at: str | None = None
    ended_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"status": self.status, "detail": self.detail}
        if self.screenshot:
            out["screenshot"] = self.screenshot
        if self.screenshot_attempted:
            out["screenshot_attempted"] = True
        if self.filed is not None:
            out["filed"] = self.filed
        if self.started_at:
            out["started_at"] = self.started_at
        if self.ended_at:
            out["ended_at"] = self.ended_at
        return out

    @classmethod
    def from_dict(cls, raw: Any) -> ScenarioResult:
        if not isinstance(raw, dict):
            return cls()
        status = str(raw.get("status") or "unexecuted")
        if status not in STATUSES:
            status = "unexecuted"
        filed = raw.get("filed")
        try:
            filed = int(filed) if filed is not None else None
        except (TypeError, ValueError):
            filed = None
        return cls(
            status=status,
            detail=str(raw.get("detail") or "")[:DETAIL_CAP_CHARS],
            screenshot=str(raw.get("screenshot")) if raw.get("screenshot") else None,
            screenshot_attempted=bool(raw.get("screenshot_attempted") or raw.get("screenshot")),
            filed=filed,
            started_at=str(raw.get("started_at")) if raw.get("started_at") else None,
            ended_at=str(raw.get("ended_at")) if raw.get("ended_at") else None,
        )


@dataclass
class SuiteReport:
    """The whole run's progress: every scenario, in suite order."""

    run: str = ""
    attempt: str = ""
    order: list[str] = field(default_factory=list)
    results: dict[str, ScenarioResult] = field(default_factory=dict)
    #: scenario id -> the ids it depends on (what dependency blocking walks).
    depends_on: dict[str, list[str]] = field(default_factory=dict)
    #: scenario id -> its `timeout_s` from the embedded suite.
    timeout_s: dict[str, int] = field(default_factory=dict)
    finished: bool = False
    finish_reason: str = ""
    updated_at: str = ""
    active_scenario: str = ""

    def __post_init__(self) -> None:
        for sid in self.order:
            self.results.setdefault(sid, ScenarioResult())

    # ------------------------------------------------------------ recording

    def start(self, scenario: str, when: str | None = None) -> ScenarioResult:
        """A fresh run of `scenario`: the clock starts, the old row is cleared.

        Re-running a scenario is how a pod retries one it failed; the previous
        verdict must not leak into the new row.
        """
        self.active_scenario = scenario
        entry = self.results.get(scenario)
        if entry is not None and entry.status == "unexecuted" and entry.started_at:
            return entry
        stamp = when or now_iso()
        self.results[scenario] = ScenarioResult(status="unexecuted", started_at=stamp)
        self.updated_at = stamp
        return self.results[scenario]

    def record(
        self,
        scenario: str,
        status: str,
        *,
        detail: str = "",
        screenshot: str | None = None,
        filed: int | None = None,
        when: str | None = None,
    ) -> ScenarioResult:
        stamp = when or now_iso()
        entry = self.results.get(scenario) or ScenarioResult(started_at=stamp)
        entry.status = status
        entry.detail = detail[:DETAIL_CAP_CHARS]
        if screenshot is not None:
            entry.screenshot = screenshot
        if filed is not None:
            entry.filed = filed
        entry.ended_at = stamp
        entry.started_at = entry.started_at or stamp
        self.results[scenario] = entry
        self.updated_at = stamp
        return entry

    # ----------------------------------------------------- dependency blocking

    def _culprit(self, scenario: str) -> str | None:
        """The dependency of `scenario` that did not provide what it needs.

        `fail`, `skipped` and `blocked` all count: a scenario that did not
        **pass** cannot give its dependents what they are for — a login whose
        surface is not there is not a pass, and the suite cannot walk on.
        """
        for dep in self.depends_on.get(scenario, ()):
            if self.results.get(dep, ScenarioResult()).status in ("fail", "skipped", "blocked"):
                return dep
        return None

    def block_dependents(self) -> list[str]:
        """Mark unexecuted scenarios `blocked` while any dependency is not.

        Runs to a fixpoint, so a chain (login -> a -> b) blocks from one failed
        root. Only `unexecuted` rows move: a verdict the pod already made is
        never overwritten by the graph.
        """
        changed: list[str] = []
        while True:
            progressed = False
            for sid in self.order:
                entry = self.results.get(sid)
                if entry is None or entry.status != "unexecuted":
                    continue
                culprit = self._culprit(sid)
                if culprit is None:
                    continue
                entry.status = "blocked"
                entry.detail = f"blocked by {culprit}"
                changed.append(sid)
                progressed = True
            if not progressed:
                return changed

    def unblock_dependents(self) -> list[str]:
        """Blocked scenarios whose dependencies are all well again -> `unexecuted`.

        Called when a pod re-runs a scenario and it now passes: the suite
        behind it is walkable again, and the row must say so.
        """
        changed: list[str] = []
        while True:
            progressed = False
            for sid in self.order:
                entry = self.results.get(sid)
                if entry is None or entry.status != "blocked":
                    continue
                if self._culprit(sid) is None:
                    entry.status = "unexecuted"
                    entry.detail = ""
                    changed.append(sid)
                    progressed = True
            if not progressed:
                return changed

    # --------------------------------------------------------------- reading

    def counts(self) -> dict[str, int]:
        out = {status: 0 for status in STATUSES}
        for entry in self.results.values():
            out[entry.status] = out.get(entry.status, 0) + 1
        return out

    def pending(self) -> list[str]:
        """Scenarios still walkable: `unexecuted`, in suite order."""
        return [sid for sid in self.order if self.results.get(sid, ScenarioResult()).status == "unexecuted"]

    def is_complete(self) -> bool:
        """Every row has a verdict the pod or the graph actually made.

        `blocked` and `unexecuted` both mean the suite did not run to the end,
        and a report carrying either is partial, whatever else it says.
        """
        return all(self.results.get(sid, ScenarioResult()).status in ("pass", "fail", "skipped") for sid in self.order)

    # ------------------------------------------------------------------ json

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": REPORT_VERSION,
            "run": self.run,
            "attempt": self.attempt,
            "order": list(self.order),
            "results": {sid: entry.to_dict() for sid, entry in self.results.items()},
            "depends_on": {k: list(v) for k, v in self.depends_on.items()},
            "timeout_s": dict(self.timeout_s),
            "finished": self.finished,
            "finish_reason": self.finish_reason,
            "updated_at": self.updated_at,
            "active_scenario": self.active_scenario,
        }

    @classmethod
    def from_dict(cls, raw: Any) -> SuiteReport | None:
        if not isinstance(raw, dict) or raw.get("version") != REPORT_VERSION or not isinstance(raw.get("order"), list):
            return None
        order = [str(s) for s in raw["order"]]
        results: dict[str, ScenarioResult] = {}
        raw_results = raw.get("results") or {}
        if isinstance(raw_results, dict):
            for sid, entry in raw_results.items():
                results[str(sid)] = ScenarioResult.from_dict(entry)
        report = cls(
            run=str(raw.get("run") or ""),
            attempt=str(raw.get("attempt") or ""),
            order=order,
            results=results,
            depends_on={str(k): [str(d) for d in (v or [])] for k, v in (raw.get("depends_on") or {}).items()},
            timeout_s={str(k): int(v) for k, v in (raw.get("timeout_s") or {}).items() if isinstance(v, (int, float))},
            finished=bool(raw.get("finished")),
            finish_reason=str(raw.get("finish_reason") or ""),
            updated_at=str(raw.get("updated_at") or ""),
            active_scenario=str(raw.get("active_scenario") or ""),
        )
        if not report.active_scenario:
            # Old progress files predate the explicit active pointer.
            started = [(entry.started_at, sid) for sid, entry in results.items() if entry.started_at]
            report.active_scenario = max(started)[1] if started else ""
        return report


def load_report(path: Path | str) -> SuiteReport | None:
    """The persisted report, or `None` when it is missing, torn or unknown.

    A progress file that cannot be read must never take a run down with it:
    the honest fallback is to start clean, and the publish still carries
    whatever the tool layer recorded *this* attempt.
    """
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        report = SuiteReport.from_dict(raw)
        if report is None or not report.order:
            return None
        return report
    except (OSError, ValueError):
        return None


def save_report(path: Path | str, report: SuiteReport) -> None:
    """Atomic write: the reader sees the old file or the new one, never a tear."""
    _save_json(path, report.to_dict())


def _save_json(path: Path | str, value: Any) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    handle = os.fdopen(fd, "w", encoding="utf-8")
    try:
        with handle:
            json.dump(value, handle, ensure_ascii=False)
            handle.write("\n")
        os.replace(name, target)
    except BaseException:
        # The `with` closed the handle (and the fd) on the way out; only the
        # temp file may remain behind.
        try:
            os.unlink(name)
        except OSError:
            pass
        raise


def scenario_spec(path: Path | str, attempt_id: str, scenario: str) -> dict[str, Any] | None:
    """One case from the attempt's cached suite, separate from its small progress file.

    Missing snapshots are legacy/manual runs. A damaged or foreign snapshot
    must not silently give the agent an invented case or another attempt's spec.
    """
    target = Path(path).with_name("uitest-suite.json")
    if not target.exists():
        return None
    raw = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or raw.get("attempt") != attempt_id:
        raise ValueError("UI suite snapshot belongs to a different attempt")
    scenarios = raw.get("scenarios")
    if not isinstance(scenarios, list):
        raise ValueError("invalid UI suite snapshot")
    for entry in scenarios:
        if isinstance(entry, dict) and entry.get("id") == scenario:
            return json.loads(mask(json.dumps(entry)))
    raise ValueError(f"UI suite snapshot has no scenario {scenario!r}")


def ensure_report(
    path: Path | str,
    *,
    run_id: str,
    attempt_id: str,
    suite: list[dict[str, Any]] | None,
) -> SuiteReport:
    """Load-or-initialize the report for `attempt_id`, and persist the result.

    A file left by the attempt's own dead pod is the resume (a cap, an exit,
    a timeout or a restart re-leases the same attempt onto the same tree):
    completed rows stay exactly as they were, `finished` is re-opened (this
    attempt has not published yet), and scenarios the suite grew in the
    meantime are appended so they show up as `unexecuted` rather than
    vanishing. A new attempt number gets a fresh clone and starts clean.
    """
    report = load_report(path)
    if report is None:
        report = SuiteReport(run=run_id)
    if suite:
        for entry in suite:
            sid = str(entry.get("id") or "").strip()
            if not sid:
                continue
            if sid not in report.order:
                report.order.append(sid)
            report.results.setdefault(sid, ScenarioResult())
            report.timeout_s[sid] = int(entry.get("timeout_s") or DEFAULT_TIMEOUT_S)
            report.depends_on[sid] = [str(d) for d in (entry.get("depends_on") or [])]
        _save_json(Path(path).with_name("uitest-suite.json"), {"attempt": attempt_id, "scenarios": suite})
    report.attempt = attempt_id
    report.finished = False
    report.finish_reason = ""
    save_report(path, report)
    return report


def suite_from_body(body: str, *, include_details: bool = False) -> list[dict[str, Any]] | None:
    """The suite embedded in a run issue: ids, clocks and dependencies.

    Only what the tools need to enforce anything — `id`, `timeout_s`,
    `depends_on` — not the steps and hints the pod reads for itself. `None`
    when there is no embedded suite (a manual run); the tools then accept
    whatever scenario the pod names.
    """
    match = _YAML_BLOCK_RE.search(body or "")
    if not match:
        return None
    try:
        raw = yaml.safe_load(match.group(1))
    except yaml.YAMLError:
        return None
    if not isinstance(raw, list):
        return None
    out: list[dict[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        sid = str(entry.get("id") or "").strip()
        if not sid:
            continue
        try:
            timeout = int(entry.get("timeout_s") or DEFAULT_TIMEOUT_S)
        except (TypeError, ValueError):
            timeout = DEFAULT_TIMEOUT_S
        out.append(
            {
                **({k: entry[k] for k in ("steps", "expect", "hints", "note", "read_only") if k in entry}
                   if include_details else {}),
                "id": sid,
                "timeout_s": timeout if timeout > 0 else DEFAULT_TIMEOUT_S,
                "depends_on": [str(d) for d in (entry.get("depends_on") or [])],
            }
        )
    return out or None


# -------------------------------------------------------------- the report


def marker_prefix(run_id: str, attempt_id: str) -> str:
    return f"fleet:uitest-report run={run_id} attempt={attempt_id}"


def marker(run_id: str, attempt_id: str, kind: str) -> str:
    """The comment marker: one report per (run, attempt), kind says what it is."""
    return f"{marker_prefix(run_id, attempt_id)} {kind}"


async def already_published(gitea: Any, repo: str, issue: int, run_id: str, attempt_id: str) -> bool:
    """Did this (run, attempt) already post its report — partial or final?"""
    try:
        comments = await gitea.list_comments(repo, issue)
    except Exception:  # noqa: BLE001 - unreadable comments are not a reason to never report
        return False
    needle = marker_prefix(run_id, attempt_id)
    return any(needle in (comment.body or "") for comment in comments)


def render_report(report: SuiteReport, *, reason: str = "") -> str:
    """The pass/fail table exactly as a person should read it.

    Partial is said in the first line, not buried: a run that did not walk
    every scenario must not read as one that did. Every cell is masked on the
    way out — this body lands on an issue, outside the fleet's control.
    """
    lines: list[str] = []
    if not report.is_complete():
        why = (reason or "the run stopped before every scenario was recorded").strip()
        lines.append(f"**PARTIAL suite report** — {why}.")
        lines.append("")
    lines.append("| scenario | result | detail |")
    lines.append("|---|---|---|")
    for sid in report.order:
        entry = report.results.get(sid) or ScenarioResult()
        detail = (entry.detail or "").replace("|", "\\|")
        if entry.filed is not None:
            detail += f" — issue #{entry.filed}"
        lines.append(f"| {sid} | {entry.status} | {detail} |")
    counts = report.counts()
    lines.append("")
    lines.append(
        "pass {pass} · fail {fail} · skipped {skipped} · blocked {blocked} · unexecuted {unexecuted} "
        "of {total} scenarios".format(total=len(report.order), **counts)
    )
    return mask("\n".join(lines))


async def publish_report(
    gitea: Any,
    *,
    repo: str,
    issue: int,
    report: SuiteReport,
    run_id: str,
    attempt_id: str,
    reason: str = "",
) -> dict[str, Any]:
    """Post the report from the persisted progress, at most once per attempt.

    The marker check and the post are the whole idempotence: a retry of the
    publish (a crashed handler, a restarted sentinel) finds its own comment
    and returns `existed: True` instead of piling a second table on the issue.
    """
    complete = report.is_complete()
    kind = "final" if complete else "partial"
    if await already_published(gitea, repo, issue, run_id, attempt_id):
        return {"published": True, "existed": True, "kind": kind, "complete": complete}
    body = render_report(report, reason=reason)
    comment = await gitea.comment(repo, issue, body, marker=marker(run_id, attempt_id, kind))
    return {
        "published": True,
        "existed": False,
        "kind": kind,
        "complete": complete,
        "comment_id": getattr(comment, "id", None),
    }


__all__ = [
    "DEFAULT_TIMEOUT_S",
    "DETAIL_CAP_CHARS",
    "RECORDABLE",
    "REPORT_DIRNAME",
    "REPORT_FILENAME",
    "REPORT_VERSION",
    "STATUSES",
    "ScenarioResult",
    "SuiteReport",
    "already_published",
    "ensure_report",
    "load_report",
    "marker",
    "marker_prefix",
    "now_iso",
    "publish_report",
    "render_report",
    "report_path",
    "save_report",
    "suite_from_body",
]
