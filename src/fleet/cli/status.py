"""`fleet status` — one screen, no curses (spec §7).

Human output leads with whatever is waiting on a human — in red, above
everything else — then the panel's header, the pods block in row mode, the open
questions and whatever is held or parked: the things worth knowing without
watching.  The waiting banner is first because `fleet status` is usually read as
scrollback, where only the top of the output is looked at.  `--json` is the machine contract the deploy smoke test reads
(§11b): `{"ok", "daemon", **healthz, "status": <stats_for_watch()>}`, exiting
non-zero when the daemon is not up so a failed deploy cannot look healthy.
"""

from __future__ import annotations

import json
import shutil
import sys
from collections.abc import Mapping
from typing import Any

from fleet.cli.client import FleetClient, FleetError
from fleet.cli.render import clip, to_ansi
from fleet.cli.tui import (
    admission_chip,
    base_red_lines,
    fmt_short,
    header_line,
    held_pane,
    pod_rows,
    questions_pane,
    unworked_line,
    waiting_banner,
    waiting_total,
)

#: Fallback width when stdout is not a terminal (pipes, CI logs).
DEFAULT_WIDTH = 120


def terminal_width(default: int = DEFAULT_WIDTH) -> int:
    try:
        columns = shutil.get_terminal_size((default, 24)).columns
    except OSError:  # pragma: no cover - no terminal at all
        return default
    return max(60, min(columns, 240))


def status_document(client: FleetClient) -> dict[str, Any]:
    """The `--json` payload. `ok` is the daemon's health, not "the query worked"."""
    health: dict[str, Any]
    try:
        health = dict(client.healthz())
    except FleetError as exc:
        health = {"ok": False, "daemon": "down", "tick_age_s": None, "reason": str(exc)}
    try:
        stats: dict[str, Any] = dict(client.status())
        error = None
    except FleetError as exc:
        stats, error = {}, str(exc)
        health = {**health, "ok": False, "daemon": health.get("daemon", "down")}
    document: dict[str, Any] = {
        "ok": bool(health.get("ok")) and error is None,
        "daemon": str(health.get("daemon", "down")),
        **health,
        "status": stats,
    }
    document["ok"] = bool(health.get("ok")) and error is None
    if error:
        document["error"] = error
    # A daily token ceiling at 100% withholds admission for the whole tier:
    # a healthy daemon that cannot start work is not ok (cornerstone/fleet#105,
    # where `ok: true` sat next to 71 queued pods and two idle GPUs).
    exhausted = [b for b in stats.get("budget") or [] if isinstance(b, Mapping) and b.get("exhausted")]
    if exhausted:
        document["ok"] = False
        document["reason"] = (
            "daily token budget exhausted — "
            + "; ".join(f"{b.get('tier', '?')}: {b.get('spent', 0):,} >= {b.get('ceiling', 0):,}" for b in exhausted)
        )
    return document


def _fmt_bytes(n: Any) -> str:
    """`39G`, `512M`, … — one unit, no noise, for the status screen."""
    try:
        v = float(n)
    except (TypeError, ValueError):
        return "?"
    for unit in ("B", "K", "M", "G", "T", "P"):
        if v < 1024 or unit == "P":
            if unit == "B":
                return f"{int(v)}B"
            if v < 10:
                return f"{v:.1f}{unit}"
            return f"{int(v)}{unit}"
        v /= 1024
    return "?"


def _workdir_line(health: Mapping[str, Any]) -> str | None:
    """`workdir 39G / 60G (65%) · 102 trees · gate 80%` (#177)."""
    wd = health.get("workdir")
    if not isinstance(wd, Mapping):
        return None
    used = wd.get("used_bytes")
    if used is None:
        return f" workdir {wd.get('workdir', '?')} — no measurement yet"
    parts = [f" workdir {_fmt_bytes(used)}"]
    total = wd.get("disk_total_bytes")
    if total:
        line = f"/ {_fmt_bytes(total)}"
        frac = wd.get("disk_used_fraction")
        if isinstance(frac, (int, float)):
            line += f" ({frac:.0%})"
        parts.append(line)
    trees = wd.get("trees")
    if trees is not None:
        parts.append(f"{int(trees)} trees")
    gate = wd.get("disk_max")
    if isinstance(gate, (int, float)):
        parts.append(f"gate {gate:.0%}")
    return " ".join(parts)


def render_text(stats: Mapping[str, Any], health: Mapping[str, Any], width: int) -> list[str]:
    """The human screen: what is waiting on you, header, pods rows, questions, held."""
    lines: list[str] = []
    if waiting_total(stats):
        lines += [" " + waiting_banner(stats), ""]
    # The daily budget gate withholding admission is the same shape of "waiting
    # on you": the operator must raise the ceiling (cornerstone/fleet#105 — the
    # stall was invisible here for two hours).
    for b in stats.get("budget") or []:
        if isinstance(b, Mapping) and b.get("exhausted"):
            line = (
                f" {{r}}{b.get('tier', '?')} daily token budget exhausted "
                f"({b.get('spent', 0):,} / {b.get('ceiling', 0):,}) — admission withheld; "
                f"raise budgets.day.{b.get('tier', '?')}_tokens and restart fleetd{{/}}"
            )
            lines += [clip(line, width), ""]
    if stats.get("alerts") == "disabled":
        line = " {d}alerts: disabled — ntfy.enabled is false; budget and question alerts only reach the log{/}"
        lines += [clip(line, width), ""]
    # #235: a trigger-labelled backlog with no open run used to be invisible —
    # the tick logged `routed: 0, runs_created: 0` for a day. It is not waiting
    # on a human, but it is worth the same red line.
    unworked = unworked_line(stats)
    if unworked:
        lines += [" " + unworked, ""]
    # A fleet that admits nothing for minutes says why, not just that it is up
    # (cornerstone/fleet#176); the same bar as the TUI chip — more than two
    # consecutive withheld ticks — so the chip never flashes on a transient
    # gate hit.
    stall = admission_chip(stats)
    if stall:
        lines += [" " + stall, ""]

    # #109: a tick that raised in the last minute is a live degradation with a
    # message — six hours of `tick failed: …` behind a panel that said ok is
    # how the incident sat unfound. Freshness is judged by the store, so a
    # dead daemon's last words never keep this line red.
    tick_error = stats.get("tick_error")
    if tick_error:
        message = str(tick_error.get("error") or "tick raised")
        lines += [f" {{r}}tick degraded: {message}{{/}}", ""]

    withheld = base_red_lines(stats)
    if withheld:
        lines += withheld + [""]
    lines += [header_line(stats, health, width), ""]
    # Blank-provenance evidence is a withheld merge that reads like a mystery
    # "missing evidence"; say the count out loud (cornerstone/fleet#243).
    unbound = int(stats.get("evidence_unbound_24h") or 0)
    if unbound:
        unit = "record" if unbound == 1 else "records"
        line = f" {{r}}{unbound}{{/}} evidence {unit} with blank provenance in the last 24h — merges withheld"
        lines += [clip(line, width), ""]
    # #304: an artifact whose gate passed without doing its whole job is
    # degraded in the check whether or not the run itself passed — a render
    # regression that stops writing page text silences the hallucination gate
    # entirely and parks the run on the missing pages, and this is the line
    # that says so instead of the run just looking fine.
    gate_warnings = [row for row in stats.get("gate_warnings") or [] if isinstance(row, Mapping)]
    if gate_warnings:
        n = len(gate_warnings)
        unit = "artifact" if n == 1 else "artifacts"
        warned = ", ".join(sorted({str(g) for row in gate_warnings for g in row.get("gates") or []}))
        line = (
            f" {{a}}{n} extract {unit} in the last 24h {'has' if n == 1 else 'have'} a gate that "
            f"could not do its whole job ({warned}) — a gate passed without being able to "
            "check what it exists to{{/}}"
        )
        lines += [clip(line, width), ""]

    workdir = _workdir_line(health)
    if workdir:
        lines += [workdir]

    # #138: "is the fix I merged actually running?" — answer it here, from the
    # mark the deploy job writes after a green smoke, not from `git describe`.
    sha = health.get("sha")
    if sha:
        lines.append(f" {{d}}last verified {str(sha)[:7]} (last-good){{/}} "
                     "— run `fleet update` to pull the newest release")
        lines.append("")
    lines += pod_rows(stats, width)
    questions = stats.get("questions") or []
    if questions:
        lines.append("")
        lines += questions_pane(stats, width, min(len(questions) * 3 + 3, 14))
    held = list(stats.get("held") or []) + list(stats.get("parked") or [])
    if held:
        lines.append("")
        lines += held_pane(stats, width, min(len(held) + 2, 12))
    return lines


def run(client: FleetClient, *, as_json: bool = False, width: int | None = None, stream: Any = None) -> int:
    """Print the status screen. Returns the process exit code."""
    out = stream or sys.stdout
    document = status_document(client)
    if as_json:
        print(json.dumps(document, indent=2, sort_keys=True, default=str), file=out)
        return 0 if document["ok"] else 1
    stats = document.get("status") or {}
    health = {k: v for k, v in document.items() if k not in ("status",)}
    if not stats:
        reason = document.get("error") or document.get("reason") or "no data"
        print(to_ansi(" {r}fleet: cannot read the ledger{/} — " + str(reason)), file=out)
        return 1
    for line in render_text(stats, health, width or terminal_width()):
        print(to_ansi(line).rstrip(), file=out)
    age = document.get("tick_age_s")
    if document["daemon"] != "up":
        print(
            to_ansi(" {r}fleetd is not reporting{/} — last heartbeat " + fmt_short(age if age is not None else None)),
            file=out,
        )
    return 0 if document["ok"] else 1


__all__ = ["DEFAULT_WIDTH", "render_text", "run", "status_document", "terminal_width"]
