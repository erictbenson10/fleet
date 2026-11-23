"""`fleet automations` — list, fire, enable, disable (docs/AUTOMATIONS.md §2.6).

The list is a join the operator cannot do by hand: `automations:` lives in
`config.yaml` and the clock lives in `fleet.schedules`, so "why has logsweep not
filed anything since Tuesday" is only answerable with both. Every row is here
whether or not it has ever fired.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import click

from fleet.cli.render import to_ansi

#: Columns, in order, with their headers.
COLUMNS = (
    ("name", "name"),
    ("kind", "kind"),
    ("schedule", "schedule"),
    ("next", "next fire"),
    ("last", "last fired"),
    ("last_status", "status"),
    ("fired_count", "fired"),
    ("enabled", "enabled"),
)


def _age(ts: Any, *, future: bool = False) -> str:
    """`in 4h` / `3h ago` / `—`. Relative, because that is the question being asked."""
    if not ts:
        return "—"
    try:
        moment = ts if isinstance(ts, datetime) else datetime.fromisoformat(str(ts))
    except (TypeError, ValueError):
        return str(ts)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    delta = (moment - datetime.now(UTC)).total_seconds() if future else (datetime.now(UTC) - moment).total_seconds()
    if delta < 0:
        return "due" if future else "—"
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if delta >= size:
            value = f"{int(delta // size)}{unit}"
            return f"in {value}" if future else f"{value} ago"
    return "now" if future else "just now"


def rows_to_table(rows: list[dict[str, Any]]) -> list[str]:
    """The printable table, as lines (no colour codes resolved yet)."""
    if not rows:
        return [" {d}no automations configured (add an `automations:` block to config.yaml){/}"]
    cells = [
        {
            "name": str(r.get("name") or ""),
            "kind": str(r.get("kind") or ""),
            "schedule": str(r.get("schedule") or ""),
            "next": _age(r.get("next_fire_at"), future=True),
            "last": _age(r.get("last_fired_at")),
            "last_status": str(r.get("last_status") or "—"),
            "fired_count": str(r.get("fired_count") or 0),
            "enabled": "yes" if r.get("enabled") else "no",
        }
        for r in rows
    ]
    widths = {key: max(len(header), *(len(c[key]) for c in cells)) for key, header in COLUMNS}
    header = "  ".join(header.ljust(widths[key]) for key, header in COLUMNS)
    lines = [f" {{w}}{header}{{/}}"]
    for cell, row in zip(cells, rows, strict=True):
        text = "  ".join(cell[key].ljust(widths[key]) for key, _ in COLUMNS)
        if not row.get("enabled"):
            text = f"{{d}}{text}{{/}}"
        elif row.get("last_status") == "error":
            text = f"{{r}}{text}{{/}}"
        lines.append(f" {text}")
    return lines


def strip_line(rows: list[dict[str, Any]], limit: int = 4) -> str:
    """The one-line `fleet watch` strip: the next few firings, soonest first.

    A line rather than a pane, on purpose: the automations are background
    machinery, and the moment they need a pane of their own is the moment they
    are misbehaving — which is what `fleet automations` is for.
    """
    live = [r for r in rows if r.get("enabled")]
    if not live:
        return ""
    def key(row: dict[str, Any]) -> str:
        return str(row.get("next_fire_at") or "9999")

    parts = []
    for row in sorted(live, key=key)[:limit]:
        marker = "!" if row.get("last_status") == "error" else ""
        parts.append(f"{row.get('name')}{marker} {_age(row.get('next_fire_at'), future=True)}")
    more = len(live) - len(parts)
    if more > 0:
        parts.append(f"+{more}")
    return "automations: " + "  ".join(parts)


@click.group("automations", invoke_without_command=True)
@click.option("--json", "as_json", is_flag=True, help="Machine output.")
@click.pass_context
def automations_group(ctx: click.Context, as_json: bool) -> None:
    """List the automations and their clocks; `run`/`enable`/`disable` act on one."""
    if ctx.invoked_subcommand is not None:
        return
    rows = ctx.obj.client().automations()
    if as_json:
        click.echo(json.dumps({"automations": rows}, indent=2, default=str))
        return
    for line in rows_to_table(rows):
        click.echo(to_ansi(line))


@automations_group.command("run")
@click.argument("name")
@click.option("--json", "as_json", is_flag=True, help="Machine output.")
@click.pass_obj
def automations_run_cmd(obj: Any, name: str, as_json: bool) -> None:
    """Fire one automation now, whatever its schedule says."""
    payload = obj.client().run_automation(name, obj.by)
    if as_json:
        click.echo(json.dumps(payload, indent=2, default=str))
        return
    filed = payload.get("filed", 0)
    deduped = payload.get("deduped", 0)
    proposed = payload.get("proposed", 0)
    colour = "g" if payload.get("ok") else "r"
    click.echo(
        to_ansi(
            f" {{{colour}}}{name}{{/}} proposed {proposed}, filed {filed}, deduped {deduped}"
            + (f" — {payload.get('detail')}" if payload.get("detail") else "")
        )
    )
    for issue in payload.get("issues") or []:
        click.echo(to_ansi(f"   {{d}}{issue.get('repo')}#{issue.get('issue')}{{/}} {issue.get('key')}"))


@automations_group.command("enable")
@click.argument("name")
@click.pass_obj
def automations_enable_cmd(obj: Any, name: str) -> None:
    """Let an automation fire again (a kv override; survives restarts)."""
    obj.client().set_automation_enabled(name, True, obj.by)
    click.echo(to_ansi(f" {{g}}enabled{{/}} {name}"))


@automations_group.command("disable")
@click.argument("name")
@click.pass_obj
def automations_disable_cmd(obj: Any, name: str) -> None:
    """Stop an automation firing, without editing config.yaml."""
    obj.client().set_automation_enabled(name, False, obj.by)
    click.echo(to_ansi(f" {{a}}disabled{{/}} {name}"))


__all__ = [
    "COLUMNS",
    "automations_disable_cmd",
    "automations_enable_cmd",
    "automations_group",
    "automations_run_cmd",
    "rows_to_table",
    "strip_line",
]
