"""When an automation is next due (docs/AUTOMATIONS.md §2.5).

Kept out of `reconcile.py` because the only hard part is a pure function —
"what is the next occurrence of this crontab in this zone" — and the only way
to be sure about it is to test it across a DST boundary without a database, a
Gitea or a loop.

Cron expressions are evaluated in `Config.timezone`, not UTC. That is the whole
point: `0 7 * * *` means seven in the morning in Denver on both sides of the
March transition, which is 14:00 UTC in winter and 13:00 UTC in summer. A cron
evaluated in UTC would fire an hour early for half the year, and the day it
changed would look like a bug in whatever it filed.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from croniter import croniter

__all__ = ["automation_rows", "cron_is_valid", "due_now", "next_fire", "next_poll_fire"]


def cron_is_valid(expr: str) -> bool:
    """Whether `expr` is a crontab croniter can iterate."""
    return croniter.is_valid(str(expr))


def next_fire(expr: str, after: datetime, tz: ZoneInfo) -> datetime:
    """The first occurrence of `expr` strictly after `after`, evaluated in `tz`.

    `after` may be in any zone (it is usually UTC, straight out of Postgres);
    it is converted to `tz` first, so the crontab's fields mean wall-clock time
    in `tz`. The result is returned in `tz` — comparing two tz-aware datetimes
    compares instants whatever their zones, and storing it in a `timestamptz`
    normalises it anyway.
    """
    local = after.astimezone(tz) if after.tzinfo is not None else after.replace(tzinfo=tz)
    return croniter(str(expr), local).get_next(datetime)


def next_poll_fire(poll_s: int, after: datetime) -> datetime:
    """`after + poll_s` — the poll equivalent of `next_fire`, for the panel."""
    return after + timedelta(seconds=int(poll_s))


def due_now(
    *,
    now: datetime,
    cron: str | None,
    poll_s: int | None,
    last_fired_at: datetime | None,
    next_fire_at: datetime | None,
    tz: ZoneInfo,
    fire_on_start: bool = False,
) -> tuple[bool, datetime | None]:
    """`(fire now?, the next occurrence to persist)` for one automation.

    Three rules, and the first is the one that matters on a box that restarts:

    - **cron, no `next_fire_at`** — this automation has never been scheduled.
      Compute the next occurrence and persist it *without firing*. Otherwise a
      daemon restarted six times in an hour files six recaps, and every deploy
      would look like an event to whatever consumes them. `fire_on_start: true`
      opts out, for an automation whose whole job is to run at boot.
    - **cron with a `next_fire_at` in the past** — fire, and schedule the next
      occurrence after *now* rather than after the missed one, so a daemon that
      was down for a day files one recap and not twenty-four.
    - **poll** — fire when `now - last_fired_at >= poll_s`, and on the first
      firing (`last_fired_at is None`): an event-shaped originator that waits
      one interval before its first look is just a slower originator.
    """
    if poll_s:
        if last_fired_at is None:
            return True, next_poll_fire(poll_s, now)
        due = last_fired_at + timedelta(seconds=int(poll_s))
        if now >= due:
            return True, next_poll_fire(poll_s, now)
        return False, due
    if not cron:
        return False, None
    if next_fire_at is None:
        if fire_on_start:
            return True, next_fire(cron, now, tz)
        return False, next_fire(cron, now, tz)
    if now >= next_fire_at:
        return True, next_fire(cron, now, tz)
    return False, next_fire_at


def automation_rows(cfg: Any, schedules: Mapping[str, Any], overrides: Mapping[str, bool] | None = None) -> list[dict]:
    """One row per configured automation, for `fleet automations` and the API.

    Pure, and shared by both the HTTP handler and the direct-Postgres CLI
    backend, so the table reads the same whichever way it was fetched. An
    automation that has never fired still has a row — an automation missing from
    the panel because its clock has not ticked yet is exactly the thing an
    operator is looking for.
    """
    over = dict(overrides or {})
    rows: list[dict] = []
    for automation in getattr(cfg, "automations", []) or []:
        schedule = schedules.get(automation.name)
        rows.append(
            {
                "name": automation.name,
                "originator": automation.originator,
                "kind": automation.kind,
                "schedule": automation.schedule,
                "repos": automation.repo_names,
                "workflow": automation.workflow,
                "enabled": bool(over.get(automation.name, automation.enabled)),
                "configured_enabled": bool(automation.enabled),
                "next_fire_at": _iso(getattr(schedule, "next_fire_at", None)),
                "last_fired_at": _iso(getattr(schedule, "last_fired_at", None)),
                "last_status": getattr(schedule, "last_status", None),
                "last_detail": getattr(schedule, "last_detail", None),
                "fired_count": int(getattr(schedule, "fired_count", 0) or 0),
            }
        )
    return rows


def _iso(value: Any) -> str | None:
    return value.isoformat() if hasattr(value, "isoformat") else value
