"""`fleet watch` — the btop-shaped control panel (spec §7).

The module has two halves, deliberately separated:

* **Pane builders** (`header_line`, `fleet_pane`, `pods_pane`, …) are pure
  functions from `stats_for_watch()` data to lists of marked-up strings of an
  exact width.  They are what the tests render and measure, and what
  `fleet status` reuses for its row-mode block.
* **The curses app** paints those strings, reads keys, and calls the client on
  worker threads.  It never computes layout itself.

Nothing here blocks the UI on the network: a background thread refreshes the
snapshot on a timer, actions run on a single-slot pool, and the last good data
stays on screen — marked *stale* — while a fetch is failing.
"""

from __future__ import annotations

import contextlib
import curses
import locale
import os
import re
import sys
import textwrap
import threading
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from fleet.cli.automations import strip_line
from fleet.cli.client import FleetClient, FleetError
from fleet.cli.render import (
    DEFAULT_COLOUR,
    Pod,
    bar,
    beside,
    block_graph,
    clip,
    frame,
    funnel,
    heat,
    pad,
    row_ref,
    strip,
    tile,
    to_curses_segments,
    vis,
)
from fleet.model import activity_phrase
from fleet.questions import question_label, question_metadata

#: Below this the panel is not worth drawing; `fleet watch` says so instead.
MIN_COLS = 100
MIN_LINES = 20

#: Pods pane switches from tiles to rows above this many active attempts (§7).
TILE_LIMIT = 6

# ------------------------------------------------------------------- geometry
#
# Nothing below assumes a width.  The panel is used at 120 columns on a laptop
# and at 260 on a wide monitor; the first release hard-coded "three tiles across
# a 214-column screen" and everything in between looked broken.

#: The right column (model plane above, questions/held below) as a share of the width.
RIGHT_FRACTION = 0.34
#: …clamped into this range, so it is neither a slit nor half the screen.
RIGHT_MIN = 60
RIGHT_MAX = 90
#: …but never so wide that the left column cannot hold the funnel and the graph.
LEFT_MIN = 56
#: One blank column between the two columns, so no rounding can overlap them.
GUTTER = 1

#: Candidate pod-tile widths, widest first; the pane picks the one that fills the row.
TILE_WIDTHS = (70, 60, 50)
#: Tiles need at least two across to beat row mode.
TILE_MIN_PER_ROW = 2
#: Tiles need this many rows of pane to be worth drawing (7-line tile + hint).
TILE_MIN_H = 8

#: Rows the events pane keeps for itself wherever the screen allows.
EVENTS_MIN_H = 6
#: The questions pane may take this share of the bottom band before held is starved.
QUESTIONS_MAX_SHARE = 0.6

#: Animation tick, milliseconds: how often a spinner advances and a chip pulses.
#: Independent of the data refresh, which runs on its own thread every `refresh` s.
TICK_MS = 250

#: Braille spinner, one frame per animation tick, next to every running pod.
#: Braille patterns (U+28xx) are single-width and present in every font that
#: carries the block elements this panel already needs.
SPINNER = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"

#: The waiting-on-you flag.  The one glyph here outside box drawing, block
#: elements and braille; swap it for "!" if a terminal font turns out to lack it.
FLAG = "⚑"
#: States that get a spinner rather than a static bullet.
LIVE_STATES = frozenset({"running", "verifying", "pushed"})

#: The §6 tool surface, in the order the caps editor lists it.
TOOL_NAMES: tuple[str, ...] = (
    "git.status",
    "git.diff",
    "git.commit",
    "git.push",
    "gitea.comment",
    "gitea.label",
    "gitea.pr.open",
    "gitea.issue.create",
    "ci.status",
    "tests.run",
    "build.run",
    "browser.screenshot",
    "ask",
    "eject",
    "partial",
    "request_approval",
)

#: state -> (bullet, colour marker) for row mode.
BULLETS: dict[str, tuple[str, str]] = {
    "running": ("●", "g"),
    "verifying": ("●", "g"),
    "pushed": ("●", "g"),
    "merged": ("●", "g"),
    "done": ("●", "g"),
    "needs_answer": ("◌", "a"),
    "review": ("○", "a"),
    "queued": ("○", "d"),
    "admitted": ("○", "d"),
    "ci_wait": ("○", "d"),
    "parked": ("✕", "r"),
    "escalated": ("✕", "r"),
    "declined": ("✕", "d"),
}

FOOTER = " {d}j/k · ⏎ detail · g pods · a answer · e eject · x pause · m say · C · t · P · r · ? · q{/}"

_DEFAULT_DAY_BUDGET = {"ic": 40_000_000, "review": 6_000_000}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


# --------------------------------------------------------------------- format


def fmt_tokens(n: float) -> str:
    """`135600 -> '135.6k'`, `1_310_000 -> '1.31M'`."""
    n = float(n or 0)
    if n >= 1_000_000:
        return f"{n / 1_000_000:.2f}M"
    if n >= 1_000:
        return f"{n / 1_000:.1f}k"
    return f"{n:.0f}"


def fmt_elapsed(seconds: float | None) -> str:
    """`743 -> '12m 23s'`, `4000 -> '1h 06m'`, `None -> '—'`."""
    if seconds is None:
        return "—"
    seconds = max(int(seconds), 0)
    if seconds >= 3600:
        return f"{seconds // 3600}h {(seconds % 3600) // 60:02d}m"
    return f"{seconds // 60}m {seconds % 60:02d}s"


def base_red_lines(stats: Mapping[str, Any]) -> list[str]:
    """One line per base branch whose redness is withholding merges (#200).

    A withheld merge that says so only in the daemon's debug log is a fleet
    that looks idle for hours (fleet#176). This is the visible half of the
    gate: `fleet status` prints these under the banner, and `header_line`
    carries the count for `fleet watch`.
    """
    lines: list[str] = []
    for record in stats.get("base_red") or []:
        if not isinstance(record, Mapping):
            continue
        repo = str(record.get("repo") or "?")
        branch = str(record.get("branch") or "?")
        age = fmt_short(_age_s(record.get("since")))
        jobs = ", ".join(str(j) for j in record.get("jobs") or []) or "unknown job"
        run_id = record.get("run")
        lines.append(
            " "
            + _mark("merges withheld", "r")
            + f": {repo} {branch} red for {age} ({jobs}"
            + (f", run {run_id}" if run_id else "")
            + ")"
        )
    return lines


def _age_s(since: Any) -> float | None:
    """Seconds since an ISO timestamp, or None when it cannot be read."""
    try:
        when = datetime.fromisoformat(str(since))
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (datetime.now(UTC) - when).total_seconds())


def fmt_short(seconds: float | None) -> str:
    """A compact age/ttl: `'7m'`, `'3h12'`, `'2d'`."""
    if seconds is None:
        return "—"
    seconds = int(seconds)
    if seconds < 0:
        return "expired"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}"
    return f"{seconds // 86400}d"


def parse_ts(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if not value:
        return None
    try:
        moment = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def stats_now(stats: Mapping[str, Any]) -> datetime:
    """The `now` the snapshot was taken at; the wall clock if it is missing."""
    return parse_ts(stats.get("now")) or datetime.now(UTC)


def _age(stats: Mapping[str, Any], value: Any) -> float | None:
    moment = parse_ts(value)
    return None if moment is None else (stats_now(stats) - moment).total_seconds()


def _mark(text: str, colour: str) -> str:
    return "{" + colour + "}" + text + "{/}" if text else ""


def _tokens_of(attempt: Mapping[str, Any]) -> int:
    return int(attempt.get("tokens_in", 0)) + int(attempt.get("tokens_out", 0)) + int(attempt.get("tokens_cache", 0))


def _elapsed_of(stats: Mapping[str, Any], attempt: Mapping[str, Any]) -> float | None:
    started = _age(stats, attempt.get("started_at"))
    if started is not None:
        return started
    return float(attempt["wall_s"]) if attempt.get("wall_s") else None


def _bullet(state: str) -> tuple[str, str]:
    return BULLETS.get(str(state), ("○", "d"))


# ------------------------------------------------------------------ attention
#
# The one thing a control panel must never do is hide the fact that something is
# blocked on the human.  Three devices, deliberately redundant so none of them
# has to be the one you happen to be looking at: a red count in the header, a
# reverse-video chip on the row itself, and a red border round the questions
# pane.  The chip pulses (see `tick`), because a static red block reads as
# decoration after ten minutes and a blinking one does not.


def _spin(tick: int | None, state: str) -> tuple[str, str]:
    """`(glyph, colour)` for a pod's status bullet — a spinner frame when live."""
    if tick is not None and str(state) in LIVE_STATES:
        return SPINNER[tick % len(SPINNER)], "s"
    return _bullet(str(state))


def _chip(label: str, tick: int | None = None) -> str:
    """A reverse-video `[LABEL]`, alternating bright/dim red on the animation tick."""
    key = "n" if tick is None or tick % 2 == 0 else "m"
    return "{" + key + "}[" + label + "]{/}"


def waiting_counts(stats: Mapping[str, Any]) -> tuple[int, int, int]:
    """`(questions, held, parked)` — current blocked work, excluding history.

    The store hands the count over in `stats["waiting"]`, computed by
    `COUNT(*)` under the flag's predicate (#140); the lists it renders are
    capped, so their length is not the count. A stats dict without the block
    (hand-built) falls back to the lists, which are all there is.
    """
    waiting = stats.get("waiting")
    if isinstance(waiting, Mapping):
        return (
            int(waiting.get("questions") or 0),
            int(waiting.get("held") or 0),
            int(waiting.get("parked") or 0),
        )
    return (
        len(stats.get("questions") or []),
        sum(item.get("waiting", True) for item in stats.get("held") or []),
        sum(item.get("waiting", True) for item in stats.get("parked") or []),
    )


def waiting_total(stats: Mapping[str, Any]) -> int:
    """How many questions, review holds and parked jobs currently block progress."""
    return sum(waiting_counts(stats))


def waiting_chip(stats: Mapping[str, Any], tick: int | None = None) -> str:
    """The flag itself: `[⚑ 3 blocked]`, or `""` when nothing is."""
    total = waiting_total(stats)
    return _chip(f"{FLAG} {total} blocked", tick) if total else ""


def waiting_detail(stats: Mapping[str, Any]) -> str:
    """The breakdown behind the flag: `2 questions · 1 held`, or `""`."""
    questions, held, parked = waiting_counts(stats)
    what = []
    if questions:
        what.append(f"{questions} question" + ("s" if questions != 1 else ""))
    if held:
        what.append(f"{held} review hold" + ("s" if held != 1 else ""))
    if parked:
        what.append(f"{parked} parked")
    return _mark(" · ".join(what), "r") if what else ""


def waiting_banner(stats: Mapping[str, Any], tick: int | None = None) -> str:
    """The header/`fleet status` flag with its breakdown, or `""` when nothing waits."""
    chip = waiting_chip(stats, tick)
    if not chip:
        return ""
    detail = waiting_detail(stats)
    return chip + (" " + detail if detail else "")


def admission_chip(stats: Mapping[str, Any]) -> str:
    """The red admission-stall chip (#176): `[⛔ nothing admitted: <reason>]`, or `""`.

    A fleet with queued work that admitted nothing for more than two ticks is
    doing something a person has to see — before #176 the header read `up ·
    0/min` and the reason lived only in one debug line per attempt per tick.
    The verdict is the tick's `admission` row (`stats["admission"]`): `streak`
    counts consecutive fully-withheld ticks, so a fresh withhold is not yet a
    stall, and `queued > 0` keeps an empty queue from reading as one.
    """
    admission = stats.get("admission")
    if not isinstance(admission, Mapping):
        return ""
    reason = admission.get("reason")
    if not reason:
        return ""
    streak = admission.get("streak") or 0
    if not isinstance(streak, int) or streak <= 2:
        return ""
    work = stats.get("work") or {}
    if int(work.get("queued") or 0) <= 0:
        return ""
    return _mark(f"[⛔ nothing admitted: {reason}]", "r")


def unworked_count(stats: Mapping[str, Any]) -> int:
    """The last tick's `unworked` (#235): trigger-labelled open issues with no open run.

    Read from `last_tick`, the daemon's last `TickReport` merged into the
    status payload; 0 when an older daemon has not written it yet.
    """
    last = stats.get("last_tick")
    if isinstance(last, Mapping):
        value = last.get("unworked")
        if isinstance(value, int) and value > 0:
            return value
    return 0


def unworked_line(stats: Mapping[str, Any]) -> str:
    """A red line naming the unworked backlog, or `""` when there is none."""
    n = unworked_count(stats)
    return _mark(f"{n} trigger-labelled open issues have no open run", "r") if n else ""


#: Pods pane order: what needs a human first, then what is working, then what waits.
STATE_ORDER: tuple[str, ...] = (
    "needs_answer",
    "running",
    "verifying",
    "pushed",
    "review",
    "ci_wait",
    "admitted",
    "queued",
)


def active_pods(stats: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Non-terminal attempts in panel order (`STATE_ORDER`, then oldest first).

    The ledger returns them by run id, which is random 4-hex: stable, but it puts
    a queued pod above a pod that is blocked on a question.
    """
    pods = [dict(a) for a in stats.get("active") or []]
    order = {state: i for i, state in enumerate(STATE_ORDER)}
    pods.sort(key=lambda p: (order.get(str(p.get("state")), len(order)), str(p.get("started_at") or "9"), p.get("id")))
    return pods


def _pod_question_count(stats: Mapping[str, Any], attempt: Mapping[str, Any]) -> int:
    aid = str(attempt.get("id") or "")
    return sum(1 for q in (stats.get("questions") or []) if str(q.get("attempt_id") or "") == aid)


def visible_pods(stats: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Every pod the operator can still act on: live attempts, then askers that left `active`.

    A declined/parked attempt with an open question is still a pod — hiding it
    is how Corner #1572 vanished from `fleet watch` while three questions sat
    in the corner pane with no handle to eject, say, or answer against.
    """
    pods = active_pods(stats)
    seen = {str(p.get("id")) for p in pods}
    extras: list[dict[str, Any]] = []
    known = pods_by_attempt(stats)
    for q in stats.get("questions") or []:
        aid = str(q.get("attempt_id") or "")
        if not aid or aid in seen:
            continue
        seen.add(aid)
        extras.append(known.get(aid) or {"id": aid, "state": str(q.get("attempt_state") or "needs_answer")})
    return extras + pods


# --------------------------------------------------------------------- layout


@dataclass(frozen=True)
class Layout:
    """Every pane rectangle for one screen size, computed fresh each frame.

    The panel is two columns.  ``left_w`` and ``right_w`` are separated by a
    single blank column, so ``left_w + GUTTER + right_w == width`` exactly and no
    rounding can make two panes share a cell.  Vertically the bands stack
    header · top · pods · bottom · footer and sum to ``height``.
    """

    width: int
    height: int
    left_w: int
    right_w: int
    top_h: int
    pods_h: int
    bottom_h: int
    questions_h: int
    held_h: int

    def check(self) -> None:
        """Assert the invariants the tests rely on (cheap; called on every compose)."""
        assert self.left_w + GUTTER + self.right_w == self.width, self
        assert 1 + self.top_h + self.pods_h + self.bottom_h + 1 == self.height, self
        assert self.questions_h + self.held_h == self.bottom_h, self
        assert min(self.top_h, self.pods_h, self.questions_h, self.held_h) >= 2, self


def right_width(width: int) -> int:
    """Width of the right column: a third of the screen, clamped, never starving the left."""
    target = max(RIGHT_MIN, min(RIGHT_MAX, int(width * RIGHT_FRACTION)))
    ceiling = max(20, width - GUTTER - LEFT_MIN)
    return max(20, min(target, ceiling))


def tile_grid(width: int) -> tuple[int, int]:
    """`(tiles per row, tile width)` for a pods pane ``width`` columns wide.

    Each candidate in :data:`TILE_WIDTHS` is asked how many tiles it would fit;
    the one that covers the most of the row wins (widest tile breaks a tie), and
    the winner is then stretched to divide the row exactly.
    """
    width = max(width, 1)
    best_per_row, best_tile, best_fill = 1, TILE_WIDTHS[-1], -1
    for candidate in TILE_WIDTHS:
        per_row = max(1, width // (candidate + 1))
        fill = min(per_row * (candidate + 1), width)
        if fill > best_fill or (fill == best_fill and candidate > best_tile):
            best_per_row, best_tile, best_fill = per_row, candidate, fill
    return best_per_row, max(width // best_per_row, 1)


def bands(height: int, pods_needed: int) -> tuple[int, int, int]:
    """`(top, pods, bottom)` row counts between the header and the footer.

    The pods pane takes what it actually needs; the events pane keeps
    :data:`EVENTS_MIN_H` rows wherever the screen allows and absorbs the slack.
    """
    avail = max(height - 2, 6)
    top_h = 10 if avail >= 30 else max(6, avail // 3)
    top_h = max(3, min(top_h, avail - 6))
    rest = avail - top_h
    pods_h = max(3, min(max(pods_needed, 3), rest - EVENTS_MIN_H))
    pods_h = min(pods_h, rest - 3)
    return top_h, pods_h, rest - pods_h


def split_right(bottom_h: int, questions_needed: int) -> tuple[int, int]:
    """`(questions, held)` rows: questions take what they need up to 60%, held the rest."""
    ceiling = max(3, int(bottom_h * QUESTIONS_MAX_SHARE))
    questions_h = min(max(questions_needed + 2, 4), ceiling)
    held_h = bottom_h - questions_h
    if held_h < 3:
        questions_h, held_h = max(bottom_h - 3, 2), min(3, bottom_h - 2)
    return questions_h, bottom_h - questions_h


def layout(width: int, height: int, *, pods_needed: int = 3, questions_needed: int = 1) -> Layout:
    """The whole screen's geometry at this exact terminal size."""
    right_w = right_width(width)
    top_h, pods_h, bottom_h = bands(height, pods_needed)
    questions_h, held_h = split_right(bottom_h, questions_needed)
    shape = Layout(
        width=width,
        height=height,
        left_w=width - GUTTER - right_w,
        right_w=right_w,
        top_h=top_h,
        pods_h=pods_h,
        bottom_h=bottom_h,
        questions_h=questions_h,
        held_h=held_h,
    )
    shape.check()
    return shape


def _columns(left: Sequence[str], right: Sequence[str], width: int) -> list[str]:
    """Two pane columns with a blank gutter, padded to exactly ``width``."""
    height = max(len(left), len(right))
    gutter = [" " * GUTTER] * height
    return [pad(line, width) for line in beside(list(left), gutter, list(right))]


# ---------------------------------------------------------------------- panes


def header_line(
    stats: Mapping[str, Any],
    health: Mapping[str, Any],
    width: int,
    refresh: float = 5.0,
    *,
    tick: int | None = None,
) -> str:
    """The one-line status bar: what is waiting on you, then daemon, counts, spend, clock.

    The waiting flag comes first and is the only reverse-video thing up here, so
    a glance at the top-left answers "does the fleet need me?" before any count
    is read.
    """
    daemon = str(health.get("daemon", "?"))
    dot = _mark("●", "g" if daemon == "up" else "r")
    age = health.get("tick_age_s")
    beat = f" {int(age)}s" if isinstance(age, int | float) else ""
    progress = health.get("progress")
    if isinstance(progress, Mapping):
        phase = str(progress.get("phase", "reconcile")).replace("_", " ")
        age = progress.get("age_s")
        elapsed = f" {int(age)}s" if isinstance(age, int | float) else ""
        beat = f" {phase}{elapsed}"
    pods = active_pods(stats)
    counts = stats.get("counts") or {}
    running = sum(1 for p in pods if p.get("state") == "running")
    queued = sum(1 for p in pods if p.get("state") in ("queued", "admitted"))
    _, held, parked = waiting_counts(stats)
    rejected = len(stats.get("rejected") or [])
    tpm = list(stats.get("tokens_per_min") or [0])
    # A single minute swings wildly (a pod either flushed usage or did not), so the
    # header reads the five-minute mean; the graph below still shows every bucket.
    recent = tpm[-5:] or [0]
    rate = sum(recent) / len(recent)
    now = stats_now(stats).astimezone()
    right = _mark(f"{fmt_tokens(rate)}/min  {now:%H:%M:%S}  refresh {refresh:g}s", "d") + " "
    tail = (
        "fleetd "
        + dot
        + f" {daemon}{beat}   "
        + _mark(str(running), "w")
        + " running · "
        + _mark(str(queued), "w")
        + " queued · "
        + _mark(str(held), "a")
        + " held · "
        + _mark(str(parked), "r")
        + " parked · "
        # Rejections sit next to parks and are counted apart from them: a pod
        # that knew its limits is neither a park nor a failure, and folding it
        # into either number hides both (docs/AUTOMATIONS.md §4).
        + _mark(str(rejected), "a")
        + " rejected · "
        + f"{int(counts.get('done', 0))} done"
    )
    short_tail = (
        dot
        + f" {daemon}  "
        + _mark(str(running), "w")
        + "r · "
        + _mark(str(queued), "w")
        + "q · "
        + _mark(str(held), "a")
        + "h · "
        + _mark(str(parked), "r")
        + "p"
    )
    # A drain is worth showing even without a pause: a daemon SIGTERM drain sets
    # `kv.draining` on its own, and an operator must see it in `fleet status`.
    flags = [_mark("PAUSED", "r")] if stats.get("paused") else []
    if isinstance(progress, Mapping) and progress.get("state") in {"stalled", "failed", "stopped"}:
        flags.append(_mark(f"RECONCILE {str(progress['state']).upper()}", "r"))
    if stats.get("tick_error"):
        # A tick that raised in the last minute (#109): the daemon is still up,
        # but the control plane is half-dead, and the header is the one line
        # every reader looks at.
        flags.append(_mark("DEGRADED", "r"))

    # An exhausted daily token budget withholds admission for the whole tier —
    # the fleet is waiting on the operator, and the flag says which tier
    # (cornerstone/fleet#105).
    for b in stats.get("budget") or []:
        if isinstance(b, Mapping) and b.get("exhausted"):
            flags.append(_mark(f"{str(b.get('tier', '?')).upper()} BUDGET", "r"))
    if not pods:
        flags.append(_mark("IDLE", "d"))
    if stats.get("draining"):
        flags.append(_mark("DRAINING", "a"))
    # A stalled admission is the same class of flag: the fleet is up, the
    # queue is not empty, and nothing is moving — now with the why (#176).
    stall = admission_chip(stats)
    if stall:
        flags.append(stall)

    # A red base withholds every merge into it; nothing else in the header says
    # why finished work is not landing.
    red = [r for r in (stats.get("base_red") or []) if isinstance(r, Mapping)]
    if red:
        first = red[0]
        detail_text = f"{first.get('repo', '?')} {first.get('branch', '?')}" if len(red) == 1 else f"{len(red)} bases"
        flags.append(_mark(f"MERGES WITHHELD: {detail_text} red", "r"))
    if flags:
        flag = " · ".join(flags)
        tail += "   " + flag
        short_tail += " " + flag
    # #138: what the pipeline last verified. It is `.last-good-sha`, not the
    # branch: master moving is not the same as a deploy having gone green.
    if health.get("sha"):
        chip_sha = f" sha {str(health['sha'])[:7]}"
        tail += chip_sha
        short_tail += chip_sha

    chip = waiting_chip(stats, tick)
    detail = waiting_detail(stats)
    # Shed decoration until the clock on the right survives, never the flag:
    # first the breakdown, then the strapline.  A truncated header that hides
    # "someone is waiting on you" is the one failure mode worth designing out.
    for banner, strapline, counts_text in (
        (chip + (" " + detail if chip and detail else ""), " · control plane   ", tail),
        (chip, " · control plane   ", tail),
        (chip, "   ", tail),
        (chip, "   ", short_tail),
    ):
        left = " " + _mark("fleet", "w") + strapline + (banner + "   " if banner else "") + counts_text
        if vis(left) + vis(right) + 1 <= width:
            break
    gap = max(width - vis(left) - vis(right), 1)
    return pad(left + " " * gap + right, width)


def fleet_pane(stats: Mapping[str, Any], w: int, h: int) -> list[str]:
    """Counts, the throughput funnel, tokens/min, failures and the 24h heat strips."""
    inner = max(w - 2, 1)
    counts = stats.get("counts") or {}
    attempts = stats.get("attempt_counts") or {}
    pods = active_pods(stats)
    line1 = (
        " "
        + _mark(str(sum(1 for p in pods if p.get("state") == "running")), "w")
        + " active · "
        + _mark(str(sum(1 for p in pods if p.get("state") in ("queued", "admitted"))), "w")
        + " queued · "
        + _mark(str(int(counts.get("done", 0))), "w")
        + " done · "
        + _mark(str(len(stats.get("held") or [])), "a")
        + " held · "
        + _mark(str(int(attempts.get("parked", 0))), "r")
        + " parked · "
        + _mark(str(len(stats.get("rejected") or [])), "a")
        + " rejected · "
        + f"{int(counts.get('declined', 0))} declined"
    )

    f = stats.get("funnel") or {}
    pairs = [(k, float(f.get(k, 0))) for k in ("queued", "pr", "approved", "merged")]
    line2 = " " + _mark("today", "d") + " " + funnel(pairs, max(inner - 7, 8))

    tpm = list(stats.get("tokens_per_min") or [])
    rate = sum(tpm[-5:]) / len(tpm[-5:]) if tpm else 0.0
    line3 = " " + _mark(f"tokens/min · last {len(tpm)}m · now {fmt_tokens(rate)}", "d")
    graph_rows = max(1, min(3, h - 6))
    graph = ["  " + row for row in block_graph(tpm, max(inner - 2, 1), graph_rows, "b")]

    failures = stats.get("failures_today") or {}
    top = max([*failures.values(), 1])
    fail = " " + _mark("fail", "d")
    for cls in ("infra", "harness", "model", "task"):
        n = int(failures.get(cls, 0))
        fail += f" {cls} " + _mark(str(n), "a" if n and cls == "infra" else "w") + " " + bar(n / top, 4, "a")
    hot = stats.get("heat_24h") or {}
    fail += "  " + _mark("24h", "d") + " merged " + heat(hot.get("merged") or [0] * 24, "g")
    fail += "  infra " + heat(hot.get("infra") or [0] * 24, "r")

    return frame("fleet", [line1, line2, line3, *graph, fail], w, h)


def model_pane(stats: Mapping[str, Any], w: int, h: int, pools: Mapping[str, int] | None = None) -> list[str]:
    """Per model: KV reserved against the pool, sequences, room, probe, then budgets.

    GPU utilisation is deliberately absent in v1 (no ssh from the panel, §7);
    what is shown is computed from leases and `fleet.models`.
    """
    pools = pools or {}
    reserved = stats.get("kv_reserved") or {}
    seqs = stats.get("seqs") or {}
    lines: list[str] = []
    for model in stats.get("models") or []:
        name = str(model.get("name", "?"))
        used = int(reserved.get(name, 0))
        pool = int(pools.get(name, 0))
        probe = model.get("probe_ok")
        dot = _mark("●", "g" if probe else ("r" if probe is False else "d"))
        meter = bar(used / pool if pool else 0.0, 14, "b" if pool else "d")
        amount = f"{used / 1e6:.2f}/{pool / 1e6:.2f}M" if pool else f"{used / 1e6:.2f}M/—"
        lines.append(f" {dot} " + _mark(clip(name, 22), "w") + "  KV " + meter + f" {amount}  seq {seqs.get(name, 0)}")
        room = (pool - used) // 262_144 if pool else 0
        tier = str(model.get("tier", "ic"))
        lines.append("   " + _mark(f"{tier} · ctx {int(model.get('ctx_tokens', 0)) // 1024}K · room {room} @262K", "d"))
    if not lines:
        lines.append(" " + _mark("no models registered", "d"))

    budget = stats.get("budget_today") or {}
    caps = _DEFAULT_DAY_BUDGET
    spend = " " + _mark("budget→eod", "d")
    for tier in ("ic", "review"):
        used = float(budget.get(tier, 0))
        cap = float(caps.get(tier, 0)) or 1.0
        spend += f" {tier} " + bar(used / cap, 8, "g" if used < cap * 0.8 else "a")
        spend += f" {used / 1e6:.1f}/{cap / 1e6:.0f}M"
    lines.append(spend)
    # Credits per area next to the merit tier (spec 13b): the balance the
    # reconcile loop hands out as KV/wall room, and the merit score it was
    # earned by. The top four by balance, so the roomy and the burned areas
    # both stand out.
    credits = stats.get("credits") or []
    if credits:
        credits_line = " " + _mark("credits→", "d")
        for row in credits[:4]:
            balance = int(row.get("balance") or 0)
            earned = int(row.get("earned") or 0)
            area = str(row.get("area") or row.get("model_name") or "?")
            colour = "g" if balance > 0 else ("r" if balance < 0 else "d")
            credits_line += f" {clip(area, 14)} " + _mark(f"{balance:+d}", colour) + _mark(f"·m{earned:+d}", "d")
        lines.append(credits_line)
    return frame("model plane", lines, w, h)


def pod_row(
    stats: Mapping[str, Any],
    attempt: Mapping[str, Any],
    width: int,
    selected: bool = False,
    *,
    tick: int | None = None,
) -> str:
    """One process-list line: `● name  activity…  12m 23s · ↓ 135.6k` (§7 row mode).

    With a ``tick`` the bullet of a live pod becomes a spinner frame and a pod
    blocked on a question grows a pulsing `[ANSWER]` chip. A pod whose claim is
    contested (spec §6a) carries a static `⚑ contested` after the name.
    """
    state = str(attempt.get("state", "queued"))
    glyph, colour = _spin(tick, state)
    name = str(attempt.get("name") or attempt.get("run_id") or attempt.get("id") or "?")
    right = f"{fmt_elapsed(_elapsed_of(stats, attempt))} · ↓ {fmt_tokens(_tokens_of(attempt))}"
    marker = ">" if selected else " "
    chip = _chip("ANSWER", tick) + " " if state == "needs_answer" or _pod_question_count(stats, attempt) else ""
    # §6a: static (it is not "waiting on a human", so it never pulses) and
    # amber — red on this screen is reserved for a human being the blocker.
    flag = _mark(f"{FLAG} contested", "a") + " " if attempt.get("contested") else ""
    # #410: a pod continuing a predecessor's WIP names the commit it carries,
    # so the operator sees "an hour of work, not a fresh start" at a glance.
    wip = str(attempt.get("wip_carried") or "")
    wip_mark = _mark(f"wip-carried:{wip[:7]}", "b") + " " if wip else ""
    name_w = max(12, min(30, width // 4))
    # marker + bullet + space + name + 2 + chip + flag + wip + activity + space + right == width
    act_w = max(width - name_w - len(right) - vis(chip) - vis(flag) - vis(wip_mark) - 6, 4)
    activity = str(attempt.get("activity") or "")
    line = (
        marker
        + _mark(glyph, colour)
        + " "
        + pad(_mark(clip(name, name_w), "w" if selected else "d"), name_w)
        + "  "
        + chip
        + flag
        + wip_mark
        + pad(_mark(clip(activity, act_w), "w"), act_w)
        + " "
        + _mark(right, "d")
    )
    return pad(line, width)


def pod_rows(
    stats: Mapping[str, Any], width: int, selected: int | None = None, *, tick: int | None = None
) -> list[str]:
    """Row mode for every active pod; `fleet status` prints exactly this block."""
    pods = visible_pods(stats)
    if not pods:
        return [pad(" " + _mark("no active pods", "d"), width)]
    return [pod_row(stats, p, width, selected == i, tick=tick) for i, p in enumerate(pods)]


def _pod_tile(
    stats: Mapping[str, Any],
    attempt: Mapping[str, Any],
    width: int,
    selected: bool,
    *,
    tick: int | None = None,
) -> list[str]:
    policy = attempt.get("policy") or {}
    tools = policy.get("tools") or []
    elapsed = _elapsed_of(stats, attempt) or 0.0
    limits = policy.get("wall_s") or 1800
    pod = Pod(
        run=str(attempt.get("run_id") or ""),
        ref=row_ref(attempt, default=""),
        workflow=str(attempt.get("run_workflow") or ""),
        stage=f"a{attempt.get('n', 1)}",
        state=str(attempt.get("state", "queued")),
        model=str(attempt.get("model_name") or "—"),
        harness=str(attempt.get("harness") or "—"),
        caps=str(len(tools)) if tools else "all",
        elapsed_min=round(elapsed / 60, 1),
        deadline_min=round(float(limits) / 60, 1),
        tokens_used_m=_tokens_of(attempt) / 1e6,
        tokens_cap_m=float(policy.get("tokens") or 2_000_000) / 1e6,
        activity=(),
        last_event=str(attempt.get("activity") or ""),
        failure=attempt.get("failure_class"),
    )
    lines = tile(pod, width)
    # The run name is the handle a human uses, so it titles every tile; the
    # selected one is simply brighter (same border geometry as `render.frame`).
    # A live tile spins in its own top-left corner and a blocked one wears the
    # chip on the border, where it cannot be mistaken for content.
    glyph, colour = _spin(tick, pod.state)
    prefix = _mark(glyph, colour) + " " if tick is not None and pod.state in LIVE_STATES else ""
    chip = " " + _chip("ANSWER", tick) if pod.state == "needs_answer" or _pod_question_count(stats, attempt) else ""
    # §6a: a contested claim wears the flag on the border, next to the chip.
    flag = " " + _mark(f"{FLAG} contested", "a") if attempt.get("contested") else ""
    budget = max(width - 5 - vis(prefix) - vis(chip) - vis(flag), 1)
    title = clip(str(attempt.get("name") or pod.run), budget)
    label = prefix + _mark(title, "w" if selected else "d") + chip + flag
    lines[0] = "┌─ " + label + " " + "─" * max(width - vis(label) - 5, 0) + "┐"
    return lines


def row_mode(stats: Mapping[str, Any], width: int, height: int, mode: str) -> bool:
    fits = height >= TILE_MIN_H and tile_grid(width)[0] >= TILE_MIN_PER_ROW
    return mode == "rows" or not fits or (mode == "auto" and len(visible_pods(stats)) > TILE_LIMIT)


def preview_width(width: int, mode: str, stats: Mapping[str, Any]) -> int:
    if width < 160 or mode == "tiles" or (mode == "auto" and len(visible_pods(stats)) <= TILE_LIMIT):
        return 0
    return min(60, max(44, width // 4))


def subagent_empty_line(telemetry: Mapping[str, Any]) -> tuple[str, str]:
    """Idle copy under SUBAGENTS when there is nothing to list.

    Session files exist only while the attempt's dsh home is on disk. Queued
    work, a pod that has not written yet, and a swept home after push all miss
    them as a matter of course — that is waiting, not a fault.
    """
    if not telemetry.get("available"):
        return "No session yet", "d"
    if telemetry.get("incomplete"):
        return "Some session logs unreadable", "a"
    children = [agent for agent in telemetry.get("sessions", []) if agent.get("depth", 0) > 0]
    if children:
        return "", "d"
    return "No subagents", "d"


def selected_pane(stats: Mapping[str, Any], selected: int, doc: Mapping[str, Any] | None,
                  width: int, height: int) -> list[str]:
    pods = visible_pods(stats)
    if not pods:
        return frame("selected run", [" No active runs"], width, height)
    pod = pods[max(0, min(selected, len(pods)-1))]
    rows = [" " + _mark(str(pod.get("id", "")), "b") + "  " + row_ref(pod)]
    rows += [" " + _mark(line, "w") for line in textwrap.wrap(str(pod.get("name") or ""), width-4)]
    rows += ["", " " + _mark(str(pod.get("state") or "unknown"), "g"),
             " " + str(pod.get("activity") or "Waiting for activity"),
             " " + _mark(str(pod.get("model_name") or "model pending"), "d"), "",
             " " + _mark("SUBAGENTS", "w")]
    if doc is None:
        rows.append(" Loading selected run…")
    elif doc.get("error"):
        rows.append(" " + _mark("Details unavailable", "a"))
    else:
        telemetry = doc.get("agents") or {}
        children = [agent for agent in telemetry.get("sessions", []) if agent.get("depth", 0) > 0]
        empty, colour = subagent_empty_line(telemetry)
        if empty:
            rows.append(" " + _mark(empty, colour))
        for agent in children:
            rows.append(" " + _mark("↳ " + str(agent.get("title") or agent.get("id") or "agent"), "b"))
            rows.append("   " + str(agent.get("activity") or "Working"))
        rows += ["", " " + _mark("RECENT ACTIVITY", "w")]
        for event in reversed(list(doc.get("events") or [])[:5]):
            rows += [" " + line for line in textwrap.wrap(activity_phrase(event.get("kind"), event.get("payload")),
                                                          width-4)]
    rows += ["", " " + _mark("j/k select · Enter details", "d"), " " + _mark("t transcript · v tiles", "d")]
    return frame("selected run", rows, width, height)


def pods_body(
    stats: Mapping[str, Any],
    w: int,
    h: int,
    *,
    selected: int = 0,
    mode: str = "auto",
    tick: int | None = None,
) -> list[str]:
    """The pods block at its natural height, so `compose` can give the slack elsewhere.

    Tile geometry comes from :func:`tile_grid` at the *actual* pane width — the
    number across and the width of each are both chosen per frame, and the
    winning tile is stretched to divide the row exactly, so the last tile ends
    on the last column instead of leaving a ragged gap.
    """
    pods = visible_pods(stats)
    per_row, tile_w = tile_grid(w)
    use_rows = row_mode(stats, w, h, mode)
    hint = " " + _mark(f"pods · {len(pods)} active · v {'rows' if not use_rows else 'tiles'}", "d")
    body: list[str] = [pad(hint, w)]
    if use_rows:
        body += pod_rows(stats, w, selected if pods else None, tick=tick)
    elif pods:
        for start in range(0, len(pods), per_row):
            chunk = pods[start : start + per_row]
            cols = [_pod_tile(stats, p, tile_w, selected == start + i, tick=tick) for i, p in enumerate(chunk)]
            body += [pad(line, w) for line in beside(*cols)]
    else:
        body.append(pad(" " + _mark("no active pods", "d"), w))
    return [pad(line, w) for line in body]


def pods_pane(
    stats: Mapping[str, Any],
    w: int,
    h: int,
    *,
    selected: int = 0,
    mode: str = "auto",
    tick: int | None = None,
) -> list[str]:
    """The pods block: tiles when there is room and few pods, rows otherwise (§7)."""
    body = pods_body(stats, w, h, selected=selected, mode=mode, tick=tick)
    if len(body) > h:
        if row_mode(stats, w, h, mode):
            offset = max(0, selected-max(h-2, 0))
        else:
            per_row, _ = tile_grid(w)
            tile_h = len(_pod_tile(stats, visible_pods(stats)[0], tile_grid(w)[1], False, tick=tick))
            visible_rows = max(1, (h-1)//tile_h)
            offset = max(0, selected//per_row-visible_rows+1)*tile_h
        body = body[:1] + body[1+offset:offset+h]
    body = body[:h]
    body += [" " * w] * (h - len(body))
    return body


def events_pane(stats: Mapping[str, Any], w: int, h: int) -> list[str]:
    """The last events, newest first, one line each."""
    kind_colour = {
        "failure": "r",
        "merge": "g",
        "push": "g",
        "question": "a",
        "answer": "a",
        "verdict": "a",
        "budget": "d",
    }
    lines: list[str] = []
    # The ledger lists events by id; a clock-ordered pane is what a human reads.
    ordered = sorted(stats.get("events") or [], key=lambda e: (parse_ts(e.get("ts")) or _EPOCH), reverse=True)
    for event in ordered:
        moment = parse_ts(event.get("ts"))
        stamp = moment.astimezone().strftime("%H:%M:%S") if moment else "--:--:--"
        kind = str(event.get("kind", ""))
        who = str(event.get("attempt_id") or "fleetd")
        payload = event.get("payload") or {}
        text = activity_phrase(kind, payload)
        lines.append(
            f" {stamp} "
            + pad(_mark(clip(who, 9), kind_colour.get(kind, "d")), 9)
            + " "
            + pad(clip(kind, 9), 9)
            + " "
            + _mark(text, "d")
        )
    if not lines:
        lines.append(" " + _mark("no events yet", "d"))
    return frame("events", lines, w, h)


def pods_by_attempt(stats: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Every pod the snapshot knows, by attempt id — the asker of a question is looked up here.

    A question can outlive the attempt in `active` (parked, declined, TTL). The
    ledger join on the question row still has the run's name and issue, so a
    missing active row does not make the list read as hex ids.
    """
    pods = {str(p.get("id")): dict(p) for p in (stats.get("active") or stats.get("pods") or [])}
    for q in stats.get("questions") or []:
        aid = str(q.get("attempt_id") or "")
        if not aid:
            continue
        extra = {
            "id": aid,
            "run_id": aid.split(".")[0] if "." in aid else aid,
            "name": q.get("run_name") or q.get("name"),
            "run_name": q.get("run_name") or q.get("name"),
            "repo": q.get("repo"),
            "issue": q.get("issue"),
            "state": q.get("attempt_state"),
        }
        if aid not in pods:
            pods[aid] = extra
            continue
        for key, value in extra.items():
            if value not in (None, "") and not pods[aid].get(key):
                pods[aid][key] = value
    return pods


def _question_name(question: Mapping[str, Any], pod: Mapping[str, Any] | None) -> str:
    src = pod or {}
    return str(
        src.get("name")
        or src.get("run_name")
        or question.get("run_name")
        or question.get("name")
        or question.get("attempt_id")
        or "—"
    )


def _question_issue(question: Mapping[str, Any], pod: Mapping[str, Any] | None) -> Any:
    if pod is not None and pod.get("issue") not in (None, ""):
        return pod.get("issue")
    return question.get("issue")


def _question_repo(question: Mapping[str, Any], pod: Mapping[str, Any] | None) -> str:
    return str((pod or {}).get("repo") or question.get("repo") or "")


def question_title(question: Mapping[str, Any], pod: Mapping[str, Any] | None, w: int | None = None) -> str:
    """`#644 issue-644 · product → human` — what a question is *about*, in the width of one row.

    A question has no title of its own (the `ask` tool takes a summary and
    options), so the title is the work it blocks: the issue, the run's name and
    the category and routing hint. Given ``w``, the run's name is what gets
    shortened to leave room for the category and route.
    The asker does not have to still be in `active`: the question row itself
    carries the run's name and issue when the ledger joined them.
    """
    who = _question_name(question, pod)
    issue_n = _question_issue(question, pod)
    issue = f"#{issue_n} " if issue_n not in (None, "") else ""
    label = question_label(question)
    if w is not None:
        who = clip(who, max(w - len(issue) - len(label) - 3, 0))
    return f"{issue}{who} · {label}"


def question_brief(question: Mapping[str, Any], w: int) -> str:
    """The first sentence of the summary, on one line — enough to tell two questions apart."""
    text = " ".join(str(question.get("summary", "")).split())
    end = re.search(r"(?<=[.?!])\s", text)
    first = text[: end.start()] if end else text
    return clip(first, max(w, 8))


def question_row(
    question: Mapping[str, Any], stats: Mapping[str, Any], w: int, *, pod: Mapping[str, Any] | None, tick: int | None
) -> str:
    """`[ANSWER] QAD8444  #644 issue-644 · clarify   ttl 3h00` — the list row and the pane row."""
    age = _age(stats, question.get("ts")) or 0.0
    left = float(question.get("ttl_s", 14400)) - age
    approval = question_metadata(question)["category"] == "approval"
    chip = _chip("APPROVE" if approval else "ANSWER", tick)
    ttl = "ttl " + _mark(fmt_short(left), "a" if left > 0 else "r")
    head = chip + " " + _mark(str(question.get("qid", "?")).upper(), "r") + "  "
    room = w - vis(head) - vis(ttl) - 3
    return head + _mark(question_title(question, pod, max(room, 12)), "w") + "  " + ttl


def questions_lines(stats: Mapping[str, Any], w: int, *, tick: int | None = None) -> list[str]:
    """The questions pane's contents, so `compose` can size the pane to them.

    Two rows a question — title, then the first sentence — and nothing more:
    the options belong to the screen that answers, not to a corner of the panel.
    """
    lines: list[str] = []
    pods = pods_by_attempt(stats)
    for q in stats.get("questions") or []:
        pod = pods.get(str(q.get("attempt_id")))
        lines.append(" " + question_row(q, stats, w - 2, pod=pod, tick=tick))
        lines.append("   " + _mark(question_brief(q, w - 5), "d"))
    if not lines:
        lines.append(" " + _mark("no open questions", "d"))
    else:
        lines.append(" " + _mark("a open the list · fleet q", "d"))
    return lines


def questions_pane(stats: Mapping[str, Any], w: int, h: int, *, tick: int | None = None) -> list[str]:
    """Open questions with their remaining TTL; the `a` key opens the list.

    While anything is open the whole box is drawn in red — the pane is the one
    place on the screen that is only ever red when a human is the blocker.
    """
    open_questions = bool(stats.get("questions"))
    return frame(
        "questions",
        questions_lines(stats, w, tick=tick),
        w,
        h,
        title_colour="r" if open_questions else "d",
        border_colour="r" if open_questions else None,
    )


def waiting_rows(stats: Mapping[str, Any]) -> list[tuple[str, Mapping[str, Any]]]:
    """The held/parked rows in panel order: the store's `priority`, highest first.

    The store bakes the priority into every row (the kind of blocker first, the
    issue's `priority:*` label as the tiebreak), so this only orders — the
    renderer never computes urgency. Rows of equal priority age out oldest
    first: the row whose TTL is burning is the one that has been waiting the
    longest.
    """
    rows: list[tuple[str, Mapping[str, Any]]] = [("held", item) for item in stats.get("held") or []]
    rows += [("parked", item) for item in stats.get("parked") or []]
    rows.sort(key=lambda row: (
        row[1].get("waiting") is False, -int(row[1].get("priority") or 0), -int(row[1].get("age_s") or 0)
    ))
    return rows


def held_pane(stats: Mapping[str, Any], w: int, h: int, *, tick: int | None = None) -> list[str]:
    """Review holds and parked attempts — the work waiting on a human.

    Rows are ordered by the store's `priority` (highest first) and coloured by
    its tier: alert red for the rows a human is blocking on, amber for the
    parked run with an open PR, dim for everything else. Red is reserved for
    the genuinely blocking, so a `priority:low` nit and a burning TTL no longer
    read alike.
    """
    lines: list[str] = []
    for kind, item in waiting_rows(stats):
        lines.append(_held_line(item, w, tick) if kind == "held" else _parked_line(item, w))
    if not lines:
        lines.append(" " + _mark("nothing held or parked", "d"))
    return frame("held · parked", lines, w, h)


def _held_line(item: Mapping[str, Any], w: int, tick: int | None) -> str:
    """One held-verdict row: the pulsing chip and the red label while it blocks."""
    verdict = str(item.get("verdict", "held"))
    tier = item.get("tier", "blocking" if verdict == "held" else "informational")
    blocking = item.get("waiting", True) and tier == "blocking"
    chip = _chip("REVIEW", tick) + " " if blocking else _mark("history", "d") + "  "
    return (
        " "
        + chip
        + _mark(f"review:{verdict}", "r" if blocking else "d")
        + f"  {row_ref(item)} "
        + _mark(clip(str(item.get("name") or item.get("run") or ""), max(w - 40, 6)), "w" if blocking else "d")
        + " "
        + _mark(fmt_short(item.get("age_s")), "d")
    )


def _parked_line(item: Mapping[str, Any], w: int) -> str:
    """One parked row: amber while its PR is still open, dim when it is not."""
    landable = item.get("waiting", True) and item.get("tier") == "landable"
    tag = pad(_mark("[PR]", "a"), 8) if landable else pad(_mark("[PARKED]", "d"), 8)
    if item.get("waiting") is False:
        tag = pad(_mark("history", "d"), 8)
    return (
        " "
        + tag
        + " "
        + _mark(str(item.get("attempt")), "w" if landable else "d")
        + " "
        + _mark(str(item.get("failure_class") or item.get("state") or ""), "a" if landable else "d")
        + " "
        + _mark(clip(str(item.get("reason") or ""), max(w - 40, 6)), "d")
    )


def caps_modal(attempt: Mapping[str, Any], checked: Sequence[str], w: int, cursor: int = 0) -> list[str]:
    """The `C` editor: the §6 tool list with checkboxes, written to `attempts.policy`."""
    head = (
        " "
        + _mark(f"caps · {attempt.get('id', '?')}", "w")
        + "   "
        + _mark("written to attempts.policy · the sentinel re-reads it per tool call", "d")
    )
    rows: list[str] = [head, ""]
    per_row = 2 if w >= 70 else 1
    cell = (w - 4) // per_row
    line = ""
    for i, tool in enumerate(TOOL_NAMES):
        box = _mark("x", "g") if tool in checked else " "
        marker = ">" if i == cursor else " "
        line += pad(f" {marker}[{box}] {tool}", cell)
        if i % per_row == per_row - 1:
            rows.append(line)
            line = ""
    if line:
        rows.append(line)
    rows.append("")
    rows.append(" " + _mark("space toggle · ⏎ apply · Esc cancel", "d") + "   " + _mark("empty list = allow all", "a"))
    return frame("caps", rows, w, len(rows) + 2)


def transcript_tail(path: str, limit: int = 30) -> list[str] | None:
    """The last `limit` lines of `path`, or `None` when the file cannot be read.

    Post-attempt only: the ledger stores the harness transcript path at attempt
    end, and this tails it for the `t` key (issue 13).  dsh writes zstd JSONL,
    so the tail goes through the harness decoder, which reads a plain log too.
    """
    from fleet.harness.dsh import decode_session_log  # noqa: PLC0415 - keeps the curses import light

    try:
        lines = decode_session_log(path).splitlines()
    except (OSError, ImportError):
        return None
    return lines[-limit:]


def transcript_modal(attempt: Mapping[str, Any], w: int, max_lines: int = 14) -> list[str]:
    """The `t` overlay: the tail of the harness transcript for `attempt`."""
    path = str(attempt.get("session_log") or "")
    inner_w = max(min(w, 100), 20)
    rows: list[str] = []
    if not path:
        rows.append(" " + _mark("no transcript recorded for this attempt", "d"))
    else:
        rows.append(" " + _mark(clip(path, inner_w - 2), "d"))
        rows.append("")
        tail = transcript_tail(path, limit=max_lines)
        if tail is None:
            rows.append(" " + _mark("transcript file is no longer readable", "r"))
        elif not tail:
            rows.append(" " + _mark("(empty transcript)", "d"))
        else:
            for line in tail:
                rows.append(" " + clip(line, inner_w - 2))
    rows.append("")
    rows.append(" " + _mark("Esc close", "d"))
    return frame("transcript", rows, inner_w, len(rows) + 2)


def option_for(question: Mapping[str, Any], text: str) -> str:
    """The answer a pod gets: option *n* spelled out when `text` is its number.

    Pods offer options as whole sentences ("Close #644 as already implemented —
    comment on the issue pointing the customer to …") and read the answer back as text.
    Typing that sentence into a one-line footer prompt was the whole problem
    (cornerstone/fleet#187); a number is a keypress, and the pod still gets the
    exact string it offered.
    """
    options = [str(o) for o in question.get("options") or []]
    picked = text.strip()
    if options and picked.isdigit() and 1 <= int(picked) <= len(options):
        return options[int(picked) - 1]
    return picked


def question_lines(question: Mapping[str, Any], w: int, *, pod: Mapping[str, Any] | None = None) -> list[str]:
    """One open question in full: who is asking, the whole summary, numbered options.

    The pane in the corner clips each question to one line of summary and one
    of options — enough to know *that* a pod is stuck, useless for deciding
    which of four sentence-long options is right. This is the readable form
    both `fleet questions` and the `a` screen draw.
    """
    width = max(w - 4, 20)
    options = [str(o) for o in question.get("options") or []]
    lines: list[str] = []
    for para in str(question.get("summary", "")).split("\n"):
        if not para.strip():
            lines.append("")
            continue
        lines.extend("  " + line for line in textwrap.wrap(para, width))
    lines.append("")
    for i, option in enumerate(options, 1):
        wrapped = textwrap.wrap(option, width - 4) or [""]
        lines.append("  " + _mark(f"{i})", "w") + " " + wrapped[0])
        lines.extend("     " + line for line in wrapped[1:])
    if not options:
        lines.append("  " + _mark("free text — the pod offered no options", "d"))
    return lines


def question_head(question: Mapping[str, Any], stats: Mapping[str, Any], *, pod: Mapping[str, Any] | None) -> str:
    """`QAD8444 · issue-644 · cornerstone/corner#644 · clarify · ttl 3h19`."""
    age = _age(stats, question.get("ts")) or 0.0
    left = float(question.get("ttl_s", 14400)) - age
    who = _question_name(question, pod)
    issue_n = _question_issue(question, pod)
    repo = _question_repo(question, pod)
    issue = f"{repo}#{issue_n}" if issue_n not in (None, "") else ""
    state = str((pod or {}).get("state") or question.get("attempt_state") or "")
    parts = [
        _mark(str(question.get("qid", "?")).upper(), "r"),
        _mark(question_label(question), "a"),
        _mark(who, "w"),
        *([issue] if issue else []),
        _mark(str(question.get("q_class") or "ask"), "d"),
        "ttl " + _mark(fmt_short(left), "a" if left > 0 else "r"),
    ]
    if state and state not in ("running", "needs_answer", "verifying", "pushed"):
        parts.insert(-1, _mark(state, "a"))
    return " " + " · ".join(parts)


def question_screen(
    question: Mapping[str, Any],
    stats: Mapping[str, Any],
    w: int,
    h: int,
    *,
    pod: Mapping[str, Any] | None = None,
    index: int = 0,
    total: int = 1,
    selected: int = 0,
    scroll: int | None = None,
) -> list[str]:
    """A scrollable question with a persistent highlight on the selected answer."""
    head = question_head(question, stats, pod=pod)
    if total > 1:
        head += _mark(f"   {index + 1}/{total}", "d")
    lines, start, page_size = _question_page(question, w, h, selected, scroll)
    body = [head, "", *lines[start : start + page_size]]
    if len(lines) > page_size:
        indicator = f" {start + 1}–{min(start + page_size, len(lines))}/{len(lines)} lines · PgUp/PgDn scroll"
        body.append(_mark(indicator, "d"))
    return [pad(clip(line, w), w) for line in body[: max(h, 0)]]


def _question_page(
    question: Mapping[str, Any], w: int, h: int, selected: int, scroll: int | None
) -> tuple[list[str], int, int]:
    """Wrapped content and viewport; automatic scrolling keeps the selected option visible."""
    lines = []
    for paragraph in str(question.get("summary", "")).split("\n"):
        lines.extend("  " + line for line in (textwrap.wrap(paragraph, max(w - 4, 1)) or [""]))
    lines.append("")
    options = list(question.get("options") or [])
    if options:
        options.append("Custom text…")
    selected = max(0, min(selected, len(options) - 1))
    selected_start = selected_end = 0
    for i, option in enumerate(options):
        prefix = f" {'▸' if i == selected else ' '} {i + 1}) "
        wrapped = [line for paragraph in str(option).split("\n")
                   for line in (textwrap.wrap(paragraph, max(w - len(prefix) - 1, 1)) or [""])]
        start = len(lines)
        for j, line in enumerate(wrapped):
            row = (prefix if j == 0 else " " * len(prefix)) + line
            lines.append(_mark(pad(row, w), "c") if i == selected else row)
        if i == selected:
            selected_start, selected_end = start, len(lines)
    if not options:
        lines.append("  " + _mark("free text — the pod offered no options", "d"))
    page_size = max(h - 2, 1)
    if len(lines) > page_size:
        page_size = max(h - 3, 1)  # reserve the scroll indicator
    if scroll is None:
        # An option taller than the viewport starts at its first line; PgDn
        # reads the remainder without changing the answer selection.
        scroll = min(selected_start, max(selected_end - page_size, 0))
    start = max(0, min(scroll, max(len(lines) - page_size, 0)))
    return lines, start, page_size


@dataclass(frozen=True)
class AttentionRow:
    """One selectable row on the questions list or the pods graph: a pod, or a question under it."""

    kind: str
    pod: dict[str, Any]
    question: dict[str, Any] | None = None


def attention_rows(stats: Mapping[str, Any], *, questions_only: bool = False) -> list[AttentionRow]:
    """Pods as the unit, questions nested: what both the `a` list and the `g` graph walk.

    `questions_only` is the `a` screen (askers only). The graph is every visible
    pod, so a running attempt with no question is still selectable and controllable.
    """
    q_by: dict[str, list[dict[str, Any]]] = {}
    for q in stats.get("questions") or []:
        q_by.setdefault(str(q.get("attempt_id") or ""), []).append(dict(q))
    if questions_only:
        order: list[dict[str, Any]] = []
        seen: set[str] = set()
        known = pods_by_attempt(stats)
        for q in stats.get("questions") or []:
            aid = str(q.get("attempt_id") or "")
            if not aid or aid in seen:
                continue
            seen.add(aid)
            order.append(known.get(aid) or {"id": aid, "state": str(q.get("attempt_state") or "")})
        pods = order
    else:
        pods = visible_pods(stats)
    rows: list[AttentionRow] = []
    for pod in pods:
        rows.append(AttentionRow("pod", pod))
        for q in q_by.get(str(pod.get("id") or ""), []):
            rows.append(AttentionRow("question", pod, q))
    return rows


def _attention_pod_line(
    pod: Mapping[str, Any], stats: Mapping[str, Any], w: int, selected: bool, tick: int | None
) -> str:
    state = str(pod.get("state") or "")
    glyph, colour = _spin(tick, state)
    nq = _pod_question_count(stats, pod)
    chip = (_chip("ANSWER", tick) + " ") if nq else ""
    marker = _mark("▸", "w") if selected else " "
    issue = f"#{pod.get('issue')} " if pod.get("issue") not in (None, "") else ""
    name = str(pod.get("name") or pod.get("run_name") or "")
    qbit = f" · {nq}q" if nq else ""
    line = (
        marker
        + " "
        + chip
        + _mark(glyph, colour)
        + " "
        + _mark(str(pod.get("id") or "?"), "w" if selected else "d")
        + "  "
        + issue
        + _mark(clip(name, max(w // 4, 8)), "w" if selected else "d")
        + "  "
        + _mark(state + qbit, colour)
    )
    return pad(clip(line, w), w)


def _attention_question_line(
    row: AttentionRow, stats: Mapping[str, Any], w: int, selected: bool, tick: int | None = None
) -> str:
    q = row.question or {}
    marker = _mark("▸", "w") if selected else " "
    age = _age(stats, q.get("ts")) or 0.0
    left = float(q.get("ttl_s", 14400)) - age
    label = question_label(q)
    brief = question_brief(q, max(w - 28 - len(label) - 3, 12))
    line = (
        marker
        + "    "
        + _mark(str(q.get("qid") or "?").upper(), "r")
        + "  "
        + _mark(f"[{label}]", "a")
        + " "
        + _mark(brief, "w" if selected else "d")
        + "  "
        + _mark("ttl " + fmt_short(left), "a" if left > 0 else "r")
    )
    return pad(clip(line, w), w)


def _render_attention(
    stats: Mapping[str, Any],
    rows: Sequence[AttentionRow],
    w: int,
    h: int,
    *,
    selected: int,
    tick: int | None,
    head: str,
    empty: str = "no pods",
) -> list[str]:
    if not rows:
        body = [head, "", " " + _mark(empty, "d")]
        return [pad(clip(line, w), w) for line in body[:h]] + [" " * w] * max(h - len(body), 0)
    selected = max(0, min(selected, len(rows) - 1))
    per_page = max(h - 2, 1)
    start = min(max(selected - per_page + 1, 0), max(len(rows) - per_page, 0))
    page = list(rows)[start : start + per_page]
    if len(rows) > per_page:
        head += _mark(f"   {start + 1}–{start + len(page)} of {len(rows)}", "d")
    body = [clip(head, w), ""]
    for i, row in enumerate(page, start):
        if row.kind == "pod":
            body.append(_attention_pod_line(row.pod, stats, w, i == selected, tick))
        else:
            body.append(_attention_question_line(row, stats, w, i == selected, tick))
    return [pad(clip(line, w), w) for line in body[:h]] + [" " * w] * max(h - len(body), 0)


def questions_list_screen(
    stats: Mapping[str, Any], w: int, h: int, *, selected: int = 0, tick: int | None = None
) -> list[str]:
    """`a`: pods that are waiting on you, each with its questions nested underneath.

    The pod is the unit you control (`e` eject, `x` pause, `m` say, `t` transcript);
    ⏎ on a question (or on the pod) opens :func:`question_screen`.
    """
    rows = attention_rows(stats, questions_only=True)
    pods_n = sum(1 for r in rows if r.kind == "pod")
    q_n = sum(1 for r in rows if r.kind == "question")
    head = (
        " "
        + _mark("questions", "w")
        + " · "
        + _mark(f"{q_n} open", "r" if q_n else "d")
        + (f" · {pods_n} pod" + ("s" if pods_n != 1 else "") if pods_n else "")
    )
    return _render_attention(
        stats, rows, w, h, selected=selected, tick=tick, head=head, empty="no open questions"
    )


def graph_screen(
    stats: Mapping[str, Any], w: int, h: int, *, selected: int = 0, tick: int | None = None
) -> list[str]:
    """`g`: every visible pod, questions hanging off the ones that asked.

    Same cursor and the same keys as the questions list, plus pods that have
    nothing to ask — so a running Corner attempt is as selectable as a blocked one.
    """
    rows = attention_rows(stats, questions_only=False)
    n = sum(1 for r in rows if r.kind == "pod")
    head = " " + _mark("pods", "w") + " · " + _mark(f"{n} visible", "d")
    return _render_attention(stats, rows, w, h, selected=selected, tick=tick, head=head)


def detail_screen(doc: Mapping[str, Any], w: int, h: int) -> list[str]:
    """`⏎` on a pod: the attempt, its timeline, the evidence checklist and its policy."""
    attempt = doc.get("attempt") or {}
    run = doc.get("run") or {}
    events = list(doc.get("events") or [])
    state = str(attempt.get("state", "?"))
    head = (
        " "
        + _mark("fleet", "w")
        + " › "
        + _mark(str(attempt.get("id", "?")), "w")
        + f"  {row_ref(run)} "
        + _mark(clip(str(run.get("name", "")), max(w // 3, 10)), "d")
        + f"   {run.get('workflow', '')} · attempt {attempt.get('n', 1)}   "
        + _mark(state, _bullet(state)[1])
        + f"   {attempt.get('model_name') or '—'} · {attempt.get('harness') or '—'}   "
        + _mark("Esc back", "d")
    )

    evidence = {}
    for event in events:
        if event.get("kind") == "evidence":
            payload = event.get("payload") or {}
            evidence[str(payload.get("type", "?"))] = bool(payload.get("ok", True))
    checklist = " evidence   "
    for kind in ("tests-red-green", "build-log", "screenshot", "review-rationale"):
        got = evidence.get(kind)
        checklist += f"{kind} " + _mark("✓" if got else ("✗" if got is False else "—"), "g" if got else "d") + "  "

    tokens = _tokens_of(attempt)
    started = parse_ts(attempt.get("started_at"))
    elapsed = attempt.get("wall_s") or (
        (datetime.now(UTC) - started).total_seconds() if started and not attempt.get("ended_at") else None
    )
    # A pod with no sandbox is running on the node itself, which is a fact worth
    # seeing rather than a blank: `sandbox.mode: none` is the un-isolated path.
    sandbox_id = str(attempt.get("sandbox") or "")
    # §6a: the other pod(s) this one's claim overlaps. Injected by the app from
    # `stats_for_watch()["contested"]`; absent (or empty) means no dispute.
    # `left_w` is computed below as `max(int(w * 0.66), 20)`; the claim line's
    # overhead is 48 columns (label + flag + run id + glob), so the name takes
    # whatever the run frame's interior has left.
    name_w = max(max(int(w * 0.66), 20) - 2 - 48, 8)
    claim_lines = []
    for c in doc.get("claims") or []:
        if not isinstance(c, Mapping):
            continue
        who = str(c.get("name") or c.get("run") or c.get("attempt") or "?")
        claim_lines.append(
            " claim      "
            + _mark(f"{FLAG} {clip(who, name_w)}", "w")
            + " "
            + _mark(clip(str(c.get("run") or c.get("attempt") or ""), 8), "d")
            + " "
            + _mark(clip(str(c.get("path_glob") or ""), 24), "a")
        )
    left_lines = [
        " branch      " + _mark(str(attempt.get("branch") or "—"), "d"),
        " sandbox     " + (_mark(sandbox_id, "g") if sandbox_id else _mark("none (on the node)", "y")),
        " tokens      "
        + bar(tokens / float(attempt.get("policy", {}).get("tokens") or 2_000_000), 30, "b")
        + f" {fmt_tokens(tokens)}",
        " wall        " + _mark(fmt_elapsed(elapsed), "d"),
        *claim_lines,
        checklist,
        "",
        " " + _mark("TIMELINE", "d"),
    ]
    # The ledger returns events newest-first by id; the timeline reads forward in time.
    chronological = sorted(events, key=lambda e: (parse_ts(e.get("ts")) or _EPOCH))
    for event in chronological[-(h - 12) :]:
        moment = parse_ts(event.get("ts"))
        stamp = moment.astimezone().strftime("%H:%M:%S") if moment else "--:--:--"
        left_lines.append(
            f" {stamp} "
            + pad(clip(str(event.get("kind", "")), 13), 13)
            + " "
            + _mark(activity_phrase(str(event.get("kind", "")), event.get("payload") or {}), "d")
        )

    policy = attempt.get("policy") or {}
    tools = policy.get("tools") or []
    right_lines = [
        " " + _mark("POLICY", "d"),
        " paused      " + _mark("yes" if policy.get("paused") else "no", "a" if policy.get("paused") else "g"),
        " tools       " + _mark(", ".join(tools) if tools else "all (none declared)", "d"),
        " tier ceil   " + _mark(str(policy.get("tier_ceiling") or "—"), "d"),
        " wall/tok    " + _mark(f"{policy.get('wall_s') or '—'}s / {policy.get('tokens') or '—'}", "d"),
        "",
        " " + _mark("FAILURE", "d"),
        " class       "
        + _mark(str(attempt.get("failure_class") or "none"), "a" if attempt.get("failure_class") else "d"),
        " outcome     " + _mark(str(attempt.get("outcome") or "—"), "d"),
        " reason      " + _mark(clip(str(attempt.get("reason") or "—"), max(w // 3 - 14, 8)), "d"),
        "",
        " " + _mark("C caps · x pause · e eject · a answer · m say", "d"),
    ]

    body_h = max(h - 2, 3)
    left_w = max(int(w * 0.66), 20)
    body = beside(frame("run", left_lines, left_w, body_h), frame("control", right_lines, w - left_w, body_h))
    return [pad(head, w), *[pad(line, w) for line in body]]


def too_small(w: int, h: int) -> list[str]:
    return [
        pad(" " + _mark("fleet watch needs a wider terminal", "a"), max(w, 1)),
        pad(f" {w}x{h} — minimum is {MIN_COLS}x{MIN_LINES}. `fleet status` works at any width.", max(w, 1)),
    ]


def screen_layout(
    stats: Mapping[str, Any],
    w: int,
    h: int,
    *,
    selected: int = 0,
    mode: str = "auto",
    tick: int | None = None,
) -> Layout:
    """The geometry :func:`compose` will use for this data at this size.

    The pods pane is measured before the bands are cut, so it takes what it
    needs and the events pane — not a hard-coded 11 rows — absorbs the slack.
    Exposed so a test can check pane rectangles rather than guess at them.
    """
    w -= preview_width(w, mode, stats) + (1 if preview_width(w, mode, stats) else 0)
    probe_h = max(h - 2 - 10 - EVENTS_MIN_H, 3)
    pods_needed = len(pods_body(stats, w, probe_h, selected=selected, mode=mode, tick=tick))
    return layout(w, h, pods_needed=pods_needed, questions_needed=len(questions_lines(stats, right_width(w))))


def compose(
    stats: Mapping[str, Any],
    health: Mapping[str, Any],
    w: int,
    h: int,
    *,
    selected: int = 0,
    mode: str = "auto",
    refresh: float = 5.0,
    stale: bool = False,
    message: str = "",
    pools: Mapping[str, int] | None = None,
    tick: int | None = None,
    preview: Mapping[str, Any] | None = None,
) -> list[str]:
    """The whole main screen as `h` lines of exactly `w` visible columns.

    Every rectangle comes from :func:`layout` at this call's ``w``/``h``: there
    is no reference size and no assumption that three tiles fit.  ``tick``, when
    given, is the animation frame — spinners and pulsing chips read it, nothing
    else does, so a screen composed with the same tick is byte-identical.
    """
    if w < MIN_COLS or h < MIN_LINES:
        lines = too_small(w, h)
        return [pad(line, max(w, 1)) for line in lines[:h]] + [" " * max(w, 1)] * max(h - len(lines), 0)

    box = screen_layout(stats, w, h, selected=selected, mode=mode, tick=tick)

    top = _columns(
        fleet_pane(stats, box.left_w, box.top_h),
        model_pane(stats, box.right_w, box.top_h, pools),
        box.width,
    )
    right = questions_pane(stats, box.right_w, box.questions_h, tick=tick) + held_pane(
        stats, box.right_w, box.held_h, tick=tick
    )
    bottom = _columns(events_pane(stats, box.left_w, box.bottom_h), right, box.width)

    header = header_line(stats, health, w, refresh, tick=tick)
    if stale:
        # Amber, not red: red on this screen means "a human is the blocker".
        header = pad(clip(header, w - 9) + _mark(" STALE", "a") + "  ", w)
    footer = pad(message or footer_line(stats, w), w)
    pods = pods_pane(stats, box.width, box.pods_h, selected=selected, mode=mode, tick=tick)
    body = [*top, *pods, *bottom]
    extra = preview_width(w, mode, stats)
    if extra:
        body = _columns(body, selected_pane(stats, selected, preview, extra, h-2), w)
    screen = [header, *body, footer]
    screen = [pad(line, w) for line in screen[:h]]
    screen += [" " * w] * (h - len(screen))
    return screen


def footer_line(stats: Mapping[str, Any], w: int) -> str:
    """The key hints, with the automations strip appended when it fits (§2.6).

    A line, not a pane: the automations are background machinery, and the moment
    they deserve their own rectangle is the moment something is wrong with them
    — which is what `fleet automations` is for. It is dropped rather than
    truncated when the terminal is narrow, because a half-printed "in 4h" is
    worse than no strip at all.
    """
    strip = strip_line(list(stats.get("automations") or []))
    if not strip:
        return FOOTER
    combined = f"{FOOTER}  {{d}}·{{/}} {{d}}{strip}{{/}}"
    return combined if vis(combined) <= w else FOOTER


def overlay(base: Sequence[str], modal: Sequence[str], w: int, h: int) -> list[str]:
    """Drop a modal into the middle of a composed screen, replacing whole rows."""
    out = [pad(line, w) for line in base]
    if not modal:
        return out
    modal_w = max(vis(line) for line in modal)
    left = max((w - modal_w) // 2, 0)
    top = max((h - len(modal)) // 2, 0)
    for i, line in enumerate(modal):
        row = top + i
        if 0 <= row < len(out):
            out[row] = pad(" " * left + line, w)
    return out


def help_modal(w: int) -> list[str]:
    body = [
        " " + _mark("keys", "w"),
        "",
        "  j / k     select pod            ⏎  detail view",
        "  g         pods graph (each pod is selectable)",
        "  a         questions, grouped by pod",
        "  v         tiles ⇄ rows          e  eject (confirm)",
        "  m         say something to it   t  transcript tail",
        "  x         pause this attempt   C  caps editor",
        "  P         pause ALL (confirm)  r  refresh now",
        "  ?         this help            q  quit",
        "",
        " " + _mark("every key writes an event with by:$USER; the sentinel picks it up", "d"),
    ]
    return frame("help", body, min(w - 4, 76), len(body) + 2)


# ------------------------------------------------------------------ the app


class Watcher:
    """Background refresher: one thread, last-good snapshot, never blocks the UI."""

    def __init__(self, client: FleetClient, refresh: float = 5.0) -> None:
        self.client = client
        self.refresh = refresh
        self._lock = threading.Lock()
        self._stats: dict[str, Any] = {}
        self._health: dict[str, Any] = {"ok": False, "daemon": "?"}
        self._fetched_at: float = 0.0
        self._error: str = ""
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._first = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="fleet-watch", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        self._first.set()

    def wait_first(self, timeout: float) -> bool:
        """Block until the first refresh attempt finishes (success or error)."""
        return self._first.wait(timeout)

    def poke(self) -> None:
        self._wake.set()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                fetch = getattr(self.client, "watch_snapshot", None)
                if fetch is not None:
                    stats, health = fetch()
                else:
                    stats, health = self.client.status(), self.client.healthz()
                with self._lock:
                    self._stats, self._health, self._error = stats, health, ""
                    self._fetched_at = time.monotonic()
            except FleetError as exc:
                with self._lock:
                    self._error = str(exc)
            except Exception as exc:  # noqa: BLE001 - a refresh must never kill the panel
                with self._lock:
                    self._error = f"{type(exc).__name__}: {exc}"
            self._first.set()
            self._wake.wait(self.refresh)
            self._wake.clear()

    @property
    def generation(self) -> float:
        """The monotonic time of the last good fetch; the paint loop's cache key."""
        with self._lock:
            return self._fetched_at

    def snapshot(self) -> tuple[dict[str, Any], dict[str, Any], bool, str]:
        """The last good fetch. Callers must not mutate the dicts.

        The watcher replaces these mappings on a successful refresh rather than
        editing them, so the paint loop can hold the returned objects across a
        tick without a per-frame copy of the whole snapshot.
        """
        with self._lock:
            age = time.monotonic() - self._fetched_at if self._fetched_at else None
            # Two refresh periods: one missed tick is a slow query, two is a problem.
            stale = self._fetched_at == 0.0 or (age is not None and age > self.refresh * 2) or bool(self._error)
            return self._stats, self._health, stale, self._error


class _App:
    """Curses front end. Layout comes from `compose`; this class only paints and reacts."""

    def __init__(self, stdscr: Any, client: FleetClient, refresh: float, by: str, pools: Mapping[str, int]) -> None:
        self.stdscr = stdscr
        self.client = client
        self.by = by
        self.pools = pools
        self.watcher = Watcher(client, refresh)
        self.refresh = refresh
        self.selected = 0
        self.mode = "auto"
        #: The open question the `question` screen is on (#185).
        self.question_qid: str | None = None
        self.question_selected = 0
        self.option_selected = 0
        self.question_scroll: int | None = None

        self.question_back = "questions"
        self.graph_selected = 0
        self.view = "main"
        self.message = ""
        self.detail: dict[str, Any] | None = None
        self.detail_for: str | None = None
        self.preview: dict[str, Any] | None = None
        self._preview_key: tuple[str, float] | None = None
        self._preview_future: Future[Any] | None = None
        self._preview_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="fleet-preview")
        self.caps_checked: list[str] = []
        self.caps_cursor = 0
        #: The attempt the caps editor was opened on, frozen at open time: the
        #: pod list is re-sorted every refresh, so an index would apply one
        #: attempt's allowlist to whatever slid into its place.
        self.caps_attempt: dict[str, Any] | None = None
        self.transcript_for: Mapping[str, Any] | None = None
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="fleet-act")
        self._pending: Future[Any] | None = None
        self._colours: dict[str, int] = {}
        self._last_size: tuple[int, int] = (0, 0)
        self._last_shape: tuple[Any, ...] = ()
        # Animation: a tick counter driven by the 250ms getch timeout, plus the
        # cells the last full paint put a spinner or a chip in.  A tick repaints
        # those cells and nothing else — full repaints stay tied to data.
        self._tick = 0
        self._spin_cells: list[tuple[int, int]] = []
        self._chip_cells: list[tuple[int, int, str]] = []
        self._paint_key: tuple[Any, ...] = ()

    # ------------------------------------------------------------ painting

    #: colour name -> xterm-256 index, used when the terminal has 256 colours.
    PALETTE_256 = {
        "red": 203,
        "amber": 214,
        "green": 114,
        "dim": 245,
        "white": 255,
        "blue": 74,
        "selection": 74,
        "faint": 238,
        "alert": 203,
        "alert_dim": 160,
        "spin": 84,
    }

    def _init_colours(self) -> None:
        """Build one pair per colour name, 256-colour where the terminal has them.

        `use_default_colors()` keeps the terminal's own background (a light theme
        stays light).  Below 256 colours every name falls back to one of the
        eight ANSI basics; the attention colours keep `A_REVERSE`, which works on
        a monochrome terminal too, so "waiting on you" survives any palette.
        """
        try:
            curses.start_color()
            curses.use_default_colors()
        except curses.error:  # pragma: no cover - terminals without colour
            return
        basics = {
            "red": curses.COLOR_RED,
            "amber": curses.COLOR_YELLOW,
            "green": curses.COLOR_GREEN,
            "dim": curses.COLOR_WHITE,
            "white": curses.COLOR_WHITE,
            "blue": curses.COLOR_CYAN,
            "selection": curses.COLOR_CYAN,
            "faint": curses.COLOR_BLACK,
            "alert": curses.COLOR_RED,
            "alert_dim": curses.COLOR_RED,
            "spin": curses.COLOR_GREEN,
        }
        extra = {
            "dim": curses.A_DIM,
            "faint": curses.A_DIM,
            "white": curses.A_BOLD,
            "selection": curses.A_REVERSE | curses.A_BOLD,
            "spin": curses.A_BOLD,
            "alert": curses.A_REVERSE | curses.A_BOLD,
            "alert_dim": curses.A_REVERSE | curses.A_DIM,
        }
        rich = getattr(curses, "COLORS", 8) >= 256
        for i, name in enumerate(basics, start=1):
            colour = self.PALETTE_256[name] if rich else basics[name]
            try:
                curses.init_pair(i, colour, -1)
            except curses.error:  # pragma: no cover - pair table too small
                continue
            self._colours[name] = curses.color_pair(i) | extra.get(name, 0)

    def _attr(self, colour: str) -> int:
        if colour == "selection":
            return self._colours.get(colour, 0) | curses.A_REVERSE | curses.A_BOLD
        return self._colours.get(colour, curses.A_NORMAL) if colour != DEFAULT_COLOUR else curses.A_NORMAL

    def _put(self, y: int, x: int, text: str, attr: int) -> int:
        """Write ``text`` at ``(y, x)``, clipped to the window; return columns used.

        The last cell of a row is written with ``insstr``: ``addstr`` there wraps
        the cursor, which returns ERR on every row and *scrolls* on the bottom
        one.  The old code swallowed that error, which was fine for the corner
        cell and hid real clipping bugs everywhere else.
        """
        height, width = self.stdscr.getmaxyx()
        if not (0 <= y < height) or x < 0 or x >= width:
            return 0
        chunk = text[: width - x]
        if not chunk:
            return 0
        try:
            if x + len(chunk) >= width:
                if len(chunk) > 1:
                    self.stdscr.addstr(y, x, chunk[:-1], attr)
                self.stdscr.insstr(y, width - 1, chunk[-1], attr)
            else:
                self.stdscr.addstr(y, x, chunk, attr)
        except curses.error:  # pragma: no cover - terminal hiccup, never fatal
            pass
        return len(chunk)

    def _paint(self, lines: Sequence[str], shape: tuple[Any, ...] = ()) -> None:
        height, width = self.stdscr.getmaxyx()
        if (height, width) != self._last_size or shape != self._last_shape:
            # A resize or a pane that changed height moves every box below it.
            # ncurses would repaint that with a scroll optimisation, which some
            # terminals render badly, so a shape change repaints from scratch;
            # steady-state frames keep the cheap diff.
            self.stdscr.clear()
            self._last_size, self._last_shape = (height, width), shape
        else:
            self.stdscr.erase()
        spins: list[tuple[int, int]] = []
        chips: list[tuple[int, int, str]] = []
        for y, line in enumerate(lines[:height]):
            x = 0
            for text, colour in to_curses_segments(line):
                if x >= width:
                    break
                used = self._put(y, x, text, self._attr(colour))
                if used:
                    # Remember where the animated cells landed so a tick can
                    # repaint them without recomposing the screen.
                    if colour == "spin":
                        spins.append((y, x))
                    elif colour in ("alert", "alert_dim"):
                        chips.append((y, x, text[:used]))
                x += used or len(text[: width - x])
        self._spin_cells, self._chip_cells = spins, chips
        self.stdscr.noutrefresh()
        curses.doupdate()

    def _animate(self) -> None:
        """Repaint only the spinner and chip cells the last full paint recorded."""
        self._tick += 1
        if not self._spin_cells and not self._chip_cells:
            return
        glyph = SPINNER[self._tick % len(SPINNER)]
        spin_attr = self._attr("spin")
        for y, x in self._spin_cells:
            self._put(y, x, glyph, spin_attr)
        chip_attr = self._attr("alert" if self._tick % 2 == 0 else "alert_dim")
        for y, x, text in self._chip_cells:
            self._put(y, x, text, chip_attr)
        self.stdscr.noutrefresh()
        curses.doupdate()

    # ------------------------------------------------------------- helpers

    def _refresh_preview(self, stats: Mapping[str, Any]) -> None:
        current = self._current(stats)
        if not current:
            self.preview = None
            return
        key = (str(current["id"]), self.watcher.generation)
        if self._preview_key and self._preview_key[0] != key[0]:
            self.preview = None
        if self._preview_future is not None:
            if not self._preview_future.done():
                return
            try:
                doc = self._preview_future.result()
            except Exception as exc:  # noqa: BLE001 - a detail failure must not freeze the dashboard
                doc = {"error": str(exc)}
            self._preview_future = None
            if self._preview_key and self._preview_key[0] == key[0]:
                self.preview = doc
        if self._preview_key != key:
            if not self._preview_key or self._preview_key[0] != key[0]:
                self.preview = None
            self._preview_key = key
            self._preview_future = self._preview_pool.submit(self.client.attempt, key[0])

    def _pods(self, stats: Mapping[str, Any]) -> list[dict[str, Any]]:
        return visible_pods(stats)

    def _current(self, stats: Mapping[str, Any]) -> dict[str, Any] | None:
        pods = self._pods(stats)
        if not pods:
            return None
        self.selected = max(0, min(self.selected, len(pods) - 1))
        return pods[self.selected]

    def _act(self, label: str, fn: Any) -> None:
        """Run a write on the worker pool; the UI keeps drawing while it flies."""

        def work() -> None:
            try:
                fn()
                self.message = " " + _mark(f"{label}: ok", "g")
            except Exception as exc:  # noqa: BLE001 - surfaced on the footer, never fatal
                self.message = " " + _mark(f"{label}: {exc}", "r")
            self.watcher.poke()

        self.message = " " + _mark(f"{label}…", "d")
        self._pending = self.pool.submit(work)

    def _prompt(self, label: str) -> str:
        """Read a line on the footer.

        ``getstr`` obeys the window's read timeout, and the loop leaves that at
        ``TICK_MS``: without going blocking first it returns ``b""`` a quarter
        second later and every key the operator then types falls through to
        :meth:`_handle` as a hotkey — typing an answer containing "ey" ejects
        the selected attempt.  So read blocking, exactly like :meth:`_confirm`.
        """
        height, width = self.stdscr.getmaxyx()
        shown = strip(clip(label, width - 2))
        curses.echo()
        with contextlib.suppress(curses.error):  # a terminal with no visible cursor
            curses.curs_set(1)
        self.stdscr.timeout(-1)
        try:
            self._put(height - 1, 0, " " * (width - 1), curses.A_NORMAL)
            self._put(height - 1, 0, shown, curses.A_NORMAL)
            self.stdscr.refresh()
            raw = self.stdscr.getstr(height - 1, min(len(shown) + 1, width - 2), 200)
        except curses.error:  # pragma: no cover - terminal hiccup
            raw = b""
        finally:
            self.stdscr.timeout(TICK_MS)
            curses.noecho()
            with contextlib.suppress(curses.error):
                curses.curs_set(0)
            self._paint_key = ()  # the prompt scribbled on the screen; repaint it
        return raw.decode(errors="replace").strip()

    def _confirm(self, label: str) -> bool:
        height, width = self.stdscr.getmaxyx()
        try:
            self._put(height - 1, 0, " " * (width - 1), curses.A_NORMAL)
            self._put(height - 1, 0, strip(clip(label + " [y/N] ", width - 2)), curses.A_NORMAL)
            self.stdscr.refresh()
        except curses.error:  # pragma: no cover
            pass
        self.stdscr.timeout(-1)
        key = self.stdscr.getch()
        self.stdscr.timeout(TICK_MS)
        self._paint_key = ()  # a declined confirm changes nothing else; repaint or it stays on the footer
        return key in (ord("y"), ord("Y"))

    # ---------------------------------------------------------------- keys

    def _open_detail(self, attempt_id: str) -> None:
        self.view = "detail"
        self.detail, self.detail_for = None, attempt_id

        def work() -> None:
            try:
                self.detail = self.client.attempt(attempt_id)
            except Exception as exc:  # noqa: BLE001
                self.detail = {"attempt": {"id": attempt_id}, "events": [], "error": str(exc)}

        self.pool.submit(work)

    def _open_caps(self, attempt: Mapping[str, Any]) -> None:
        tools = list((attempt.get("policy") or {}).get("tools") or [])
        self.caps_checked = tools or list(TOOL_NAMES)
        self.caps_cursor = 0
        self.caps_attempt = dict(attempt)
        self.view = "caps"

    def _detail_attempt(self, stats: Mapping[str, Any]) -> dict[str, Any] | None:
        """The attempt the detail screen is about — the live pod row where there still is one."""
        attempt_id = self.detail_for
        if attempt_id is None:
            return None
        for pod in self._pods(stats):
            if str(pod.get("id")) == attempt_id:
                return dict(pod)
        attempt = (self.detail or {}).get("attempt") or {}
        return dict(attempt) if str(attempt.get("id")) == attempt_id else None

    # ------------------------------------------------------------- actions

    def _answer(self, stats: Mapping[str, Any], attempt: Mapping[str, Any] | None) -> None:
        """`a`: open the questions list, cursor on this attempt's first question."""
        rows = attention_rows(stats, questions_only=True)
        if not rows:
            self.message = " " + _mark("no open questions", "d")
            return
        self.question_selected = 0
        if attempt:
            aid = str(attempt.get("id"))
            for i, row in enumerate(rows):
                if str(row.pod.get("id")) == aid and row.kind == "question":
                    self.question_selected = i
                    break
            else:
                for i, row in enumerate(rows):
                    if str(row.pod.get("id")) == aid:
                        self.question_selected = i
                        break
        self.view = "questions"

    def _open_question(self, stats: Mapping[str, Any], index: int) -> None:
        """⏎ on a list entry: the whole question, where the answer keys are."""
        questions = list(stats.get("questions") or [])
        if not questions:
            return
        index = max(0, min(index, len(questions) - 1))
        self.question_selected = index
        self.question_qid = str(questions[index].get("qid"))
        self.option_selected = 0
        self.question_scroll = None
        self.view = "question"

    def _open_question_obj(self, question: Mapping[str, Any], *, back: str = "questions") -> None:
        self.question_qid = str(question.get("qid"))
        self.question_back = back
        self.option_selected = 0
        self.question_scroll = None
        self.view = "question"

    def _open_row_question(self, rows: Sequence[AttentionRow], index: int, *, back: str) -> None:
        """⏎: a question row opens it; a pod row opens that pod's first question."""
        if not rows:
            return
        index = max(0, min(index, len(rows) - 1))
        row = rows[index]
        if row.kind == "question" and row.question:
            self._open_question_obj(row.question, back=back)
            return
        aid = str(row.pod.get("id") or "")
        for later in rows[index + 1 :]:
            if later.kind == "pod":
                break
            if later.kind == "question" and later.question and str(later.pod.get("id")) == aid:
                self._open_question_obj(later.question, back=back)
                return

    def _handle_pod_keys(self, key: int, pod: Mapping[str, Any] | None) -> bool:
        """eject / pause / say / caps / transcript / detail on `pod`. True if consumed."""
        if not pod or not pod.get("id"):
            return False
        if key == ord("e"):
            self._eject(pod)
        elif key == ord("x"):
            self._toggle_pause(pod)
        elif key == ord("m"):
            self._say(pod)
        elif key == ord("C"):
            self._open_caps(pod)
        elif key == ord("t"):
            self._transcript(pod)
        elif key == ord("d"):
            self._open_detail(str(pod["id"]))
        else:
            return False
        return True

    def _handle_attention(self, key: int, stats: Mapping[str, Any], *, questions_only: bool, back: str) -> bool:
        """Shared j/k + ⏎ + pod keys for the questions list and the pods graph."""
        rows = attention_rows(stats, questions_only=questions_only)
        attr = "question_selected" if questions_only else "graph_selected"
        if not rows:
            self.view = "main"
            self.message = " " + _mark("no open questions" if questions_only else "no pods", "d")
            return True
        cursor = max(0, min(int(getattr(self, attr)), len(rows) - 1))
        setattr(self, attr, cursor)
        row = rows[cursor]
        if key == ord("r"):
            self.watcher.poke()
            self.message = ""
        elif key in (ord("j"), ord("n"), curses.KEY_DOWN):
            setattr(self, attr, (cursor + 1) % len(rows))
        elif key in (ord("k"), ord("p"), curses.KEY_UP):
            setattr(self, attr, (cursor - 1) % len(rows))
        elif key in (curses.KEY_ENTER, 10, 13, ord("a"), ord("l")):
            if row.kind == "pod" and not _pod_question_count(stats, row.pod):
                self._open_detail(str(row.pod["id"]))
            else:
                self._open_row_question(rows, cursor, back=back)
        elif self._handle_pod_keys(key, row.pod):
            return True
        return True

    def _handle_questions(self, key: int, stats: Mapping[str, Any]) -> bool:
        """The list: j/k move, ⏎ opens the selected question; pod keys act on its asker."""
        return self._handle_attention(key, stats, questions_only=True, back="questions")

    def _handle_graph(self, key: int, stats: Mapping[str, Any]) -> bool:
        """The pods graph: every visible pod is a row you can select and control."""
        if key == ord("g"):
            self.view = "main"
            return True
        return self._handle_attention(key, stats, questions_only=False, back="graph")

    def _open_graph(self, stats: Mapping[str, Any]) -> None:
        rows = attention_rows(stats, questions_only=False)
        current = self._current(stats)
        aid = str((current or {}).get("id") or "")
        self.graph_selected = 0
        for i, row in enumerate(rows):
            if str(row.pod.get("id")) == aid:
                self.graph_selected = i
                break
        self.view = "graph"

    def _question_index(self, stats: Mapping[str, Any]) -> tuple[list[dict[str, Any]], int]:
        """The open questions and where the screen is in them; index 0 once its own is answered."""
        questions = [dict(q) for q in stats.get("questions") or []]
        for i, q in enumerate(questions):
            if str(q.get("qid")) == self.question_qid:
                return questions, i
        if questions:
            self._open_question(stats, 0)
        return questions, 0

    def _question_pod(self, stats: Mapping[str, Any], question: Mapping[str, Any]) -> dict[str, Any] | None:
        return pods_by_attempt(stats).get(str(question.get("attempt_id")))

    def _send_answer(
        self, question: Mapping[str, Any], text: str, *, remaining: int = 1, literal: bool = False
    ) -> None:
        qid = str(question["qid"])
        picked = text.strip()
        answer = picked if literal else option_for(question, picked)
        if not answer:
            return
        # A bare number that is not an option is a miss, not the text "9".
        # `fleet answer QID 9` refuses the same way; sending it would unblock
        # the pod on a sentence it never offered.
        if not literal and picked.isdigit() and answer == picked:
            n = len(question.get("options") or [])
            self.message = " " + _mark(f"{qid.upper()} has {n} option(s); {picked} is not one of them", "a")
            return
        self._act(f"answer {qid}", lambda: self.client.answer(qid, answer, self.by))
        # The one just answered is still in this snapshot; "more" means any other.
        self.view = "questions" if remaining > 1 else "main"

    def _custom_answer(self, question: Mapping[str, Any], *, remaining: int) -> None:
        text = self._prompt(f" answer {str(question['qid']).upper()} (custom text): ")
        if text:
            self._send_answer(question, text, remaining=remaining, literal=True)

    def _handle_question(self, key: int, stats: Mapping[str, Any]) -> bool:
        """Arrows select answers, Enter submits, PgUp/PgDn read, n/p switch questions."""
        questions, index = self._question_index(stats)
        if not questions:
            self.view = "main"
            self.message = " " + _mark("no open questions", "d")
            return True
        question = questions[index]
        self.question_qid = str(question.get("qid"))
        options = question.get("options") or []
        self.option_selected = max(0, min(self.option_selected, len(options)))
        if key == ord("r"):
            self.watcher.poke()
            self.message = ""
        elif ord("1") <= key <= ord("9"):
            if options and int(chr(key)) == len(options) + 1:
                self._custom_answer(question, remaining=len(questions))
            else:
                self._send_answer(question, chr(key), remaining=len(questions))
        elif key in (curses.KEY_ENTER, 10, 13) and options:
            if self.option_selected == len(options):
                self._custom_answer(question, remaining=len(questions))
            else:
                self._send_answer(question, str(self.option_selected + 1), remaining=len(questions))
        elif key in (ord("t"), ord("/"), curses.KEY_ENTER, 10, 13):
            self._custom_answer(question, remaining=len(questions))
        elif key in (ord("n"), curses.KEY_RIGHT):
            self._open_question(stats, (index + 1) % len(questions))
        elif key in (ord("p"), curses.KEY_LEFT):
            self._open_question(stats, (index - 1) % len(questions))
        elif key in (ord("j"), ord("k"), curses.KEY_DOWN, curses.KEY_UP) and options:
            step = 1 if key in (ord("j"), curses.KEY_DOWN) else -1
            self.option_selected = max(0, min(self.option_selected + step, len(options)))
            self.question_scroll = None
        elif key in (curses.KEY_PPAGE, curses.KEY_NPAGE, curses.KEY_HOME, curses.KEY_END,
                     ord("j"), ord("k"), curses.KEY_DOWN, curses.KEY_UP):
            height, width = self.stdscr.getmaxyx()
            lines, start, page_size = _question_page(
                question, width, height - 1, self.option_selected, self.question_scroll
            )
            step = page_size if key in (curses.KEY_PPAGE, curses.KEY_NPAGE) else 1
            if key in (curses.KEY_PPAGE, curses.KEY_UP, ord("k")):
                step = -step
            target = start + step
            if key == curses.KEY_HOME:
                target = 0
            elif key == curses.KEY_END:
                target = len(lines)
            self.question_scroll = max(0, min(target, max(len(lines) - page_size, 0)))
        return True

    def _eject(self, attempt: Mapping[str, Any]) -> None:
        attempt_id = str(attempt["id"])
        if self._confirm(f" eject {attempt_id}?"):
            reason = self._prompt(" reason: ") or "ejected from fleet watch"
            self._act(f"eject {attempt_id}", lambda: self.client.eject(attempt_id, reason, self.by))

    def _toggle_pause(self, attempt: Mapping[str, Any]) -> None:
        attempt_id = str(attempt["id"])
        paused = not bool((attempt.get("policy") or {}).get("paused"))
        self._act(
            f"{'pause' if paused else 'resume'} {attempt_id}",
            lambda: self.client.set_policy(attempt_id, {"paused": paused}, self.by),
        )

    def _say(self, attempt: Mapping[str, Any]) -> None:
        attempt_id = str(attempt["id"])
        text = self._prompt(f" say to {attempt_id}: ")
        if text:
            self._act(f"say {attempt_id}", lambda: self.client.say(attempt_id, text, self.by))

    def _transcript(self, attempt: Mapping[str, Any]) -> None:
        """`t`: open the transcript overlay tailing the harness log the ledger kept (issue 13)."""
        self.transcript_for = attempt
        self.view = "transcript"

    def _handle(self, key: int, stats: Mapping[str, Any]) -> bool:
        """Return False to quit."""
        pods = self._pods(stats)
        current = self._current(stats)
        if self.view == "caps":
            return self._handle_caps(key)
        if key == 27 and self.view != "main":  # Esc
            if self.view == "question":
                back = self.question_back if self.question_back in ("questions", "graph") else "questions"
                rows = attention_rows(stats, questions_only=(back == "questions"))
                attr = "question_selected" if back == "questions" else "graph_selected"
                for i, row in enumerate(rows):
                    if row.question and str(row.question.get("qid")) == self.question_qid:
                        setattr(self, attr, i)
                        break
                self.view = back
                return True
            self.view = "main"
            return True
        if key in (ord("q"), ord("Q")):
            if self.view != "main":
                self.view = "main"
                return True
            return False
        if self.view == "graph":
            return self._handle_graph(key, stats)
        if self.view == "questions":
            return self._handle_questions(key, stats)
        if self.view == "question":
            return self._handle_question(key, stats)
        if self.view == "detail":
            # The detail screen is about one attempt.  Its keys act on *that*
            # attempt: selection keys would otherwise move an invisible cursor
            # underneath it and `e`/`x`/`C` would hit a different pod.
            return self._handle_detail(key, stats)
        if key == ord("?"):
            self.view = "help" if self.view != "help" else "main"
        elif key in (ord("j"), curses.KEY_DOWN):
            self.selected = min(self.selected + 1, max(len(pods) - 1, 0))
        elif key in (ord("k"), curses.KEY_UP):
            self.selected = max(self.selected - 1, 0)
        elif key == ord("v"):
            height, width = self.stdscr.getmaxyx()
            box = screen_layout(stats, width, height, selected=self.selected, mode=self.mode)
            self.mode = "tiles" if row_mode(stats, box.width, box.pods_h, self.mode) else "rows"
        elif key == ord("g"):
            self._open_graph(stats)
        elif key == ord("r"):
            self.watcher.poke()
            self.message = ""
        elif key in (curses.KEY_ENTER, 10, 13) and current:
            self._open_detail(str(current["id"]))
        elif key == ord("t") and current:
            self._transcript(current)
        elif key == ord("a"):
            self._answer(stats, current)
        elif key == ord("m") and current:
            self._say(current)
        elif key == ord("e") and current:
            self._eject(current)
        elif key == ord("x") and current:
            self._toggle_pause(current)
        elif key == ord("C") and current:
            self._open_caps(current)
        elif key == ord("P"):
            paused = not bool(stats.get("paused"))
            verb = "pause ALL" if paused else "resume ALL"
            if self._confirm(f" {verb}?"):
                self._act(verb, lambda: self.client.pause(self.by) if paused else self.client.resume(self.by))
        return True

    def _handle_detail(self, key: int, stats: Mapping[str, Any]) -> bool:
        """The detail screen's keys, bound to the attempt on screen (its footer lists them)."""
        if key == ord("r"):
            self.watcher.poke()
            self.message = ""
            return True
        attempt = self._detail_attempt(stats)
        if attempt is None:
            return True
        if key == ord("a"):
            self._answer(stats, attempt)
        elif key == ord("e"):
            self._eject(attempt)
        elif key == ord("x"):
            self._toggle_pause(attempt)
        elif key == ord("C"):
            self._open_caps(attempt)
        elif key == ord("m"):
            self._say(attempt)
        elif key == ord("t"):
            self._transcript(attempt)
        return True

    def _handle_caps(self, key: int) -> bool:
        attempt = self.caps_attempt or {}
        if key in (27, ord("q")):
            self.view = "main"
        elif key in (ord("j"), curses.KEY_DOWN):
            self.caps_cursor = min(self.caps_cursor + 1, len(TOOL_NAMES) - 1)
        elif key in (ord("k"), curses.KEY_UP):
            self.caps_cursor = max(self.caps_cursor - 1, 0)
        elif key == ord(" "):
            tool = TOOL_NAMES[self.caps_cursor]
            if tool in self.caps_checked:
                self.caps_checked.remove(tool)
            else:
                self.caps_checked.append(tool)
        elif key in (curses.KEY_ENTER, 10, 13) and attempt.get("id"):
            attempt_id = str(attempt["id"])
            tools = [t for t in TOOL_NAMES if t in self.caps_checked]
            self.view = "main"
            self._act(f"caps {attempt_id}", lambda: self.client.set_policy(attempt_id, {"tools": tools}, self.by))
        return True

    def _shape(self, stats: Mapping[str, Any]) -> tuple[Any, ...]:
        """What makes panes change height — a change here forces a full repaint."""
        return (
            self.view,
            self.mode,
            len(self._pods(stats)),
            len(stats.get("questions") or []),
            len(stats.get("held") or []) + len(stats.get("parked") or []),
            len(stats.get("events") or []),
            len(stats.get("models") or []),
        )

    def _resize(self) -> None:
        """Adopt the terminal's new size; the next paint repaints from scratch.

        The size comes from the tty's own ioctl, never `shutil.get_terminal_size`
        — that consults ``$COLUMNS``/``$LINES`` first, and a stale exported value
        makes curses lay the screen out for a width the terminal does not have,
        which is precisely how a panel ends up with shredded borders.
        """
        curses.update_lines_cols()
        size = _tty_size()
        if size and (curses.LINES, curses.COLS) != size:
            with contextlib.suppress(curses.error):
                curses.resize_term(*size)
        self.stdscr.clear()
        self._last_size = (0, 0)
        self._paint_key = ()
        self._spin_cells, self._chip_cells = [], []

    # ---------------------------------------------------------------- loop

    def _key_of(self, stats: Mapping[str, Any], stale: bool, error: str) -> tuple[Any, ...]:
        """What must change before the screen is worth recomposing."""
        return (
            self.watcher.generation,
            self.stdscr.getmaxyx(),
            self.view,
            self.mode,
            self.selected,
            self.question_selected,
            self.question_qid,
            self.option_selected,
            self.question_scroll,

            self.graph_selected,
            self.message,
            stale,
            error,
            id(self.detail),
            id(self.preview),
            (self.caps_attempt or {}).get("id"),
            tuple(self.caps_checked),
            self.caps_cursor,
            len(stats.get("active") or []),
        )

    def _pump(self, stats: Mapping[str, Any]) -> bool:
        """Wait up to one tick for a key and act on it. False means quit."""
        try:
            key = self.stdscr.getch()
        except KeyboardInterrupt:  # ^C leaves the panel like `q` does
            return False
        if key == -1:  # the tick expired; nothing was pressed
            return True
        if key == curses.KEY_RESIZE:
            self._resize()
            return True
        return self._handle(key, stats)

    def loop(self) -> None:
        with contextlib.suppress(curses.error):  # a terminal with no visible cursor
            curses.curs_set(0)
        # 250ms: the animation tick.  Data still refreshes on its own thread every
        # `refresh` seconds; this only decides how often a spinner advances.
        self.stdscr.timeout(TICK_MS)
        self._init_colours()
        self.watcher.start()
        # First frame should already have ledger data: painting an empty
        # snapshot then filling it a tick later is a visible flash, and it is
        # how a `q` on stdin can quit before "fleet" ever hits the screen.
        self.watcher.wait_first(timeout=max(self.refresh * 4, 8.0))
        try:
            while True:
                stats, health, stale, error = self.watcher.snapshot()
                height, width = self.stdscr.getmaxyx()
                if self.view == "main" and preview_width(width, self.mode, stats):
                    self._refresh_preview(stats)
                key_now = self._key_of(stats, stale, error)
                if key_now == self._paint_key:
                    # Nothing the screen depends on has changed: advance the
                    # animation in place and go straight back to the keyboard.
                    self._animate()
                    if not self._pump(stats):
                        break
                    continue
                self._paint_key = key_now
                message = self.message
                if error and not message:
                    message = " " + _mark(clip(error, max(width - 4, 10)), "r")
                if self.view == "detail":
                    if self.detail is None:
                        screen = [pad(" " + _mark("loading…", "d"), width)] + [" " * width] * (height - 1)
                    else:
                        # §6a: the detail doc carries no claims of its own;
                        # overlay who this attempt is contending with from the
                        # snapshot the watcher just refreshed.
                        doc = self.detail
                        partners = (stats.get("contested") or {}).get(str(self.detail_for))
                        if partners:
                            doc = {**doc, "claims": partners}
                        screen = detail_screen(doc, width, height - 1)
                        screen = [pad(line, width) for line in screen][: height - 1]
                        screen += [" " * width] * (height - 1 - len(screen))
                        screen.append(pad(message or " " + _mark("Esc back · q main", "d"), width))
                elif self.view == "questions":
                    if not stats.get("questions"):
                        self.view = "main"
                        continue
                    screen = questions_list_screen(
                        stats, width, height - 1, selected=self.question_selected, tick=self._tick
                    )
                    hint = " ⏎ read · e eject · x pause · m say · t log · d detail · Esc back"
                    screen.append(pad(message or _mark(hint, "d"), width))
                elif self.view == "graph":
                    screen = graph_screen(stats, width, height - 1, selected=self.graph_selected, tick=self._tick)
                    hint = " ⏎ question/detail · e eject · x pause · m say · t log · a answer · g/Esc back"
                    screen.append(pad(message or _mark(hint, "d"), width))
                elif self.view == "question":
                    questions, index = self._question_index(stats)
                    if not questions:
                        self.view = "main"
                        continue
                    question = questions[index]
                    pod = self._question_pod(stats, question)
                    screen = question_screen(
                        question, stats, width, height - 1, pod=pod, index=index, total=len(questions),
                        selected=self.option_selected, scroll=self.question_scroll,
                    )
                    screen += [" " * width] * (height - 1 - len(screen))
                    hint = " ↑/↓ select · Enter submit · 1-9 pick · t type · PgUp/PgDn scroll · n/p question · Esc list"
                    screen.append(pad(message or _mark(hint, "d"), width))
                else:
                    screen = compose(
                        stats,
                        health,
                        width,
                        height,
                        selected=self.selected,
                        mode=self.mode,
                        refresh=self.refresh,
                        stale=stale,
                        message=message,
                        pools=self.pools,
                        tick=self._tick,
                        preview=self.preview,
                    )
                    if self.view == "help":
                        screen = overlay(screen, help_modal(width), width, height)
                    elif self.view == "caps":
                        attempt = self.caps_attempt or {}
                        modal = caps_modal(attempt, self.caps_checked, min(width - 6, 96), self.caps_cursor)
                        screen = overlay(screen, modal, width, height)
                    elif self.view == "transcript":
                        attempt = self.transcript_for or {}
                        modal = transcript_modal(attempt, width)
                        screen = overlay(screen, modal, width, height)
                self._paint(screen, self._shape(stats))
                if not self._pump(stats):
                    break
        finally:
            self.watcher.stop()
            self.pool.shutdown(wait=False)
            self._preview_pool.shutdown(wait=False, cancel_futures=True)


def pools_from_config() -> dict[str, int]:
    """KV pool sizes for the model plane; absent config just means no pool bars."""
    try:
        from fleet import config as config_module

        return dict(config_module.load().model_plane.kv_pool_tokens)
    except Exception:  # noqa: BLE001 - the panel runs on laptops with no config file
        return {}


def _tty_size() -> tuple[int, int] | None:
    """`(lines, columns)` from the terminal itself, or None when there is no tty.

    Deliberately *not* `shutil.get_terminal_size`, which prefers `$COLUMNS`/
    `$LINES` over the ioctl.
    """
    for stream in (sys.__stdout__, sys.__stderr__, sys.__stdin__):
        try:
            size = os.get_terminal_size(stream.fileno())  # type: ignore[union-attr]
        except (AttributeError, ValueError, OSError):
            continue
        if size.columns > 0 and size.lines > 0:
            return size.lines, size.columns
    return None


def use_utf8_locale() -> str:
    """ncurses counts *bytes* per cell unless the locale is UTF-8.

    Without this the box drawing advances the cursor three columns per glyph, the
    right-hand side of every line is dropped, and the previous frame shows through.
    """
    with contextlib.suppress(locale.Error):
        locale.setlocale(locale.LC_ALL, "")
    encoding = locale.getpreferredencoding(False)
    if encoding.lower().replace("-", "") == "utf8":
        return encoding
    for candidate in ("C.UTF-8", "en_US.UTF-8", "UTF-8"):
        try:
            locale.setlocale(locale.LC_ALL, candidate)
        except locale.Error:
            continue
        return locale.getpreferredencoding(False)
    return encoding


def run(client: FleetClient, *, refresh: float = 5.0, by: str = "unknown") -> None:
    """Start the curses panel against `client` (blocks until `q`).

    `use_utf8_locale()` must happen *before* `curses.wrapper` calls `initscr`:
    ncurses reads the locale once, at initialisation, and counts bytes per cell
    if it is not UTF-8.
    """
    use_utf8_locale()
    pools = pools_from_config()
    curses.wrapper(lambda stdscr: _App(stdscr, client, refresh, by, pools).loop())


def render_once(
    client: FleetClient, *, width: int = 214, height: int = 48, refresh: float = 5.0, mode: str = "auto"
) -> list[str]:
    """One composed screen with no curses — used by `--once`, screenshots and tests."""
    stats = client.status()
    health = client.healthz()
    return compose(stats, health, width, height, refresh=refresh, mode=mode, pools=pools_from_config())


__all__ = [
    "BULLETS",
    "FLAG",
    "FOOTER",
    "GUTTER",
    "MIN_COLS",
    "MIN_LINES",
    "SPINNER",
    "TICK_MS",
    "TILE_LIMIT",
    "TILE_WIDTHS",
    "TOOL_NAMES",
    "Layout",
    "Watcher",
    "STATE_ORDER",
    "active_pods",
    "admission_chip",
    "bands",
    "caps_modal",
    "compose",
    "detail_screen",
    "events_pane",
    "fleet_pane",
    "fmt_elapsed",
    "fmt_short",
    "fmt_tokens",
    "option_for",
    "attention_rows",
    "graph_screen",
    "pods_by_attempt",
    "question_lines",
    "visible_pods",
    "question_brief",
    "question_row",
    "question_screen",
    "question_title",
    "questions_list_screen",
    "footer_line",
    "header_line",
    "held_pane",
    "help_modal",
    "layout",
    "model_pane",
    "overlay",
    "pod_row",
    "pod_rows",
    "pods_body",
    "pods_pane",
    "questions_lines",
    "questions_pane",
    "render_once",
    "right_width",
    "screen_layout",
    "run",
    "split_right",
    "tile_grid",
    "too_small",
    "transcript_modal",
    "transcript_tail",
    "use_utf8_locale",
    "waiting_banner",
    "waiting_chip",
    "waiting_counts",
    "waiting_detail",
    "waiting_total",
]
