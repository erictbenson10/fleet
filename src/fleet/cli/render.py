"""Pure rendering primitives for ``fleet status`` and ``fleet watch``.

Every function here is a pure function of its arguments: no curses, no terminal
queries, no I/O, no third-party imports.  The TUI composes screens out of these
and paints the result; ``fleet status`` prints the same strings with ANSI.

Colour markup
-------------
Strings carry zero-width markers ``{r} {a} {g} {d} {w} {b} {i}`` (red, amber,
green, dim, white, blue, faint) plus three attention markers ``{n} {m} {s}``
(alert chip bright, alert chip dim, spinner), closed by ``{/}``.  Markers take
no columns, so layout can be computed on the marked-up string directly with
:func:`vis`.  Anything else in braces is ordinary text.

The two ``alert`` colours are reverse video: they exist so that "a human must
act on this" is a *shape* on the screen, not a hue a colour-blind reader has to
discriminate.  A caller alternates ``{n}``/``{m}`` on a timer to pulse a chip.
The ``spin`` colour marks the one cell a braille spinner lives in, so a curses
back end can find and repaint just that cell.

Two invariants hold across this module and are covered by tests:

* **Width discipline** -- every line a function returns for a requested width
  ``w`` satisfies ``vis(line) == w``.
* **Marker balance** -- markers never nest.  Each open marker is closed before
  another opens, so every returned line has as many opens as closes.

Widths count characters: one column per character.  Combining marks are counted
as one column rather than zero (accepted simplification; the fleet screens use
ASCII, box drawing and block elements only).

Glyph safety
------------
Only glyphs that ship in the same font coverage as ``█`` are used.  The shade
blocks ``░▒▓`` (U+2591..U+2593) are **banned**: many terminal fonts (Ghostty
with a programming font, for one) have no glyph for them, fall back to a
different font, and render a *double-width* box.  ncurses then believes the
cursor is N columns left of where the terminal put it, and every later run on
that row lands at the wrong column — which is what shredded the borders and
overlapped the pod titles in the first release.  :data:`UNSAFE_GLYPHS` names
them and a test asserts they never appear in any output.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any


def row_ref(row: Mapping[str, Any] | None, *, default: str = "?") -> str:
    """How one ledger row names its target, for every surface that prints it.

    `#1420` for an issue-keyed run and `document:sha256:abcd1234…` for a
    subject-keyed one (#222). The store puts the answer on the row as `ref`;
    this falls back to the issue number for a row that predates it, so a panel
    reading an older projection still prints something true.
    """
    data = row or {}
    ref = str(data.get("ref") or "").strip()
    if ref:
        return ref
    issue = data.get("issue")
    return f"#{issue}" if issue is not None else default


__all__ = [
    "ANSI",
    "BLOCKS",
    "COLOURS",
    "DEFAULT_COLOUR",
    "HEAT_BLOCKS",
    "STATE_COLOURS",
    "TILE_WIDTH",
    "UNSAFE_GLYPHS",
    "Pod",
    "bar",
    "beside",
    "block_graph",
    "clip",
    "frame",
    "funnel",
    "heat",
    "pad",
    "row_ref",
    "spark",
    "strip",
    "tile",
    "to_ansi",
    "to_curses_segments",
    "vis",
]

#: marker key -> colour name used by the curses/ANSI back ends
COLOURS: dict[str, str] = {
    "r": "red",
    "a": "amber",
    "g": "green",
    "d": "dim",
    "w": "white",
    "b": "blue",
    "i": "faint",
    "n": "alert",
    "m": "alert_dim",
    "s": "spin",
    "c": "selection",
}

#: colour name for text outside any marker
DEFAULT_COLOUR = "default"

#: colour name -> ANSI SGR prefix (``default`` resets)
ANSI: dict[str, str] = {
    "red": "\x1b[31m",
    "amber": "\x1b[33m",
    "green": "\x1b[32m",
    "dim": "\x1b[2m",
    "white": "\x1b[97m",
    "blue": "\x1b[94m",
    "faint": "\x1b[2;90m",
    "alert": "\x1b[1;7;31m",
    "alert_dim": "\x1b[2;7;31m",
    "spin": "\x1b[1;32m",
    "selection": "\x1b[1;7;36m",
    DEFAULT_COLOUR: "\x1b[0m",
}

#: sparkline / block-graph ramp, one eighth per step
BLOCKS = "▁▂▃▄▅▆▇█"
#: heat ramp for non-zero buckets — block elements, one per density step
HEAT_BLOCKS = "▁▃▅█"
#: glyphs no fleet screen may emit; see "Glyph safety" above
UNSAFE_GLYPHS = "░▒▓"
_FULL = "█"
#: the unfilled half of a meter: the same block in the faint colour, never a shade
_EMPTY = "█"
_ZERO = "·"

#: attempt state -> marker key, used by :func:`tile`
STATE_COLOURS: dict[str, str] = {
    "running": "g",
    "merged": "g",
    "done": "g",
    "queued": "d",
    "ci_wait": "d",
    "review": "d",
    "declined": "d",
    "needs_answer": "a",
    "held": "a",
    "paused": "a",
    "parked": "r",
    "failed": "r",
}

#: default width of a pod tile (three tiles across a 214-column screen)
TILE_WIDTH = 70
_TILE_BAR = 24
_TILE_ACT = 28

_KEYS = "".join(COLOURS)
_MARKER = re.compile(r"\{(/|[" + _KEYS + r"])\}")
_SPLIT = re.compile(r"(\{(?:/|[" + _KEYS + r"])\})")


def strip(s: str) -> str:
    """Return ``s`` with every colour marker removed."""
    return _MARKER.sub("", s)


def vis(s: str) -> int:
    """Return the visible width of ``s`` in terminal columns (markers excluded)."""
    return len(strip(s))


def clip(s: str, w: int) -> str:
    """Truncate ``s`` to at most ``w`` visible columns without splitting a marker.

    A colour left open by the truncation is closed, so the result never leaks
    colour into whatever follows, and an open marker with no surviving text is
    dropped rather than emitted empty.
    """
    w = max(w, 0)
    out: list[str] = []
    n = 0
    pending: str | None = None
    is_open = False
    for tok in _SPLIT.split(s):
        if not tok:
            continue
        if _MARKER.fullmatch(tok):
            if n >= w:
                continue  # past the cut: emit nothing, leave the emitted state alone
            if tok == "{/}":
                if pending is not None:
                    pending = None
                elif is_open:
                    out.append("{/}")
                    is_open = False
            else:
                if is_open:  # defensive: markers are not supposed to nest
                    out.append("{/}")
                    is_open = False
                pending = tok
            continue
        take = tok[: w - n] if n < w else ""
        if take:
            if pending is not None:
                out.append(pending)
                pending = None
                is_open = True
            out.append(take)
            n += len(take)
    if is_open:
        out.append("{/}")
    return "".join(out)


def pad(s: str, w: int) -> str:
    """Return ``s`` as exactly ``w`` visible columns, clipping or right-padding it."""
    w = max(w, 0)
    clipped = clip(s, w)
    return clipped + " " * (w - vis(clipped))


def to_curses_segments(s: str) -> list[tuple[str, str]]:
    """Split ``s`` into ``(text, colour_name)`` runs for a curses back end.

    Text outside any marker carries :data:`DEFAULT_COLOUR`.  Adjacent runs of the
    same colour are merged and empty runs dropped, so segments can be written
    straight to a window with one attribute change per segment.
    """
    segments: list[tuple[str, str]] = []
    colour = DEFAULT_COLOUR
    for tok in _SPLIT.split(s):
        if not tok:
            continue
        if _MARKER.fullmatch(tok):
            colour = DEFAULT_COLOUR if tok == "{/}" else COLOURS[tok[1]]
            continue
        if segments and segments[-1][1] == colour:
            segments[-1] = (segments[-1][0] + tok, colour)
        else:
            segments.append((tok, colour))
    return segments


def to_ansi(s: str) -> str:
    """Render ``s`` with ANSI SGR escapes, always ending back at the default colour."""
    out: list[str] = []
    previous = DEFAULT_COLOUR
    for text, colour in to_curses_segments(s):
        if colour != previous:
            out.append(ANSI[colour])
            previous = colour
        out.append(text)
    if previous != DEFAULT_COLOUR:
        out.append(ANSI[DEFAULT_COLOUR])
    return "".join(out)


def _key(colour: str) -> str:
    if colour not in COLOURS:
        raise ValueError(f"unknown colour marker {colour!r}; expected one of {sorted(COLOURS)}")
    return colour


def _wrap(text: str, colour: str) -> str:
    return "{" + colour + "}" + text + "{/}" if text else ""


def _scale(values: Iterable[float]) -> float:
    top = max(values, default=0.0)
    return top if top > 0 else 1.0


def bar(frac: float, w: int, colour: str = "g") -> str:
    """Return a ``w``-column meter: filled blocks in ``colour``, the remainder faint.

    Both halves are ``█``; only the colour differs.  A shade block would be the
    obvious choice and is exactly what :data:`UNSAFE_GLYPHS` forbids.
    """
    _key(colour)
    w = max(w, 0)
    frac = min(max(frac, 0.0), 1.0)
    n = min(max(int(round(frac * w)), 0), w)
    return _wrap(_FULL * n, colour) + _wrap(_EMPTY * (w - n), "i")


def spark(values: Sequence[float], colour: str = "g") -> str:
    """Return a one-line sparkline, one block per value, scaled to the maximum."""
    _key(colour)
    if not values:
        return ""
    top = _scale(values)
    return _wrap("".join(BLOCKS[min(7, int(max(v, 0.0) / top * 7.99))] for v in values), colour)


def block_graph(values: Sequence[float], width: int, rows: int, colour: str = "g") -> list[str]:
    """Return a ``rows``-high, ``width``-wide block-element area graph of ``values``.

    Each row is one band of the range: a value fills whole blocks in the bands
    below it and a partial block in its own band.  The last ``width`` values are
    used, and a short series is right-aligned by padding with zeros on the left.
    """
    _key(colour)
    width = max(width, 0)
    rows = max(rows, 0)
    if rows == 0:
        return []
    if width == 0:
        return [""] * rows
    tail = [max(v, 0.0) for v in list(values)[-width:]]
    xs = [0.0] * (width - len(tail)) + tail
    top = _scale(xs)
    levels = [int(round(v / top * rows * 8)) for v in xs]
    out: list[str] = []
    for r in range(rows):
        floor = (rows - 1 - r) * 8
        cells = (level - floor for level in levels)
        line = "".join(_FULL if d >= 8 else (BLOCKS[d - 1] if d > 0 else " ") for d in cells)
        out.append(_wrap(line, colour))
    return out


def heat(values: Sequence[float], colour: str = "g") -> str:
    """Return a density strip: one ``HEAT_BLOCKS`` cell per bucket, faint ``.`` for zero."""
    _key(colour)
    if not values:
        return ""
    top = _scale(values)
    cells = [(HEAT_BLOCKS[min(3, int(v / top * 3.99))], colour) if v > 0 else (_ZERO, "i") for v in values]
    out: list[str] = []
    run, run_colour = "", cells[0][1]
    for ch, c in cells:
        if c == run_colour:
            run += ch
        else:
            out.append(_wrap(run, run_colour))
            run, run_colour = ch, c
    out.append(_wrap(run, run_colour))
    return "".join(out)


def funnel(pairs: Sequence[tuple[str, float]], width: int) -> str:
    """Return one ``width``-column line of ``label count bar`` stages, bars scaled to the largest count."""
    width = max(width, 0)
    if not pairs or width == 0:
        return " " * width
    top = _scale([count for _, count in pairs])
    base, extra = divmod(width, len(pairs))
    out: list[str] = []
    for i, (label, count) in enumerate(pairs):
        seg_w = base + (1 if i < extra else 0)
        head = f"{label} " + _wrap(f"{count:g}", "w") + " "
        bar_w = max(seg_w - vis(head) - 2, 0)
        out.append(pad(head + bar(count / top, bar_w, "g"), seg_w))
    return "".join(out)


def frame(
    title: str,
    lines: Sequence[str],
    w: int,
    h: int,
    title_colour: str = "d",
    border_colour: str | None = None,
) -> list[str]:
    """Return a box-drawing frame: exactly ``h`` lines of exactly ``w`` visible columns.

    ``lines`` are clipped and padded to the interior width, extra lines are
    dropped and short content is padded with blank rows.  An empty ``title``
    (or a frame too narrow to hold one) gives a plain top border.

    ``border_colour`` tints the box rules themselves — the panel uses it to draw
    the questions pane in red while a question is open, so "someone is blocked
    on you" is visible from across the room without reading a word.
    """
    _key(title_colour)
    if border_colour is not None:
        _key(border_colour)
    if w < 2 or h < 2:
        raise ValueError(f"frame needs w>=2 and h>=2, got w={w} h={h}")

    def rule(text: str) -> str:
        return _wrap(text, border_colour) if border_colour else text

    inner = w - 2
    if title and w - 5 > 0:
        shown = clip(title, w - 5)
        top = rule("┌─ ") + _wrap(shown, title_colour) + rule(" " + "─" * (w - vis(shown) - 5) + "┐")
    else:
        top = rule("┌" + "─" * inner + "┐")
    side = rule("│")
    body = [side + pad(line, inner) + side for line in list(lines)[: h - 2]]
    body += [side + " " * inner + side] * (h - 2 - len(body))
    return [top, *body, rule("└" + "─" * inner + "┘")]


def beside(*columns: Sequence[str]) -> list[str]:
    """Compose blocks of lines side by side, padding short columns with blank lines.

    Each column is padded to its own widest line, so the result is
    ``sum(column widths)`` columns wide and ``max(column heights)`` lines tall.
    """
    blocks = [list(c) for c in columns if c]
    if not blocks:
        return []
    widths = [max(vis(line) for line in block) for block in blocks]
    height = max(len(block) for block in blocks)
    out: list[str] = []
    for i in range(height):
        out.append("".join(pad(b[i], w) if i < len(b) else " " * w for b, w in zip(blocks, widths, strict=True)))
    return out


@dataclass(frozen=True)
class Pod:
    """One non-terminal attempt, as shown in the ``pods`` pane of ``fleet watch``."""

    run: str
    #: How the run names its target, **sigil included** — `#1420`, or
    #: `document:sha256:abcd1234…` for a subject-keyed run (#222). Built by
    #: `row_ref`, which owns the `#`; this field used to be the bare number and
    #: `tile` added the `#` itself, so when the producer started passing a ref
    #: every bugfix tile in `fleet watch` rendered `##1420`. One owner of the
    #: sigil, and the name says which value this is.
    ref: str
    workflow: str
    stage: str
    state: str
    model: str
    harness: str
    caps: str = ""
    elapsed_min: float = 0.0
    deadline_min: float = 0.0
    tokens_used_m: float = 0.0
    tokens_cap_m: float = 0.0
    activity: Sequence[float] = ()
    last_event: str = ""
    failure: str | None = None


def tile(pod: Pod, width: int = TILE_WIDTH) -> list[str]:
    """Return a framed 7-line pod tile of exactly ``width`` columns.

    The rows are: identity (run, issue, workflow, stage, state), model and caps,
    wall clock against the deadline, tokens against the cap, and a tool-call
    sparkline with the last event.
    """
    head = (
        " "
        + _wrap(pod.run, "w")
        + " "
        # Verbatim: `pod.ref` already carries its sigil (`#1420`), and a
        # subject-keyed run's ref is not a number to put a `#` in front of.
        + _wrap(pod.ref, "d")
        + f" {pod.workflow} · {pod.stage}   "
        + _wrap(pod.state, STATE_COLOURS.get(pod.state, "d"))
    )

    second = f" {pod.model} · {pod.harness}"
    if pod.caps:
        second += f"   caps {pod.caps}"
    if pod.failure:
        second += "   " + _wrap(f"fail:{pod.failure}", "a")

    if pod.deadline_min > 0:
        frac = min(1.0, pod.elapsed_min / pod.deadline_min)
        wall = " wall  " + bar(frac, _TILE_BAR, "g" if frac < 0.8 else "a")
        wall += f" {pod.elapsed_min:g}m/{pod.deadline_min:g}m"
    else:
        wall = " wall  " + bar(0.0, _TILE_BAR, "d") + " —"

    tok_frac = pod.tokens_used_m / pod.tokens_cap_m if pod.tokens_cap_m > 0 else 0.0
    tok = " tok   " + bar(tok_frac, _TILE_BAR, "b") + f" {pod.tokens_used_m:.2f}M/{pod.tokens_cap_m:.1f}M"

    act = " act   " + spark(list(pod.activity)[-_TILE_ACT:], "g" if pod.state == "running" else "d")
    if pod.last_event:
        act += "  " + _wrap(pod.last_event, "d")

    return frame("", [head, second, wall, tok, act], width, 7)
