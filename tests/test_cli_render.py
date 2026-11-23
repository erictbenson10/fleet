"""Tests for ``fleet.cli.render``: width discipline, marker balance, shapes, and a golden screen.

The property-style tests draw random marked-up strings from a fixed seed, so a
failure is always reproducible.
"""

from __future__ import annotations

import ast
import importlib.util
import random
import re
import sys
from pathlib import Path

if importlib.util.find_spec("fleet") is None:  # not installed yet (WP1 owns pyproject/packaging)
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pytest  # noqa: E402

from fleet.cli.render import (  # noqa: E402
    ANSI,
    BLOCKS,
    COLOURS,
    DEFAULT_COLOUR,
    HEAT_BLOCKS,
    TILE_WIDTH,
    UNSAFE_GLYPHS,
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
    spark,
    strip,
    tile,
    to_ansi,
    to_curses_segments,
    vis,
)

SEED = 20260903
MARKER = re.compile(r"\{(?:/|[" + "".join(COLOURS) + r"])\}")
ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")
RENDER_PY = Path(__file__).resolve().parents[1] / "src" / "fleet" / "cli" / "render.py"


def assert_balanced(line: str) -> None:
    """Assert markers in ``line`` are balanced and never nest more than one level."""
    depth = 0
    for marker in MARKER.findall(line):
        depth += -1 if marker == "{/}" else 1
        assert depth in (0, 1), f"marker nesting {depth} in {line!r}"
    assert depth == 0, f"unbalanced markers in {line!r}"


def random_markup(rng: random.Random) -> str:
    """Build a well-formed marked-up string: plain runs interleaved with closed colour runs."""
    parts: list[str] = []
    for _ in range(rng.randrange(0, 6)):
        parts.append("".join(rng.choice("abcdef 0123456789") for _ in range(rng.randrange(0, 8))))
        if rng.random() < 0.6:
            key = rng.choice(list(COLOURS))
            body = "".join(rng.choice("xyz#.") for _ in range(rng.randrange(1, 6)))
            parts.append("{" + key + "}" + body + "{/}")
    return "".join(parts)


def random_series(rng: random.Random, n: int) -> list[float]:
    return [rng.uniform(0, 100) for _ in range(n)]


# --------------------------------------------------------------------------- markup


def test_vis_excludes_markers():
    assert vis("{g}ab{/}cd") == 4
    assert vis("") == 0
    assert vis("{r}{/}") == 0
    assert vis("plain") == 5


def test_strip_removes_only_markers():
    assert strip("{g}ab{/}cd{w}e{/}") == "abcde"
    assert strip("{z}not a marker{/}") == "{z}not a marker"


def test_vis_and_strip_agree_on_random_input():
    rng = random.Random(SEED)
    for _ in range(300):
        s = random_markup(rng)
        assert vis(s) == len(strip(s))


# --------------------------------------------------------------------------- pad / clip


def test_pad_is_exactly_the_requested_width():
    rng = random.Random(SEED + 1)
    for _ in range(400):
        s = random_markup(rng)
        w = rng.randrange(0, 40)
        out = pad(s, w)
        assert vis(out) == w, (s, w, out)
        assert_balanced(out)


def test_pad_is_idempotent():
    rng = random.Random(SEED + 2)
    for _ in range(200):
        s = random_markup(rng)
        w = rng.randrange(0, 30)
        assert pad(pad(s, w), w) == pad(s, w)


def test_clip_width_and_prefix():
    rng = random.Random(SEED + 3)
    for _ in range(400):
        s = random_markup(rng)
        w = rng.randrange(0, 40)
        out = clip(s, w)
        assert vis(out) == min(vis(s), w), (s, w, out)
        assert strip(out) == strip(s)[:w]
        assert_balanced(out)


def test_clip_never_splits_a_marker():
    rng = random.Random(SEED + 4)
    for _ in range(300):
        s = random_markup(rng)
        out = clip(s, rng.randrange(0, 20))
        remainder = MARKER.sub("", out)
        assert "{" not in remainder and "}" not in remainder, out


def test_clip_closes_a_colour_it_cut_open():
    assert clip("{g}abcd{/}", 2) == "{g}ab{/}"
    assert clip("ab{g}cd{/}", 2) == "ab"
    assert clip("{g}ab{/}cd", 4) == "{g}ab{/}cd"


def test_clip_drops_an_open_marker_with_no_surviving_text():
    assert clip("ab{g}", 5) == "ab"
    assert clip("{g}{/}", 5) == ""


# --------------------------------------------------------------------------- colour back ends


def test_curses_segments_cover_the_text_exactly():
    rng = random.Random(SEED + 5)
    for _ in range(300):
        s = random_markup(rng)
        segments = to_curses_segments(s)
        assert "".join(text for text, _ in segments) == strip(s)
        assert all(text for text, _ in segments)
        assert all(colour in set(COLOURS.values()) | {DEFAULT_COLOUR} for _, colour in segments)


def test_curses_segments_merge_adjacent_runs():
    assert to_curses_segments("ab{/}cd") == [("abcd", DEFAULT_COLOUR)]
    assert to_curses_segments("{g}a{/}{g}b{/}") == [("ab", "green")]
    assert to_curses_segments("{g}a{/}b{r}c{/}") == [("a", "green"), ("b", DEFAULT_COLOUR), ("c", "red")]


def test_to_ansi_carries_the_text_and_never_leaks():
    rng = random.Random(SEED + 6)
    for _ in range(300):
        s = random_markup(rng)
        out = to_ansi(s)
        assert ANSI_ESCAPE.sub("", out) == strip(s)
        # no leak: the string never ends mid-colour
        assert not out.endswith(tuple(v for k, v in ANSI.items() if k != DEFAULT_COLOUR))


def test_to_ansi_resets_after_a_colour():
    assert to_ansi("{g}ok{/}") == ANSI["green"] + "ok" + ANSI[DEFAULT_COLOUR]
    assert to_ansi("plain") == "plain"


# --------------------------------------------------------------------------- meters


def test_bar_width_and_balance():
    rng = random.Random(SEED + 7)
    for _ in range(300):
        w = rng.randrange(0, 30)
        out = bar(rng.uniform(-0.5, 1.5), w, rng.choice(list(COLOURS)))
        assert vis(out) == w
        assert_balanced(out)


def test_bar_clamps_and_fills():
    """Both halves of a meter are ``█``; only the colour changes (see UNSAFE_GLYPHS)."""
    assert strip(bar(2.0, 4)) == "████"
    assert strip(bar(-1.0, 4)) == "████"
    assert bar(0.5, 4, "b") == "{b}██{/}{i}██{/}"


def test_bar_rejects_unknown_colour():
    with pytest.raises(ValueError):
        bar(0.5, 4, "z")


def test_spark_length_matches_values():
    rng = random.Random(SEED + 8)
    for _ in range(200):
        values = random_series(rng, rng.randrange(1, 40))
        out = spark(values)
        assert vis(out) == len(values)
        assert_balanced(out)
        assert set(strip(out)) <= set(BLOCKS)


def test_spark_edge_cases():
    assert spark([]) == ""
    assert strip(spark([0, 0, 0])) == "▁▁▁"
    assert strip(spark([1, 8]))[-1] == "█"


def test_block_graph_shape_is_rows_by_width():
    rng = random.Random(SEED + 9)
    for _ in range(100):
        width = rng.randrange(1, 40)
        rows = rng.randrange(1, 5)
        out = block_graph(random_series(rng, rng.randrange(1, 60)), width, rows)
        assert len(out) == rows
        for line in out:
            assert vis(line) == width
            assert_balanced(line)


def test_block_graph_uses_blocks_not_braille():
    out = block_graph([1, 5, 9, 3], 4, 3, "b")
    for ch in strip("".join(out)):
        assert not (0x2800 <= ord(ch) <= 0x28FF), f"braille {ch!r} in block graph"
        assert ch in BLOCKS + " "


def test_block_graph_right_aligns_a_short_series():
    out = block_graph([9], 4, 1)
    assert strip(out[0]) == "   █"
    assert block_graph([1, 2], 5, 0) == []


def test_heat_length_and_zero_marker():
    rng = random.Random(SEED + 10)
    for _ in range(200):
        values = [0 if rng.random() < 0.3 else rng.uniform(0.1, 50) for _ in range(rng.randrange(1, 30))]
        out = heat(values, "r")
        assert vis(out) == len(values)
        assert_balanced(out)
        assert set(strip(out)) <= set(HEAT_BLOCKS + "·")


def test_heat_marks_zero_faint_and_does_not_nest():
    out = heat([0, 4], "g")
    assert out == "{i}·{/}{g}█{/}"
    assert heat([]) == ""


def test_funnel_is_exactly_the_requested_width():
    rng = random.Random(SEED + 11)
    stages = [("queued", 31), ("pr", 22), ("approved", 14), ("merged", 12)]
    for _ in range(100):
        w = rng.randrange(0, 120)
        out = funnel(stages, w)
        assert vis(out) == w
        assert_balanced(out)
    assert vis(funnel([], 20)) == 20


# --------------------------------------------------------------------------- composition


def test_frame_has_exactly_h_lines_of_width_w():
    rng = random.Random(SEED + 12)
    for _ in range(200):
        w = rng.randrange(2, 60)
        h = rng.randrange(2, 12)
        lines = [random_markup(rng) for _ in range(rng.randrange(0, 14))]
        title = "" if rng.random() < 0.3 else "pane"
        out = frame(title, lines, w, h)
        assert len(out) == h
        for line in out:
            assert vis(line) == w, (w, h, line)
            assert_balanced(line)


def test_frame_borders_and_title():
    out = frame("fleet", ["{w}hi{/}"], 20, 4)
    assert out[0] == "┌─ {d}fleet{/} ──────────┐"
    assert out[-1] == "└" + "─" * 18 + "┘"
    assert out[1] == "│{w}hi{/}                │"
    assert frame("", ["x"], 10, 3)[0] == "┌" + "─" * 8 + "┐"


def test_frame_clips_a_title_that_does_not_fit():
    out = frame("a very long pane title", [], 12, 3)
    assert vis(out[0]) == 12
    assert frame("title", [], 5, 3)[0] == "┌───┐"


def test_frame_rejects_degenerate_sizes():
    with pytest.raises(ValueError):
        frame("x", [], 1, 3)
    with pytest.raises(ValueError):
        frame("x", [], 10, 1)


def test_beside_width_is_the_sum_of_column_widths():
    rng = random.Random(SEED + 13)
    for _ in range(100):
        widths = [rng.randrange(4, 20) for _ in range(rng.randrange(1, 4))]
        heights = [rng.randrange(1, 8) for _ in widths]
        columns = [[pad(random_markup(rng), w) for _ in range(h)] for w, h in zip(widths, heights, strict=True)]
        out = beside(*columns)
        assert len(out) == max(heights)
        for line in out:
            assert vis(line) == sum(widths)
            assert_balanced(line)


def test_beside_pads_short_columns():
    out = beside(["ab", "cd"], ["xyz"])
    assert out == ["abxyz", "cd   "]
    assert beside() == []


# --------------------------------------------------------------------------- pod tile


def make_pod(**kwargs) -> Pod:
    base = dict(
        run="7f3a",
        ref="#1349",
        workflow="bugfix",
        stage="fix·a2",
        state="running",
        model="qwen3.8",
        harness="dsh",
        caps="r b pr c",
        elapsed_min=18,
        deadline_min=30,
        tokens_used_m=1.31,
        tokens_cap_m=2.0,
        activity=[1, 4, 2, 9, 3],
        last_event="git.diff 12s",
    )
    base.update(kwargs)
    return Pod(**base)


def test_tile_is_seven_lines_of_fixed_width():
    out = tile(make_pod())
    assert len(out) == 7
    for line in out:
        assert vis(line) == TILE_WIDTH
        assert_balanced(line)


def test_tile_honours_an_explicit_width_and_all_states():
    for state in ("running", "queued", "needs_answer", "parked", "unknown-state"):
        out = tile(make_pod(state=state, deadline_min=0, tokens_cap_m=0), width=48)
        assert len(out) == 7
        assert all(vis(line) == 48 for line in out)


def test_tile_shows_identity_state_and_failure():
    body = "\n".join(strip(line) for line in tile(make_pod(failure="infra")))
    assert "7f3a" in body and "#1349" in body and "running" in body
    assert "fail:infra" in body
    assert "18m/30m" in body and "1.31M/2.0M" in body
    assert "git.diff 12s" in body


def test_row_ref_owns_the_sigil_for_both_kinds_of_run():
    """One owner of the `#`. `row_ref` is it, so nothing downstream may add one."""
    assert row_ref({"issue": 1420}) == "#1420"
    assert row_ref({"issue": 1420, "ref": "#1420"}) == "#1420"
    assert row_ref({"issue": None, "ref": "document:sha256:abcd1234…"}) == "document:sha256:abcd1234…"
    assert row_ref({"issue": None}) == "?"
    assert row_ref({"issue": None}, default="") == ""


def test_a_tile_never_doubles_the_sigil():
    """The regression: `Pod.issue` was the bare number and `tile` added the `#`.
    When the producer started passing `row_ref`'s answer instead, every bugfix
    tile in `fleet watch` rendered `##1420` — an existing screen broken by a new
    feature nothing on that screen uses."""
    issue_tile = "\n".join(strip(line) for line in tile(make_pod(ref=row_ref({"issue": 1420}))))
    assert "#1420" in issue_tile and "##" not in issue_tile

    subject = row_ref({"issue": None, "ref": "document:sha256:abcd1234"})
    subject_tile = "\n".join(strip(line) for line in tile(make_pod(ref=subject)))
    assert "document:sha256:abcd1234" in subject_tile and "#" not in subject_tile


# --------------------------------------------------------------------------- hygiene + golden


def test_render_has_no_third_party_imports():
    tree = ast.parse(RENDER_PY.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            modules.add(node.module.split(".")[0])
    assert modules <= sys.stdlib_module_names, modules - sys.stdlib_module_names


GOLDEN = """\
 {w}fleet{/} · 2 active   {d}14:02{/}
┌─ {d}fleet{/} ────────────────┐┌─ {d}held{/} ─────────┐
│ {w}2{/} active · {a}1{/} held      ││ {a}#1381{/} 2d       │
│ tok {b}█████{/}{i}█████{/}         ││ {r}parked{/} c4d8    │
│ act {g}▂▅▄█{/}               ││                │
│                        ││                │
└────────────────────────┘└────────────────┘"""


def demo_screen() -> list[str]:
    """Compose the small screen used by the golden test."""
    left = frame(
        "fleet",
        [
            " {w}2{/} active · {a}1{/} held",
            " tok " + bar(0.5, 10, "b"),
            " act " + spark([1, 3, 2, 5], "g"),
        ],
        26,
        6,
    )
    right = frame("held", [" {a}#1381{/} 2d", " {r}parked{/} c4d8"], 18, 6)
    return [pad(" {w}fleet{/} · 2 active   {d}14:02{/}", 44), *beside(left, right)]


def test_golden_screen():
    """A composed screen renders byte-for-byte as checked in (trailing padding compared by width)."""
    screen = demo_screen()
    assert all(vis(line) == 44 for line in screen)
    assert "\n".join(line.rstrip() for line in screen) == GOLDEN


# ------------------------------------------------------------------ glyph safety


def _all_render_output() -> str:
    """Every primitive exercised once, so one scan covers the whole module."""
    pod = Pod(
        run="e153",
        ref="#1209",
        workflow="bugfix",
        stage="a1",
        state="needs_answer",
        model="Qwen3.8-27B-FP8",
        harness="dsh",
        caps="6",
        elapsed_min=15.9,
        deadline_min=30,
        tokens_used_m=0.42,
        tokens_cap_m=2.0,
        activity=[1, 4, 0, 9, 2],
        last_event="Asked Q41",
        failure="infra",
    )
    parts = [
        bar(0.0, 12),
        bar(0.5, 12, "b"),
        bar(1.0, 12, "a"),
        spark([0, 3, 9, 1]),
        "\n".join(block_graph([0, 4, 9, 2, 7], 20, 3, "b")),
        heat([0, 1, 5, 20, 0], "g"),
        heat([0, 0, 0], "r"),
        funnel([("queued", 6), ("pr", 2), ("approved", 0), ("merged", 2)], 60),
        "\n".join(frame("pane", ["body"], 30, 5, border_colour="r")),
        "\n".join(tile(pod, 70)),
        "\n".join(tile(pod, 50)),
    ]
    return strip("\n".join(parts))


def test_no_shade_blocks_anywhere_in_the_output():
    """U+2591..U+2593 render as a double-width box in fonts that lack them (see module docstring)."""
    output = _all_render_output()
    for ch in UNSAFE_GLYPHS:
        assert ch not in output, f"{ch!r} (U+{ord(ch):04X}) is not safe in every terminal font"
    assert not any(0x2591 <= ord(ch) <= 0x2593 for ch in output)


def test_render_source_never_mentions_a_shade_block():
    """A future edit cannot reintroduce one without also editing this constant."""
    source = RENDER_PY.read_text(encoding="utf-8")
    body = source.replace('UNSAFE_GLYPHS = "░▒▓"', "").replace("blocks ``░▒▓`` (U+2591..U+2593)", "")
    assert not any(ch in body for ch in UNSAFE_GLYPHS), "a shade block crept back into render.py"


def test_heat_ramp_is_block_elements():
    assert HEAT_BLOCKS == "▁▃▅█"
    assert all(0x2581 <= ord(ch) <= 0x2588 for ch in HEAT_BLOCKS)


def test_frame_border_colour_tints_the_rules_only():
    plain = frame("q", ["x"], 20, 4)
    red = frame("q", ["x"], 20, 4, title_colour="r", border_colour="r")
    assert [vis(line) for line in red] == [vis(line) for line in plain]
    assert strip("\n".join(red)) == strip("\n".join(plain))
    assert red[0].startswith("{r}┌─ {/}")
    assert red[-1] == "{r}└" + "─" * 18 + "┘{/}"
    for line in red:
        assert_balanced(line)
