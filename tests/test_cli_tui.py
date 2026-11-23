"""WP4: the `fleet watch` panes, rendered to strings and measured.

The curses layer is deliberately thin — it paints what these pure functions
return — so the panes are tested the way `cli/render.py` is: exact widths, no
marker leaks, and the labels a human looks for actually present.  Every pane is
fed the demo scene, so "renders" here means "renders real ledger data".
"""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime

import pytest

from fleet.cli import demo, tui
from fleet.cli.client import PgClient
from fleet.cli.render import COLOURS, strip, vis
from fleet.model import FailureClass, State

SIZES = ((100, 24), (140, 36), (214, 48))


@pytest.fixture
async def stats(store):
    await demo.seed(store)
    return await store.stats_for_watch(events=200)


@pytest.fixture
def health():
    return {"ok": True, "daemon": "up", "tick_age_s": 3}


def _despin(line):
    """``line`` with the spinner frame and the chip pulse normalised away."""
    plain = strip(line)
    for glyph in tui.SPINNER:
        plain = plain.replace(glyph, "*")
    return plain


def assert_block(lines, width, name=""):
    for i, line in enumerate(lines):
        assert vis(line) == width, f"{name} line {i} is {vis(line)} wide, expected {width}: {strip(line)!r}"
        opens = len(re.findall(r"\{[" + "".join(COLOURS) + r"]\}", line))
        assert line.count("{/}") == opens, f"{name} line {i} leaks a colour"


# --------------------------------------------------------------------- format


def test_format_helpers():
    assert tui.fmt_tokens(135_600) == "135.6k"
    assert tui.fmt_tokens(1_310_000) == "1.31M"
    assert tui.fmt_tokens(0) == "0"
    assert tui.fmt_elapsed(743) == "12m 23s"
    assert tui.fmt_elapsed(4000) == "1h 06m"
    assert tui.fmt_elapsed(None) == "—"
    assert tui.fmt_short(420) == "7m"
    assert tui.fmt_short(11_520) == "3h12"
    assert tui.fmt_short(200_000) == "2d"
    assert tui.fmt_short(-1) == "expired"


def test_parse_ts_is_total():
    assert tui.parse_ts(None) is None
    assert tui.parse_ts("not a date") is None
    assert tui.parse_ts(datetime(2026, 9, 3)).tzinfo is UTC


# ---------------------------------------------------------------------- panes


async def test_header_line_reports_the_daemon_and_the_counts(stats, health):
    for width, _ in SIZES:
        line = tui.header_line(stats, health, width)
        assert vis(line) == width
        assert "fleet" in strip(line) and "up" in strip(line)
    text = strip(tui.header_line(stats, health, 214))
    assert "1 running" in text and "1 held" in text and "0 parked" in text
    down = strip(tui.header_line(stats, {"daemon": "down"}, 214))
    assert "down" in down


async def test_header_shows_the_pause_switch(stats, health):
    line = strip(tui.header_line({**stats, "paused": True}, health, 214))
    assert "PAUSED" in line and "DRAINING" not in line
    draining = strip(tui.header_line({**stats, "paused": True, "draining": True}, health, 214))
    assert "PAUSED · DRAINING" in draining


async def test_header_shows_draining_when_only_the_fleet_is_draining(stats, health):
    """A daemon drain (SIGTERM) sets `draining` without `paused`; the header must still say so."""
    line = strip(tui.header_line({**stats, "draining": True}, health, 214))
    assert "DRAINING" in line and "PAUSED" not in line


async def test_header_chips_the_admission_stall(stats, health):
    """#176 — queued > 0 and fully withheld for > 2 ticks is a red chip in the header."""
    stalled = {
        **stats,
        "admission": {
            "ts": "2026-09-06T17:40:00+00:00",
            "withheld": 27,
            "reason": "disk 83% over limit 80%",
            "reasons": {"disk 83% over limit 80%": 27},
            "streak": 3,
        },
    }
    text = strip(tui.header_line(stalled, health, 214))
    assert "⛔ nothing admitted: disk 83% over limit 80%" in text

    # A fresh withhold (streak <= 2) is not yet a stall.
    fresh = {**stalled, "admission": {**stalled["admission"], "streak": 2}}
    assert "nothing admitted" not in strip(tui.header_line(fresh, health, 214))

    # An empty queue is not a stall either.
    idle = {**stalled, "work": {**stalled["work"], "queued": 0}}
    assert "nothing admitted" not in strip(tui.header_line(idle, health, 214))


async def test_fleet_pane(stats):
    for width, height in SIZES:
        lines = tui.fleet_pane(stats, width - 40, max(height // 2, 8))
        assert_block(lines, width - 40, "fleet")
    text = "\n".join(strip(x) for x in tui.fleet_pane(stats, 132, 10))
    assert "fleet" in text and "queued" in text and "merged" in text
    assert "tokens/min" in text and "fail infra" in text and "24h" in text


async def test_model_pane_uses_leases_not_ssh(stats):
    lines = tui.model_pane(stats, 80, 10, {"Qwen3.8-27B-FP8": 3_160_000})
    assert_block(lines, 80, "model")
    text = "\n".join(strip(x) for x in lines)
    assert "Qwen3.8-27B-FP8" in text and "KV" in text and "seq" in text
    assert "room" in text and "budget" in text
    assert "GPU" not in text, "GPU utilisation is explicitly out of scope in v1"


async def test_model_pane_without_a_declared_pool(stats):
    text = "\n".join(strip(x) for x in tui.model_pane(stats, 80, 10))
    assert "M/—" in text


async def test_pod_row_shape(stats):
    rows = tui.pod_rows(stats, 120)
    assert len(rows) == 5
    assert_block(rows, 120, "rows")
    running = next(strip(r) for r in rows if "dead-package-report-button" in r)
    assert re.match(r"^ ● dead-package-report-button\s+\S.*\s+\d+m \d\ds · ↓ 1\.31M$", running), running
    assert any(strip(r).startswith(" ◌") for r in rows), "needs_answer has its own bullet"
    assert any(strip(r).startswith(" ○") for r in rows), "queued has its own bullet"


async def test_pod_rows_marks_the_selection(stats):
    rows = tui.pod_rows(stats, 120, selected=1)
    assert strip(rows[1]).startswith(">")
    assert strip(rows[0]).startswith(" ")


async def test_pods_are_ordered_by_what_needs_attention(stats):
    states = [p["state"] for p in tui.active_pods(stats)]
    assert states[0] == "needs_answer"
    assert states[-1] == "queued"
    assert states.index("running") < states.index("ci_wait")


def test_pod_rows_with_no_pods():
    rows = tui.pod_rows({"active": []}, 100)
    assert len(rows) == 1 and "no active pods" in strip(rows[0])


async def test_pods_pane_tiles_then_rows(stats):
    tiles = tui.pods_pane(stats, 214, 20, mode="tiles")
    assert_block(tiles, 214, "tiles")
    text = "\n".join(strip(line) for line in tiles)
    assert "wall" in text and "tok" in text and "act" in text

    rows = tui.pods_pane(stats, 214, 20, mode="rows")
    assert_block(rows, 214, "rows")
    assert "wall" not in "\n".join(strip(line) for line in rows)

    crowded = {**stats, "active": list(stats["active"]) * 2}  # 10 pods > TILE_LIMIT
    auto = tui.pods_pane(crowded, 214, 20, mode="auto")
    assert "wall" not in "\n".join(strip(line) for line in auto)


async def test_pods_pane_falls_back_to_rows_in_a_narrow_terminal(stats):
    narrow = tui.pods_pane(stats, 100, 20, mode="tiles")
    assert_block(narrow, 100, "narrow")
    assert "wall" not in "\n".join(strip(line) for line in narrow)


def monotonic_clock(lines, *, newest_first: bool = False) -> list[int]:
    """Seconds-of-day from `HH:MM:SS` stamps, unwrapped across one midnight.

    The panes render a time with no date, so a run that straddles midnight
    shows `23:54:15` then `00:00:15` — forward in time, but not in string
    order. Comparing the raw strings made these tests fail every night between
    midnight and whenever the oldest fixture event aged out. Unwrapping at most
    one day boundary asserts the real property: the sequence never reverses.
    """
    stamps = [m.group(0) for line in lines if (m := re.search(r"\d\d:\d\d:\d\d", strip(line)))]
    seconds, wraps = [], 0
    for index, stamp in enumerate(stamps):
        h, m_, s_ = (int(part) for part in stamp.split(":"))
        value = h * 3600 + m_ * 60 + s_ - (86_400 if newest_first else 0)
        if index:
            behind = value + wraps * 86_400 > seconds[-1] if newest_first else value + wraps * 86_400 < seconds[-1]
            if behind:
                wraps += 1 if not newest_first else -1
        seconds.append(value + wraps * 86_400)
    assert abs(wraps) <= 1, f"a pane cannot cross midnight twice: {stamps}"
    return seconds


async def test_events_pane_is_newest_first(stats):
    # The demo now includes credit and claim events; render its full event list.
    lines = tui.events_pane(stats, 120, len(stats["events"]) + 2)
    assert_block(lines, 120, "events")
    seconds = monotonic_clock(lines, newest_first=True)
    assert seconds == sorted(seconds, reverse=True)
    assert "tool.call" in "\n".join(strip(x) for x in lines)


async def test_questions_pane_shows_title_and_first_sentence(stats):
    """Two rows a question: the work it blocks (issue, run, class) and the first sentence.
    The options are not here — they belong to the screen that answers."""
    lines = tui.questions_pane(stats, 70, 12)
    assert_block(lines, 70, "questions")
    text = "\n".join(strip(x) for x in lines)
    assert "Q41" in text and "other → human" in text and "ttl" in text
    assert "#1209" in text  # the issue the asking pod works
    assert "drawer / listings" not in text
    assert "a open the list" in text


def test_questions_pane_when_there_is_nothing_to_ask():
    lines = tui.questions_pane({}, 60, 6)
    assert "no open questions" in "\n".join(strip(x) for x in lines)


async def test_held_pane_lists_holds_and_parked(stats):
    lines = tui.held_pane(stats, 80, 8)
    assert_block(lines, 80, "held")
    text = "\n".join(strip(x) for x in lines)
    assert "review:held" in text and "review:advisory" in text and "parked" in text
    assert "infra" in text


def test_held_pane_lists_review_holds_before_advisory():
    """One blocking review must not be clipped under a pile of advisory write-ups."""
    stats = {
        "held": [
            {"verdict": "advisory", "issue": 1, "name": "first-advisory", "waiting": False},
            {"verdict": "held", "issue": 1572, "name": "needs-a-human", "waiting": True, "tier": "blocking"},
            {"verdict": "advisory", "issue": 2, "name": "second-advisory", "waiting": False},
        ],
        "parked": [],
    }
    text = "\n".join(strip(x) for x in tui.held_pane(stats, 80, 10, tick=0))
    assert text.index("review:held") < text.index("review:advisory")
    assert "[REVIEW]" in text
    assert "needs-a-human" in text


async def test_compose_fills_the_screen_exactly(stats, health):
    for width, height in SIZES:
        screen = tui.compose(stats, health, width, height)
        assert len(screen) == height
        assert_block(screen, width, f"compose {width}x{height}")


async def test_compose_marks_stale_data(stats, health):
    screen = tui.compose(stats, health, 140, 36, stale=True)
    assert "STALE" in strip(screen[0])


async def test_compose_refuses_a_tiny_terminal(stats, health):
    screen = tui.compose(stats, health, 80, 20)
    assert len(screen) == 20
    text = strip(screen[0]) + strip(screen[1])
    assert "wider terminal" in text and "100x20" in text


async def test_detail_screen(stats, pg_url):
    client = PgClient(pg_url)
    try:
        running = next(a for a in stats["active"] if a["state"] == "running")
        doc = client.attempt(running["id"])
    finally:
        client.close()
    lines = tui.detail_screen(doc, 160, 24)
    assert_block(lines, 160, "detail")
    text = "\n".join(strip(x) for x in lines)
    assert "TIMELINE" in text and "POLICY" in text
    seconds = monotonic_clock(lines)
    assert seconds == sorted(seconds), "the timeline reads forward in time"
    assert "evidence" in text and "tests-red-green" in text
    assert "fix/issue-1349" in text


async def test_pod_rows_flag_contested(stats):
    """§6a — a pod with a contested claim wears `⚑ contested` in row mode; no other pod does."""
    contested_ids = set(stats.get("contested") or {})
    assert contested_ids, "the seeded scene must contain at least one contested claim pair"
    pods = tui.active_pods(stats)
    rows = tui.pod_rows(stats, 150)
    assert len(rows) == len(pods)
    for pod, row in zip(pods, rows, strict=True):
        plain = strip(row)
        if pod["id"] in contested_ids:
            assert f"{tui.FLAG} contested" in plain, (pod["name"], plain)
        else:
            assert "contested" not in plain, (pod["name"], plain)
    assert_block(rows, 150, "rows")


async def test_pod_tiles_flag_contested(stats):
    """§6a — the contested flag rides the tile's title line, one per contested pod."""
    contested_ids = set(stats.get("contested") or {})
    assert contested_ids
    tiles = tui.pods_pane(stats, 252, 20, mode="tiles")
    assert_block(tiles, 252, "tiles")
    lines = [strip(line) for line in tiles]
    assert sum(line.count(f"{tui.FLAG} contested") for line in lines) == len(contested_ids)
    for pod in tui.active_pods(stats):
        if pod["id"] in contested_ids:
            title = strip(tui._pod_tile(stats, pod, 100, False)[0])
            assert pod["name"] in title and f"{tui.FLAG} contested" in title


def test_detail_screen_lists_the_other_pod_when_claims_are_contested():
    """§6a — `⏎` on a contested pod names the other pod's run and id."""
    doc = {
        "attempt": {"id": "aaa.1", "state": "running", "branch": "fix/issue-1349", "n": 2, "policy": {}},
        "run": {"issue": 1349, "name": "dead-package-report-button", "workflow": "bugfix"},
        "events": [],
        "claims": [
            {
                "attempt": "bbb.1",
                "run": "bbb",
                "name": "campaign-status-board-drops-the-second-page",
                "path_glob": "client/src/campaign/**",
                "note": "second page",
            }
        ],
    }
    lines = tui.detail_screen(doc, 183, 48)
    assert_block(lines, 183, "detail")
    text = "\n".join(strip(x) for x in lines)
    assert "campaign-status-board-drops-the-second-page" in text
    assert "client/src/campaign/**" in text
    assert tui.FLAG in text
    # A pod with no contested claims gets no claim line.
    quiet = tui.detail_screen({**doc, "claims": []}, 183, 48)
    assert "client/src/campaign/**" not in "\n".join(strip(x) for x in quiet)


async def test_demo_scene_seeds_a_contested_pair_and_an_announce(store, stats):
    """§6a acceptance — `fleet demo --seed` leaves a contested pair and an announce in the ledger."""
    contested = stats.get("contested") or {}
    assert contested, "the seeded scene must contain at least one contested claim pair"
    flagged = {a["id"]: bool(a.get("contested")) for a in stats["active"]}
    for attempt_id, partners in contested.items():
        assert flagged.get(attempt_id) is True, attempt_id
        for partner in partners:
            assert flagged.get(partner["attempt"]) is True, partner
    assert any(v is False for v in flagged.values()), "pods that never touched the same path stay unflagged"
    announces = [e for e in await store.list_events(limit=1000) if e.kind == "announce"]
    assert announces, "the seeded scene must carry at least one announce"


async def test_caps_modal_lists_the_tool_surface(stats):
    attempt = stats["active"][0]
    modal = tui.caps_modal(attempt, ["git.diff"], 96, cursor=1)
    assert_block(modal, 96, "caps")
    text = "\n".join(strip(x) for x in modal)
    for tool in tui.TOOL_NAMES:
        assert tool in text
    assert "[x] git.diff" in text and "[ ] git.push" in text
    assert "space toggle" in text


def test_transcript_tail_returns_the_last_lines(tmp_path):
    log = tmp_path / "s1.jsonl"
    log.write_text("".join(f"line {i}\n" for i in range(50)), encoding="utf-8")
    tail = tui.transcript_tail(str(log), limit=30)
    assert tail is not None
    assert len(tail) == 30
    assert tail[0] == "line 20" and tail[-1] == "line 49"


def test_transcript_tail_decodes_a_zstd_dsh_log(tmp_path):
    """Issue 13 — dsh writes zstd JSONL; the tail must be decoded content, not bytes."""
    import zstandard

    log = tmp_path / "s1.jsonl"
    payload = "".join(f'{{"type": "assistant/message", "i": {i}}}\n' for i in range(50))
    log.write_bytes(zstandard.ZstdCompressor().compress(payload.encode("utf-8")))
    tail = tui.transcript_tail(str(log), limit=30)
    assert tail is not None
    assert len(tail) == 30
    assert '"i": 20' in tail[0] and tail[-1].endswith('"i": 49}')


def test_transcript_tail_missing_file_is_none(tmp_path):
    assert tui.transcript_tail(str(tmp_path / "nope.jsonl"), limit=10) is None


def test_transcript_tail_empty_file_is_empty(tmp_path):
    log = tmp_path / "empty.jsonl"
    log.write_text("", encoding="utf-8")
    assert tui.transcript_tail(str(log), limit=10) == []


def test_transcript_modal_shows_real_content(tmp_path):
    log = tmp_path / "s1.jsonl"
    log.write_text("first\nsecond\nthird\n", encoding="utf-8")
    modal = tui.transcript_modal({"id": "7f3a.1", "session_log": str(log)}, 90)
    assert_block(modal, 90, "transcript")
    text = "\n".join(strip(x) for x in modal)
    assert "transcript" in text
    assert "first" in text and "second" in text and "third" in text
    assert "no transcript" not in text


def test_transcript_modal_without_a_path_says_no_transcript():
    modal = tui.transcript_modal({"id": "7f3a.1", "session_log": None}, 90)
    assert_block(modal, 90, "transcript")
    text = "\n".join(strip(x) for x in modal)
    assert "no transcript recorded" in text


def test_transcript_modal_unreadable_file_does_not_crash(tmp_path):
    modal = tui.transcript_modal({"id": "7f3a.1", "session_log": str(tmp_path / "gone.jsonl")}, 90)
    assert_block(modal, 90, "transcript")
    text = "\n".join(strip(x) for x in modal)
    assert "no longer readable" in text


def test_help_modal_and_overlay():
    base = ["." * 120 for _ in range(30)]
    modal = tui.help_modal(120)
    screen = tui.overlay(base, modal, 120, 30)
    assert len(screen) == 30
    assert_block(screen, 120, "overlay")
    text = "\n".join(strip(x) for x in screen)
    assert "j / k" in text and "pause ALL" in text


def test_t_key_opens_the_transcript_view(stats):
    """Issue 13 — `t` on a pod opens the transcript overlay instead of a stub message."""

    class _Noop:
        def status(self):
            return stats

        def healthz(self):
            return {"ok": True, "daemon": "up", "tick_age_s": 1}

    app = tui._App(None, _Noop(), 5.0, "tester", {})
    assert app.view == "main"
    keep = app._handle(ord("t"), stats)
    assert keep is True
    assert app.view == "transcript"
    assert app.transcript_for is not None
    assert "session_log" in app.transcript_for
    # Esc closes it back to the main panel.
    assert app._handle(27, stats) is True
    assert app.view == "main"


# ------------------------------------------------------------------- watcher


class _FlakyClient:
    """Answers once, then fails: the panel must keep the last good screen."""

    def __init__(self) -> None:
        self.calls = 0

    def status(self):
        self.calls += 1
        if self.calls > 1:
            raise RuntimeError("model plane went away")
        return {"now": datetime.now(UTC).isoformat(), "active": [], "counts": {}}

    def healthz(self):
        return {"ok": True, "daemon": "up", "tick_age_s": 1}


class _SnapshotClient:
    """A client that only implements the combined watch fetch."""

    def __init__(self) -> None:
        self.calls = 0

    def watch_snapshot(self):
        self.calls += 1
        return {"now": datetime.now(UTC).isoformat(), "active": [], "counts": {"queued": 1}}, {
            "ok": True,
            "daemon": "up",
            "tick_age_s": 1,
        }

    def status(self):
        raise AssertionError("status is folded into watch_snapshot")

    def healthz(self):
        raise AssertionError("healthz is folded into watch_snapshot")


def test_watcher_uses_watch_snapshot_when_the_client_has_it():
    client = _SnapshotClient()
    watcher = tui.Watcher(client, refresh=0.05)
    watcher.start()
    try:
        deadline = time.monotonic() + 5
        while client.calls < 1 and time.monotonic() < deadline:
            time.sleep(0.02)
        stats, health, stale, error = watcher.snapshot()
        assert client.calls >= 1
        assert stats["counts"] == {"queued": 1}
        assert health["daemon"] == "up"
        assert stale is False and error == ""
    finally:
        watcher.stop()


def test_watcher_keeps_last_good_data_and_marks_it_stale():
    client = _FlakyClient()
    watcher = tui.Watcher(client, refresh=0.05)
    watcher.start()
    try:
        deadline = time.monotonic() + 5
        while client.calls < 2 and time.monotonic() < deadline:
            time.sleep(0.02)
        stats, health, stale, error = watcher.snapshot()
        assert stats["counts"] == {}  # the good snapshot survived
        assert health["daemon"] == "up"
        assert stale is True and "model plane went away" in error
    finally:
        watcher.stop()


async def test_render_once_against_the_demo_scene(pg_url, stats):
    client = PgClient(pg_url)
    try:
        screen = tui.render_once(client, width=180, height=40)
    finally:
        client.close()
    assert len(screen) == 40
    assert_block(screen, 180, "render_once")
    assert "dead-package-report-button" in "\n".join(strip(x) for x in screen)


# --------------------------------------------------------------------- smoke


@pytest.mark.skipif(shutil.which("script") is None, reason="no `script` binary for a pty smoke")
async def test_watch_runs_under_a_pty(pg_url, stats, tmp_path):
    """The curses loop starts, paints, and quits on `q` — the one thing panes cannot prove."""
    pytest.importorskip("pyte", reason="pyte is not installed; the pty smoke is optional (spec §10)")
    import pyte

    log = tmp_path / "watch.log"
    proc = subprocess.run(  # noqa: S603 - fixed argv, test-only
        [
            "script",
            "-q",
            str(log),
            sys.executable,
            "-c",
            "from fleet.cli import main; main()",
            "--pg",
            pg_url,
            "watch",
            "--refresh",
            "1",
        ],
        input=b"q",
        capture_output=True,
        timeout=60,
    )
    assert proc.returncode == 0
    screen = pyte.Screen(214, 48)
    stream = pyte.Stream(screen)
    stream.feed(log.read_text(errors="replace"))
    assert "fleet" in "\n".join(screen.display)


# --------------------------------------------------------------------- layout

#: Real terminals, not a reference size: a laptop, a split pane, Ghostty at
#: 183x55 (the size that shipped broken), the old hard-coded 214, a wide monitor.
LAYOUT_SIZES = ((120, 40), (150, 45), (183, 55), (214, 48), (260, 70))


def test_right_width_is_clamped_and_never_starves_the_left():
    for width in range(tui.MIN_COLS, 400):
        right = tui.right_width(width)
        left = width - tui.GUTTER - right
        assert right >= 20 and left >= 20, (width, left, right)
        assert left + tui.GUTTER + right == width
    assert tui.right_width(400) == tui.RIGHT_MAX
    assert tui.right_width(200) == int(200 * tui.RIGHT_FRACTION)


def test_tile_grid_fills_the_row_at_every_width():
    for width in range(tui.MIN_COLS, 400):
        per_row, tile_w = tui.tile_grid(width)
        assert per_row >= 1 and tile_w >= 1
        assert per_row * tile_w <= width, (width, per_row, tile_w)
        # The stretched tiles leave less than one tile of slack.
        assert width - per_row * tile_w < per_row, (width, per_row, tile_w)
    assert tui.tile_grid(183) == (3, 61)
    assert tui.tile_grid(120)[0] == 2, "a 120-column terminal still gets two tiles across"


def test_bands_add_up_and_keep_the_events_pane_usable():
    for height in range(tui.MIN_LINES, 80):
        for needed in (1, 3, 8, 16, 40):
            top, pods, bottom = tui.bands(height, needed)
            assert top + pods + bottom == height - 2, (height, needed)
            assert min(top, pods, bottom) >= 3
            if height >= tui.MIN_LINES:
                assert bottom >= 3


def test_split_right_gives_questions_what_they_need_then_held_the_rest():
    for bottom in range(6, 40):
        for needed in (1, 4, 12, 30):
            q, held = tui.split_right(bottom, needed)
            assert q + held == bottom
            assert min(q, held) >= 2
            assert q <= max(3, int(bottom * tui.QUESTIONS_MAX_SHARE)) or q == bottom - 3


async def test_layout_invariants_hold_at_every_size(stats):
    for width, height in LAYOUT_SIZES:
        box = tui.layout(width, height, pods_needed=len(tui.active_pods(stats)) * 8, questions_needed=6)
        box.check()  # raises if two panes could share a cell


async def test_compose_is_exact_at_real_terminal_sizes(stats, health):
    """No two panes overlap, every line is exactly `width`, nothing spills past `height`."""
    for width, height in LAYOUT_SIZES:
        for mode in ("auto", "tiles", "rows"):
            screen = tui.compose(stats, health, width, height, mode=mode, tick=0)
            assert len(screen) == height, f"{width}x{height} {mode}: {len(screen)} lines"
            assert_block(screen, width, f"compose {width}x{height} {mode}")


async def test_compose_never_overlaps_two_panes(stats, health):
    """The gutter column is blank through both two-column bands, so no pane can bleed."""
    for width, height in LAYOUT_SIZES:
        box = tui.screen_layout(stats, width, height)
        screen = [strip(line) for line in tui.compose(stats, health, width, height, tick=0)]
        gutter = box.left_w
        top_band = range(1, 1 + box.top_h)
        bottom_band = range(1 + box.top_h + box.pods_h, height - 1)
        for row_index in list(top_band) + list(bottom_band):
            row = screen[row_index]
            assert len(row) == width
            assert row[gutter] == " ", (width, height, row_index, repr(row))
        # The pods band spans the full width; its own tiles must still end on it.
        for row_index in range(1 + box.top_h, 1 + box.top_h + box.pods_h):
            assert len(screen[row_index]) == width


async def test_pane_rectangles_tile_the_screen(stats, health):
    """Header + top + pods + bottom + footer, and the right column splits in two."""
    for width, height in LAYOUT_SIZES:
        box = tui.screen_layout(stats, width, height)
        assert 1 + box.top_h + box.pods_h + box.bottom_h + 1 == height
        extra = tui.preview_width(width, "auto", stats)
        assert box.left_w + tui.GUTTER + box.right_w + extra + bool(extra) == width
        assert box.questions_h + box.held_h == box.bottom_h
        assert box.bottom_h >= tui.EVENTS_MIN_H or height < 30


async def test_compose_pods_pane_tiles_end_on_the_pane_edge(stats, health):
    for width, height in LAYOUT_SIZES:
        screen = [strip(line) for line in tui.compose(stats, health, width, height, mode="tiles")]
        tops = [row for row in screen if row.lstrip().startswith("┌─ ") and "┐┌" in row]
        for row in tops:
            per_row, tile_w = tui.tile_grid(width)
            assert row.count("┐") == per_row or row.rstrip().endswith("┐"), (width, repr(row))
            assert len(row) == width


async def test_render_once_at_the_size_that_shipped_broken(pg_url):
    client = PgClient(pg_url)
    try:
        screen = tui.render_once(client, width=183, height=55)
    finally:
        client.close()
    assert len(screen) == 55
    assert_block(screen, 183, "183x55")
    plain = [strip(line) for line in screen]
    # The defect: a frame top that stopped right after its title.
    for row in plain:
        if row.startswith("┌─ fleet "):
            assert row.rstrip().endswith("┐") and len(row.rstrip()) > 60, repr(row)


# ------------------------------------------------------------------ attention


async def test_waiting_counts_and_banner(stats):
    questions, held, parked = tui.waiting_counts(stats)
    assert (questions, held, parked) == (2, 1, 0), "the held park is counted only once"
    assert tui.waiting_total(stats) == questions + held + parked
    banner = tui.waiting_banner(stats)
    assert "blocked" in strip(banner)
    assert banner.startswith("{n}["), "the banner is a reverse-video chip, not plain text"
    assert tui.waiting_banner({"questions": [], "held": [], "parked": []}) == ""
    assert tui.waiting_total({"waiting": {"questions": 0, "held": 0, "parked": 0},
                              "questions": [], "held": [{"verdict": "advisory"}], "parked": [{}, {}]}) == 0
    mixed = {"waiting": {"questions": 1, "held": 1, "parked": 0},
             "questions": [1], "held": [{"verdict": "held"}, {"verdict": "advisory"}], "parked": [1]}
    assert tui.waiting_total(mixed) == 2


async def test_header_flags_what_is_waiting_on_a_human(stats, health):
    line = tui.header_line(stats, health, 183)
    assert "blocked" in strip(line)
    assert vis(line) == 183
    quiet = tui.header_line({**stats, "questions": [], "held": [], "parked": [], "waiting": {}}, health, 183)
    assert "blocked" not in strip(quiet)
    assert vis(quiet) == 183


async def test_waiting_counts_reads_the_count_not_the_limit(store):
    """#140 — the flag's parked number must survive a ledger with more than 50 parked attempts.

    Sixty runs each end in one freshly parked attempt: the flag must read 60,
    not 50 — a count under the predicate, not the length of the render cap.
    """
    for issue in range(60):
        run = await store.create_run(demo.REPO, 8000 + issue, "bugfix")
        att = await store.create_attempt(run.id)
        await store.update_attempt_state(
            att.id, State.PARKED, failure_class=FailureClass.TASK, reason="no changes produced"
        )
    stats = await store.stats_for_watch()
    assert len(stats["parked"]) == 50, "the list stays capped for rendering"
    assert tui.waiting_counts(stats) == (0, 0, 60), "the flag counts every actionable park, not a page"
    assert tui.waiting_total(stats) == 60
    assert strip(tui.waiting_banner(stats)).endswith("60 parked")


def test_waiting_counts_prefers_the_count_block():
    """The store's `waiting` block is authoritative; the capped lists are render-only."""
    stats = {
        "waiting": {"questions": 1, "held": 2, "parked": 3, "total": 6},
        "questions": ["q1", "q2", "q3", "q4"],
        "held": ["h1", "h2"],
        "parked": ["p1", "p2", "p3", "p4", "p5"],
    }
    assert tui.waiting_counts(stats) == (1, 2, 3)
    assert tui.waiting_total(stats) == 6
    # a hand-built dict without the block still reads its lists
    assert tui.waiting_counts({"questions": ["q1"], "held": [], "parked": []}) == (1, 0, 0)


async def test_needs_answer_rows_and_tiles_carry_a_chip(stats):
    rows = tui.pod_rows(stats, 150, tick=0)
    answering = [r for r in rows if "[ANSWER]" in strip(r)]
    assert answering, "the pod blocked on a question must be labelled"
    assert "{n}[ANSWER]{/}" in answering[0]
    assert_block(rows, 150, "rows")

    tiles = tui.pods_pane(stats, 183, 20, mode="tiles", tick=0)
    assert "[ANSWER]" in "\n".join(strip(line) for line in tiles)
    assert_block(tiles, 183, "tiles")


async def test_the_chip_pulses_between_two_colours(stats):
    bright = tui.pod_rows(stats, 150, tick=0)
    dim = tui.pod_rows(stats, 150, tick=1)
    assert any("{n}[ANSWER]{/}" in r for r in bright)
    assert any("{m}[ANSWER]{/}" in r for r in dim)
    # The chip's own text never moves or changes; only its colour marker does.
    assert [_despin(a) for a in bright] == [_despin(b) for b in dim], "only the colour changes"


async def test_questions_pane_is_red_bordered_while_something_is_open(stats):
    lines = tui.questions_pane(stats, 70, 14, tick=0)
    assert lines[0].startswith("{r}┌─ ")
    assert lines[-1].startswith("{r}└")
    assert "[APPROVE]" in "\n".join(strip(x) for x in lines) or "[ANSWER]" in "\n".join(strip(x) for x in lines)
    assert_block(lines, 70, "questions")

    quiet = tui.questions_pane({}, 70, 6)
    assert quiet[0].startswith("┌─ "), "a quiet pane is not red"


async def test_questions_sit_above_held(stats, health):
    screen = [strip(line) for line in tui.compose(stats, health, 183, 55)]
    questions_row = next(i for i, row in enumerate(screen) if "─ questions " in row)
    held_row = next(i for i, row in enumerate(screen) if "─ held · parked " in row)
    assert questions_row < held_row


async def test_held_pane_labels_reviews_without_requesting_approval(stats):
    lines = tui.held_pane(stats, 80, 10, tick=0)
    text = "\n".join(strip(x) for x in lines)
    assert "[REVIEW]" in text and "[PARKED]" not in text
    assert "history" in text, "advisory history is not an approval request"
    assert_block(lines, 80, "held")


# The rows arrive in ledger order with the store's priority baked in; the pane
# must order by it, not keep the order they arrived in.
WAITING_STATS = {
    "held": [
        {
            "verdict": "advisory",
            "issue": 3,
            "name": "low-advisory",
            "age_s": 900,
            "tier": "informational",
            "priority": 1,
        },
        {"verdict": "held", "issue": 1, "name": "high-blocker", "age_s": 60, "tier": "blocking", "priority": 8},
    ],
    "parked": [
        {
            "attempt": "aa11.2",
            "failure_class": "task",
            "reason": "merge withheld: CI red",
            "age_s": 5000,
            "tier": "landable",
            "priority": 4,
        },
        {
            "attempt": "bb22.1",
            "failure_class": "infra",
            "reason": "litellm 500",
            "age_s": 4000,
            "tier": "informational",
            "priority": 0,
        },
    ],
}


def test_held_pane_sorts_by_the_store_priority_not_ledger_order():
    """#141: a priority:high blocker must not sit below lower-priority rows."""
    lines = tui.held_pane(WAITING_STATS, 100, 8)
    body = "\n".join(strip(line) for line in lines)
    assert (
        body.index("high-blocker")
        < body.index("merge withheld: CI red")
        < body.index("low-advisory")
        < body.index("litellm 500")
    )


def test_held_pane_tiers_are_visually_distinct():
    """#141: red is reserved for blocking rows, amber for the landable one, dim for the rest."""
    lines = tui.held_pane(WAITING_STATS, 100, 8, tick=0)
    assert_block(lines, 100, "held")
    rows = {
        "blocker": next(line for line in lines if "high-blocker" in strip(line)),
        "landable": next(line for line in lines if "aa11.2" in strip(line)),
        "advisory": next(line for line in lines if "low-advisory" in strip(line)),
        "failed": next(line for line in lines if "bb22.1" in strip(line)),
    }
    # The blocking row alone carries the reverse-video chip and the red label.
    assert "{n}[REVIEW]{/}" in rows["blocker"]
    assert "{r}review:held{/}" in rows["blocker"]
    for row in (rows["landable"], rows["advisory"], rows["failed"]):
        assert "{n}" not in row and "{m}" not in row and "{r}" not in row, "red is reserved for blocking rows"
    # The landable row alone is amber.
    assert "{a}[PR]{/}" in rows["landable"]
    assert "[PR]" not in strip(rows["advisory"]) and "[PR]" not in strip(rows["failed"])
    # The rows that cannot land dim down instead of shouting.
    assert "{d}[PARKED]{/}" in rows["failed"]
    assert "{d}review:advisory{/}" in rows["advisory"]


def test_held_pane_equal_priority_ages_out_oldest_first():
    """#141: the row whose TTL is burning (waiting longest) floats up inside its tier."""
    stats = {
        "held": [
            {"verdict": "held", "issue": 9, "name": "fresh-blocker", "age_s": 60, "tier": "blocking", "priority": 8},
            {"verdict": "held", "issue": 8, "name": "stale-blocker", "age_s": 7200, "tier": "blocking", "priority": 8},
        ],
        "parked": [],
    }
    body = "\n".join(strip(line) for line in tui.held_pane(stats, 100, 8))
    assert body.index("stale-blocker") < body.index("fresh-blocker")


# ------------------------------------------------------------------ animation


async def test_spinner_advances_with_the_tick_and_only_for_live_pods(stats):
    frames = [tui.pod_rows(stats, 150, tick=t) for t in range(len(tui.SPINNER))]
    glyphs = {strip(row)[1] for rows in frames for row in rows if strip(row)[1] in tui.SPINNER}
    assert glyphs == set(tui.SPINNER), "every spinner frame is reachable"
    static = tui.pod_rows(stats, 150)
    assert not any(ch in strip("".join(static)) for ch in tui.SPINNER), "no tick, no animation"
    running = next(r for r in frames[0] if "dead-package-report-button" in r)
    assert "{s}" in running, "a running pod spins"
    queued = next(r for r in frames[0] if "chat-card-has-no-edit-entry" in r)
    assert "{s}" not in queued, "a queued pod does not"


async def test_a_tick_changes_only_the_animated_cells(stats, health):
    a = tui.compose(stats, health, 183, 55, tick=0)
    b = tui.compose(stats, health, 183, 55, tick=1)
    # Same glyphs in the same cells apart from the spinner frame and the chip hue:
    # a tick may never reflow the screen, or the "repaint one cell" optimisation lies.
    assert [_despin(x) for x in a] == [_despin(x) for x in b], "a tick reflowed the screen"
    assert a != b, "a tick does change something"
    assert all(len(strip(x)) == 183 for x in a + b)


def test_tick_period_is_independent_of_the_data_refresh():
    assert tui.TICK_MS == 250
    assert tui.SPINNER and all(0x2800 <= ord(ch) <= 0x28FF for ch in tui.SPINNER)


# --------------------------------------------------------------- curses wiring


def test_use_utf8_locale_runs_before_initscr(monkeypatch):
    """ncurses reads the locale once, at initscr; after that it is too late."""
    order: list[str] = []
    monkeypatch.setattr(tui, "use_utf8_locale", lambda: order.append("locale") or "UTF-8")
    monkeypatch.setattr(tui, "pools_from_config", dict)

    def fake_wrapper(fn):
        order.append("initscr")

    monkeypatch.setattr(tui.curses, "wrapper", fake_wrapper)
    tui.run(object())
    assert order == ["locale", "initscr"]


def test_use_utf8_locale_reports_a_utf8_encoding():
    assert tui.use_utf8_locale().lower().replace("-", "") in ("utf8", "ascii", "ansix341968")


def test_the_colour_table_covers_every_marker():
    from fleet.cli.render import COLOURS as MARKERS

    assert set(tui._App.PALETTE_256) == set(MARKERS.values())
    assert all(1 <= index <= 255 for index in tui._App.PALETTE_256.values())


def test_tty_size_prefers_the_ioctl_over_the_environment(monkeypatch):
    monkeypatch.setenv("COLUMNS", "9999")
    monkeypatch.setenv("LINES", "9999")
    size = tui._tty_size()
    assert size is None or size != (9999, 9999)


async def test_header_sheds_decoration_before_it_loses_the_clock(stats, health):
    """The flag outranks the strapline and the breakdown; the clock never falls off."""
    for width in range(tui.MIN_COLS, 260):
        line = tui.header_line(stats, health, width)
        assert vis(line) == width
        plain = strip(line)
        assert "blocked" in plain, width
        assert "refresh 5s" in plain, width
    assert "control plane" in strip(tui.header_line(stats, health, 214))


# ------------------------------------------------------- keys act on one attempt


class _FakeWindow:
    """Enough of a curses window for the key handlers.

    `getstr` reproduces the behaviour that made `a` unusable: a real window with
    a read timeout returns `b""` as soon as the timeout expires, so only a
    blocking window (`timeout(-1)`) ever hands back what was typed.
    """

    def __init__(self, typed: bytes = b"") -> None:
        self.typed = typed
        self.timeouts: list[int] = [tui.TICK_MS]  # the loop leaves it here

    def getmaxyx(self):
        return (48, 214)

    def timeout(self, ms):
        self.timeouts.append(ms)

    def getstr(self, y, x, n):
        return self.typed if self.timeouts[-1] == -1 else b""

    def getch(self):
        return ord("y")

    def addstr(self, *args):
        return None

    insstr = addstr

    def refresh(self):
        return None


class _RecordingClient:
    """Records the writes the panel makes, so a test can see *which* attempt was hit."""

    def __init__(self) -> None:
        self.policies: list[tuple[str, dict]] = []
        self.answers: list[tuple[str, str]] = []
        self.ejects: list[tuple[str, str]] = []

    def status(self):
        return {}

    def healthz(self):
        return {"ok": True, "daemon": "up"}

    def set_policy(self, attempt_id, patch, by):
        self.policies.append((attempt_id, patch))
        return {"ok": True}

    def answer(self, qid, text, by):
        self.answers.append((qid, text))
        return {"ok": True}

    def eject(self, attempt_id, reason, by):
        self.ejects.append((attempt_id, reason))
        return {"ok": True}


def _app(monkeypatch, typed: bytes = b""):
    """An `_App` with no curses under it; `curses.echo` and friends need initscr()."""
    for name in ("echo", "noecho"):
        monkeypatch.setattr(tui.curses, name, lambda: None)
    monkeypatch.setattr(tui.curses, "curs_set", lambda _visible: None)
    client = _RecordingClient()
    return tui._App(_FakeWindow(typed), client, refresh=5.0, by="tester", pools={}), client


def _pod(attempt_id: str, name: str) -> dict:
    return {"id": attempt_id, "run_id": attempt_id.split(".")[0], "name": name, "n": 1, "state": "running",
            "policy": {"tools": ["git.diff"], "paused": False}}


TWO_PODS = {"active": [_pod("aaa.1", "first"), _pod("bbb.1", "second")], "questions": []}


def test_prompt_reads_blocking_or_the_keystrokes_become_hotkeys(monkeypatch):
    app, _ = _app(monkeypatch, typed=b"hey quit? drawer")
    try:
        assert app._prompt(" answer Q41: ") == "hey quit? drawer"
        assert -1 in app.stdscr.timeouts  # went blocking for the read
        assert app.stdscr.timeouts[-1] == tui.TICK_MS  # and handed the loop its tick back
    finally:
        app.pool.shutdown(wait=False)


def test_detail_keys_act_on_the_attempt_on_screen(monkeypatch):
    app, client = _app(monkeypatch)
    try:
        app.view, app.detail_for = "detail", "bbb.1"
        app.detail = {"attempt": _pod("bbb.1", "second"), "events": []}
        app.selected = 0  # the main selection points at the *other* pod
        app._handle(ord("j"), TWO_PODS)
        assert app.selected == 0  # no invisible cursor moving under the detail
        app._handle(ord("x"), TWO_PODS)
        app._pending.result(timeout=5)
        assert client.policies == [("bbb.1", {"paused": True})]
    finally:
        app.pool.shutdown(wait=False)


def test_caps_editor_applies_to_the_attempt_it_was_opened_on(monkeypatch):
    app, client = _app(monkeypatch)
    try:
        app._open_caps(_pod("aaa.1", "first"))
        # aaa.1 leaves the fleet while the modal is open: the pod at index 0 is
        # now a different attempt, and the checked list is still aaa.1's.
        app._handle(10, {"active": [_pod("bbb.1", "second")], "questions": []})
        app._pending.result(timeout=5)
        assert client.policies == [("aaa.1", {"tools": ["git.diff"]})]
    finally:
        app.pool.shutdown(wait=False)


# ------------------------------------------------- the question screen (#187)


LONG_QUESTION = {
    "qid": "qad8444",
    "attempt_id": "b63f.2",
    "ts": "2026-09-06T19:46:00+00:00",
    "ttl_s": 14400,
    "q_class": "clarify",
    "summary": (
        "#644 (the customer: \"line/circle draw in the search criteria … polygon … x miles from a property/address\") "
        "has two readings that produce different code, and no human has ruled yet.\n\n"
        "VERIFIED ON MASTER THIS ATTEMPT: the campaign wizard's Geography step already has both."
    ),
    "options": [
        "Close #644 as already implemented — comment on the issue pointing the customer to the campaign wizard's "
        "Geography step (Draw area + Radius from a property)",
        "Build the browse-map polygon/radius filter (the #1555 reading) on this branch now — FilterBar entry "
        "point + spatial filtering of the tile map",
    ],
}


def test_option_for_turns_a_number_into_the_offered_sentence():
    assert tui.option_for(LONG_QUESTION, "2").startswith("Build the browse-map")
    assert tui.option_for(LONG_QUESTION, " 1 ").startswith("Close #644")
    # Out of range or not a number: the text itself is the answer.
    assert tui.option_for(LONG_QUESTION, "3") == "3"
    assert tui.option_for(LONG_QUESTION, "do neither") == "do neither"
    assert tui.option_for({"options": []}, "1") == "1"


def test_question_lines_show_the_whole_question_and_number_the_options():
    lines = [strip(line) for line in tui.question_lines(LONG_QUESTION, 100)]
    text = "\n".join(lines)
    # Nothing of the summary is lost, paragraph break included.
    assert "no human has ruled yet." in text
    assert "VERIFIED ON MASTER" in text
    assert "" in lines
    # Both options, whole, numbered.
    assert any(line.startswith("  1) Close #644") for line in lines)
    assert any(line.startswith("  2) Build the browse-map") for line in lines)
    assert "spatial filtering of the tile map" in text
    assert all(len(line) <= 100 for line in lines)


def test_question_screen_fills_the_width_and_scrolls_with_a_count():
    stats = {"now": "2026-09-06T20:00:00+00:00"}
    pod = {"id": "b63f.2", "run_name": "issue-644", "repo": "cornerstone/corner", "issue": 644}
    for width, height in SIZES:
        screen = tui.question_screen(LONG_QUESTION, stats, width, height, pod=pod, index=2, total=7)
        assert_block(screen, width, "question")
        head = strip(screen[0])
        assert "QAD8444" in head and "issue-644" in head and "cornerstone/corner#644" in head
        assert "3/7" in head
    short = tui.question_screen(LONG_QUESTION, stats, 60, 6, pod=pod)
    assert len(short) == 6
    assert "lines · PgUp/PgDn scroll" in strip(short[-1])
    assert any("▸ 1)" in strip(line) for line in short)


def test_question_screen_without_options_says_so():
    screen = tui.question_screen({**LONG_QUESTION, "options": []}, {}, 80, 20)
    assert any("free text" in strip(line) for line in screen)


# ------------------------------------------------- the questions list (title → open → answer)


_ASKING_POD = {"id": "b63f.2", "name": "issue-644", "issue": 644, "repo": "cornerstone/corner", "state": "needs_answer"}
_APPROVE_Q = {
    "qid": "q40",
    "attempt_id": "ac0c.1",
    "ts": "2026-09-06T19:46:00+00:00",
    "ttl_s": 14400,
    "q_class": "approve",
    "summary": "Deploy to prod after the staging smoke? Touches auth middleware.",
    "options": ["yes", "no", "staging-only"],
}
_LIST_STATS = {
    "now": "2026-09-06T19:50:00+00:00",
    "questions": [LONG_QUESTION, _APPROVE_Q],
    "active": [_ASKING_POD, {"id": "ac0c.1", "name": "campaign-status-board", "issue": 1385, "state": "ci_wait"}],
}


def test_question_title_keeps_category_and_route_when_narrow():
    assert tui.question_title(LONG_QUESTION, _ASKING_POD) == "#644 issue-644 · other → human"
    narrow = tui.question_title(LONG_QUESTION, {"name": "a-very-long-run-name-that-goes-on", "issue": 644}, 24)
    assert narrow.startswith("#644 ") and narrow.endswith(" · other → human") and len(narrow) <= 24
    assert tui.question_title(LONG_QUESTION, None) == "b63f.2 · other → human"
    # The asker does not have to still be in `active`: the question row carries the join.
    joined = {**LONG_QUESTION, "run_name": "issue-644", "issue": 644, "repo": "cornerstone/corner"}
    assert tui.question_title(joined, None) == "#644 issue-644 · other → human"


def test_question_brief_is_the_first_sentence_on_one_line():
    assert tui.question_brief(_APPROVE_Q, 80) == "Deploy to prod after the staging smoke?"
    brief = tui.question_brief(LONG_QUESTION, 60)
    assert "\n" not in brief and len(brief) <= 60 and brief.startswith("#644 (the customer:")


def test_questions_list_screen_groups_by_pod():
    rows = tui.attention_rows(_LIST_STATS, questions_only=True)
    assert [r.kind for r in rows] == ["pod", "question", "pod", "question"]
    assert rows[0].pod["id"] == "b63f.2" and rows[1].question["qid"] == "qad8444"
    for width, height in SIZES:
        screen = tui.questions_list_screen(_LIST_STATS, width, height, selected=1, tick=0)
        assert len(screen) == height and all(vis(line) == width for line in screen)
        text = [strip(line) for line in screen]
        assert "2 open" in text[0] and "2 pod" in text[0]
        assert any("b63f.2" in line and "#644" in line for line in text)
        q_rows = [line for line in text if "QAD8444" in line or "Q40" in line]
        assert len(q_rows) == 2
        assert q_rows[0].lstrip().startswith("▸")
        assert any("Deploy to prod after the staging smoke?" in line for line in text)
        assert not any("1)" in line for line in text)  # options live on the question screen
    empty = [strip(line) for line in tui.questions_list_screen({"questions": []}, 60, 5)]
    assert "no open questions" in "\n".join(empty)


def test_a_opens_the_list_on_this_pods_question_and_enter_opens_it_whole(monkeypatch):
    app, client = _app(monkeypatch)
    try:
        app.selected = 1  # ac0c.1
        app._handle(ord("a"), _LIST_STATS)
        assert app.view == "questions" and app.question_selected == 3  # ac0c's question row
        app._handle(10, _LIST_STATS)  # ⏎
        assert app.view == "question" and app.question_qid == "q40"
        app._handle(27, _LIST_STATS)  # Esc returns to the list, cursor on that question
        assert app.view == "questions" and app.question_selected == 3
        app._handle(ord("k"), _LIST_STATS)  # up onto the first pod's question
        app._handle(ord("k"), _LIST_STATS)
        app._handle(10, _LIST_STATS)
        assert app.question_qid == "qad8444"
        app._handle(ord("2"), _LIST_STATS)
        app._pending.result(timeout=5)
        assert client.answers == [("qad8444", LONG_QUESTION["options"][1])]
        assert app.view == "questions"
        app._handle(27, _LIST_STATS)
        assert app.view == "main"
        app._handle(ord("a"), {"questions": [], "active": []})
        assert app.view == "main" and "no open questions" in strip(app.message)
    finally:
        app.pool.shutdown(wait=False)


def test_questions_list_eject_acts_on_the_asker(monkeypatch):
    app, client = _app(monkeypatch)
    try:
        app._handle(ord("a"), _LIST_STATS)
        app._handle(ord("e"), _LIST_STATS)
        app._pending.result(timeout=5)
        assert client.ejects == [("b63f.2", "ejected from fleet watch")]
    finally:
        app.pool.shutdown(wait=False)


def test_list_cursor_and_open_question_are_in_the_paint_key(monkeypatch):
    """j/k on the list and n/p on a question must repaint — `_key_of` is the cache key.

    Shipping without them made both screens look frozen: the handler moved the
    cursor and the loop animated the chips instead of composing the next row.
    """
    app, _ = _app(monkeypatch)
    try:
        app.view = "questions"
        app.question_selected = 0
        before = app._key_of(_LIST_STATS, False, "")
        app.question_selected = 1
        assert app._key_of(_LIST_STATS, False, "") != before
        app.view = "question"
        app.question_qid = "qad8444"
        on_first = app._key_of(_LIST_STATS, False, "")
        app.question_qid = "q40"
        assert app._key_of(_LIST_STATS, False, "") != on_first
    finally:
        app.pool.shutdown(wait=False)


def test_a_digit_that_is_not_an_option_is_not_sent(monkeypatch):
    app, client = _app(monkeypatch)
    try:
        app.view = "question"
        app.question_qid = "qad8444"
        app._handle(ord("9"), _LIST_STATS)
        assert client.answers == []
        assert "option" in strip(app.message)
        assert app.view == "question"
    finally:
        app.pool.shutdown(wait=False)


# Live-shaped: three corner #1572 questions whose asking pod has left `active`.
_CORNER_Q = {
    "qid": "q90be22",
    "attempt_id": "0c52.1",
    "ts": "2026-09-06T19:00:00+00:00",
    "ttl_s": 14400,
    "q_class": "clarify",
    "summary": (
        "#1572 (selected-parcel highlight gap on Sondermann Park): the route says code-shaped, "
        "but my attempt-3 verification shows no code change executable from this pod can fix the defect."
    ),
    "options": [
        "Decline #1572 as code-unfixable; the real fix is the #1577 archive rebuild — leave "
        "the issue for the data track",
        "Ship the runtime geometry endpoint + client GeoJSON selection layer anyway as a "
        "robustness improvement",
        "Re-route #1572 to the polygon-in-Postgres route (#1245) in a run where "
        "onto/migrations/ is not fenced",
    ],
    "repo": "cornerstone/corner",
    "issue": 1572,
    "run_name": "selected-parcel-highlight-gap",
    "attempt_state": "parked",
}


def test_a_question_without_an_active_pod_still_names_the_corner_issue():
    """Production: 0c52.1 had left `active` and the list read as hex, not #1572."""
    stats = {"now": "2026-09-06T20:00:00+00:00", "questions": [_CORNER_Q], "active": []}
    title = tui.question_title(_CORNER_Q, tui.pods_by_attempt(stats).get("0c52.1"))
    assert title == "#1572 selected-parcel-highlight-gap · other → human"
    listed = "\n".join(strip(line) for line in tui.questions_list_screen(stats, 100, 12))
    assert "#1572" in listed and "Q90BE22" in listed
    assert "0c52.1" not in listed or "#1572" in listed
    screen = tui.question_screen(_CORNER_Q, stats, 120, 24, pod=tui.pods_by_attempt(stats).get("0c52.1"))
    head = strip(screen[0])
    assert "Q90BE22" in head
    assert "selected-parcel-highlight-gap" in head
    assert "cornerstone/corner#1572" in head
    assert "parked" in head
    pane = "\n".join(strip(line) for line in tui.questions_pane(stats, 70, 10))
    assert "#1572" in pane


def test_graph_screen_shows_every_visible_pod_including_a_finished_asker():
    stats = {
        "now": "2026-09-06T20:00:00+00:00",
        "questions": [_CORNER_Q],
        "active": [_pod("0fb3.1", "core-sources-refresh-schedule-is")],
    }
    rows = tui.attention_rows(stats, questions_only=False)
    assert rows[0].kind == "pod" and rows[0].pod["id"] == "0c52.1"
    assert rows[1].kind == "question" and rows[1].question["qid"] == "q90be22"
    assert any(r.kind == "pod" and r.pod["id"] == "0fb3.1" for r in rows)
    text = "\n".join(strip(line) for line in tui.graph_screen(stats, 100, 16, selected=0, tick=0))
    assert "0c52.1" in text and "#1572" in text and "0fb3.1" in text
    assert "Q90BE22" in text
    assert vis(tui.graph_screen(stats, 100, 16)[0]) == 100


def test_g_opens_the_pods_graph_on_the_selected_pod(monkeypatch):
    stats = {
        "questions": [_CORNER_Q],
        "active": [_pod("0fb3.1", "core-sources")],
    }
    app, client = _app(monkeypatch)
    try:
        app.selected = 1  # 0fb3.1 (extras occupy index 0)
        app._handle(ord("g"), stats)
        assert app.view == "graph"
        assert tui.attention_rows(stats)[app.graph_selected].pod["id"] == "0fb3.1"
        app._handle(ord("e"), stats)
        app._pending.result(timeout=5)
        assert client.ejects[0][0] == "0fb3.1"
        app.view = "graph"
        app._handle(ord("g"), stats)
        assert app.view == "main"
    finally:
        app.pool.shutdown(wait=False)


def test_v_toggles_the_visible_mode_on_the_first_press(monkeypatch):
    app, _ = _app(monkeypatch)
    stats = {"active": [_pod(f"run{i}.1", f"Run {i}") for i in range(12)]}
    try:
        assert app.mode == "auto"
        assert tui.row_mode(stats, 214, 20, app.mode)
        app._handle(ord("v"), stats)
        assert app.mode == "tiles"
        tiles = "\n".join(strip(row) for row in tui.compose(stats, {}, 214, 48, mode=app.mode))
        assert "v rows" in tiles
        assert "selected run" not in tiles
        app._handle(ord("v"), stats)
        assert app.mode == "rows"
        assert "selected run" in "\n".join(strip(row) for row in tui.compose(stats, {}, 214, 48, mode=app.mode))
    finally:
        app.pool.shutdown(wait=True)
        app._preview_pool.shutdown(wait=True)


def test_selected_run_missing_session_is_idle_not_a_fault():
    queued = {**_pod("aae5.1", "talk-transcription-over-splits-two"), "state": "queued"}
    stats = {"active": [queued]}
    preview = {"agents": {"available": False, "sessions": [], "incomplete": False},
               "events": [{"kind": "attempt.start", "payload": {"state": "queued"}}]}
    pane = "\n".join(strip(row) for row in tui.selected_pane(stats, 0, preview, 48, 30))
    assert "No session yet" in pane
    assert "unavailable" not in pane
    assert "telemetry" not in pane.lower()
    assert tui.subagent_empty_line({"available": False}) == ("No session yet", "d")
    assert tui.subagent_empty_line({"available": True, "incomplete": True}) == (
        "Some session logs unreadable", "a"
    )
    assert tui.subagent_empty_line({"available": True, "sessions": []}) == ("No subagents", "d")
    assert tui.subagent_empty_line(
        {"available": True, "sessions": [{"depth": 1, "title": "Check tests"}]}
    ) == ("", "d")


def test_selected_run_column_shows_only_highlighted_subagents():
    stats = {"active": [_pod("aaa.1", "First"), _pod("bbb.1", "Second")]}
    preview = {"agents": {"available": True, "sessions": [
        {"id": "root", "depth": 0, "title": "Conductor"},
        {"id": "child", "depth": 1, "title": "Check regression", "activity": "Called tests.run"},
    ]}, "events": []}
    for width, height in ((160, 30), (183, 55), (214, 48), (260, 70)):
        screen = tui.compose(stats, {}, width, height, mode="rows", selected=1, preview=preview)
        assert_block(screen, width)
        extra = tui.preview_width(width, "rows", stats)
        third = "\n".join(strip(row)[width-extra:] for row in screen[1:-1])
        assert "selected run" in third and "bbb.1" in third and "Second" in third
        assert "Check regression" in third and "Called tests.run" in third
        assert "Conductor" not in third and "aaa.1" not in third
        assert all(strip(row)[width-extra-1] == " " for row in screen[1:-1])
    assert tui.preview_width(120, "rows", stats) == 0


@pytest.mark.parametrize("mode", ["rows", "tiles"])
def test_selected_pod_remains_visible_beyond_first_page(mode):
    stats = {"active": [_pod(f"run{i:02d}.1", f"Run {i:02d}") for i in range(75)]}
    rows = tui.pods_pane(stats, 183, 17, mode=mode, selected=70, tick=0)
    assert_block(rows, 183)
    assert "Run 70" in "\n".join(strip(row) for row in rows)


def test_preview_drops_old_selection_and_ignores_a_late_response(monkeypatch):
    from concurrent.futures import Future

    app, _ = _app(monkeypatch)
    old = Future()
    app._preview_future = old
    app._preview_key = ("aaa.1", app.watcher.generation)
    app.preview = {"agents": {"sessions": [{"title": "Old child"}]}}
    app.selected = 1
    try:
        app._refresh_preview(TWO_PODS)
        assert app.preview is None
        old.set_result({"agents": {"sessions": [{"title": "Late old child"}]}})
        app.client.attempt = lambda ident: {"attempt": {"id": ident}}
        app._refresh_preview(TWO_PODS)
        assert app.preview is None
        app._preview_future.result(timeout=2)
        app._refresh_preview(TWO_PODS)
        assert app.preview["attempt"]["id"] == "bbb.1"
    finally:
        app.pool.shutdown(wait=True)
        app._preview_pool.shutdown(wait=True)


def test_question_asker_selection_matches_rows_tiles_and_preview():
    stats = {"active": [_pod("bbb.1", "Running")],
             "questions": [{"id": "q1", "attempt_id": "aaa.1", "attempt_state": "parked",
                            "run_name": "Parked question"}]}
    for mode in ("rows", "tiles"):
        body = "\n".join(strip(row) for row in tui.pods_pane(stats, 183, 20, selected=0, mode=mode))
        assert "Parked question" in body
    pane = "\n".join(strip(row) for row in tui.selected_pane(stats, 0, None, 48, 30))
    assert "aaa.1" in pane and "bbb.1" not in pane
