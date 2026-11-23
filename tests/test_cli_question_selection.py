"""Answer navigation must repaint immediately and submit the highlighted sentence."""

import pytest
from test_cli_tui import _APPROVE_Q, _LIST_STATS, _app

from fleet.cli import tui
from fleet.cli.render import strip, to_curses_segments, vis


@pytest.fixture
def app_client(monkeypatch):
    app, client = _app(monkeypatch, typed=b"my own answer")
    app._open_question(_LIST_STATS, 1)
    yield app, client
    app.pool.shutdown(wait=True)


def test_arrows_select_and_enter_submits_highlighted_option(app_client):
    app, client = app_client
    before = app._key_of(_LIST_STATS, False, "")
    app._handle(tui.curses.KEY_DOWN, _LIST_STATS)
    assert app.question_qid == "q40"
    assert app.option_selected == 1
    assert app._key_of(_LIST_STATS, False, "") != before
    assert client.answers == []
    screen = tui.question_screen(_APPROVE_Q, _LIST_STATS, 80, 20, selected=app.option_selected)
    highlighted = [strip(line).strip() for line in screen if "{c}" in line]
    assert highlighted == ["▸ 2) no"]
    app._handle(10, _LIST_STATS)
    app._pending.result(timeout=5)
    assert client.answers == [("q40", "no")]


def test_answer_navigation_clamps_and_question_navigation_resets(app_client):
    app, _ = app_client
    app._handle(tui.curses.KEY_UP, _LIST_STATS)
    assert app.option_selected == 0
    for _ in range(5):
        app._handle(ord("j"), _LIST_STATS)
    assert app.option_selected == 3  # the final row opens a custom reply
    app._handle(ord("k"), _LIST_STATS)
    assert app.option_selected == 2
    app._handle(ord("p"), _LIST_STATS)
    assert app.question_qid == "qad8444" and app.option_selected == 0
    app._handle(ord("n"), _LIST_STATS)
    assert app.question_qid == "q40" and app.option_selected == 0


def test_selection_resets_when_question_disappears(app_client):
    app, client = app_client
    app._handle(tui.curses.KEY_DOWN, _LIST_STATS)
    stats = {**_LIST_STATS, "questions": [_LIST_STATS["questions"][0]]}
    app._handle(10, stats)
    app._pending.result(timeout=5)
    assert client.answers == [("qad8444", stats["questions"][0]["options"][0])]


def test_list_selection_also_invalidates_paint_cache(app_client):
    app, _ = app_client
    app.view = "questions"
    before = app._key_of(_LIST_STATS, False, "")
    app._handle(tui.curses.KEY_UP, _LIST_STATS)
    assert app._key_of(_LIST_STATS, False, "") != before


def test_type_key_keeps_custom_answers(app_client):
    app, client = app_client
    app._handle(ord("t"), _LIST_STATS)
    app._pending.result(timeout=5)
    assert client.answers == [("q40", "my own answer")]


def test_custom_text_row_is_selectable_and_visible_in_small_viewports(app_client):
    app, client = app_client
    for _ in _APPROVE_Q["options"]:
        app._handle(tui.curses.KEY_DOWN, _LIST_STATS)
    for width, height in ((40, 6), (80, 20)):
        screen = tui.question_screen(_APPROVE_Q, _LIST_STATS, width, height, selected=app.option_selected)
        assert any("▸ 4) Custom text…" in strip(line) for line in screen)
    assert client.answers == []
    app._handle(10, _LIST_STATS)
    app._pending.result(timeout=5)
    assert client.answers == [("q40", "my own answer")]


@pytest.mark.parametrize("key", [ord("4"), ord("t"), ord("/")])
@pytest.mark.parametrize("reply", ["2", "9", "Hold — rerun CI first"])
def test_custom_reply_is_literal_even_when_numeric(app_client, key, reply):
    app, client = app_client
    app.stdscr.typed = reply.encode()
    app._handle(key, _LIST_STATS)
    app._pending.result(timeout=5)
    assert client.answers == [("q40", reply)]


@pytest.mark.parametrize("reply", [b"", b"   "])
def test_empty_custom_reply_leaves_question_open(app_client, reply):
    app, client = app_client
    app.stdscr.typed = reply
    app._handle(ord("4"), _LIST_STATS)
    assert client.answers == []
    assert app.view == "question" and app.question_qid == "q40"


def test_custom_reply_without_offered_options_can_be_numeric(app_client):
    app, client = app_client
    stats = {"questions": [{**_APPROVE_Q, "options": []}]}
    app._open_question(stats, 0)
    app.stdscr.typed = b"42"
    app._handle(10, stats)
    app._pending.result(timeout=5)
    assert client.answers == [("q40", "42")]


def test_many_wrapped_options_scroll_to_the_selected_answer(app_client):
    app, client = app_client
    question = {**_APPROVE_Q, "options": [f"Choice {i}: " + "long description " * 16 for i in range(12)]}
    stats = {"questions": [question]}
    app._open_question(stats, 0)
    for _ in range(11):
        app._handle(tui.curses.KEY_DOWN, stats)
    for width, height in ((60, 10), (100, 20), (214, 48)):
        screen = tui.question_screen(question, stats, width, height, selected=app.option_selected)
        assert len(screen) <= height and all(vis(line) == width for line in screen)
        assert any("▸ 12) Choice 11:" in strip(line) for line in screen)
        selected_rows = [line for line in screen if "{c}" in line]
        assert len(selected_rows) > 1
        assert all(to_curses_segments(line) == [(strip(line), "selection")] for line in selected_rows)
    app._handle(10, stats)
    app._pending.result(timeout=5)
    assert client.answers == [("q40", question["options"][11])]


def test_page_scrolling_reads_all_content_without_changing_answer(app_client, monkeypatch):
    app, _ = app_client
    monkeypatch.setattr(app.stdscr, "getmaxyx", lambda: (12, 60))
    question = {**_APPROVE_Q, "summary": "\n".join(f"Summary line {i}" for i in range(30)),
                "options": ["\n".join(f"Option line {i}" for i in range(50)), "other"]}
    stats = {"questions": [question]}
    app._open_question(stats, 0)
    app._handle(tui.curses.KEY_HOME, stats)
    seen = set()
    for _ in range(30):
        screen = tui.question_screen(question, stats, 60, 11, selected=app.option_selected, scroll=app.question_scroll)
        seen.update(strip(line).strip() for line in screen)
        before = app._key_of(stats, False, "")
        offset = app.question_scroll
        app._handle(tui.curses.KEY_NPAGE, stats)
        if offset == app.question_scroll:
            break
        assert app._key_of(stats, False, "") != before
    assert "Summary line 0" in seen and "Summary line 29" in seen
    assert any("Option line 49" in line for line in seen)
    assert app.option_selected == 0
    app._handle(tui.curses.KEY_PPAGE, stats)
    assert app.question_scroll < offset
    app._handle(tui.curses.KEY_DOWN, stats)
    assert app.option_selected == 1 and app.question_scroll is None


def test_free_text_question_arrows_scroll_and_enter_prompts(app_client, monkeypatch):
    app, client = app_client
    monkeypatch.setattr(app.stdscr, "getmaxyx", lambda: (12, 60))
    question = {**_APPROVE_Q, "summary": "long text " * 100, "options": []}
    stats = {"questions": [question]}
    app._open_question(stats, 0)
    app._handle(tui.curses.KEY_DOWN, stats)
    assert app.question_scroll == 1
    app._handle(tui.curses.KEY_UP, stats)
    assert app.question_scroll == 0
    app._handle(10, stats)
    app._pending.result(timeout=5)
    assert client.answers == [("q40", "my own answer")]


def test_selection_is_visible_without_terminal_colours(app_client):
    app, _ = app_client
    assert app._attr("selection") & tui.curses.A_REVERSE
    assert app._attr("selection") & tui.curses.A_BOLD
