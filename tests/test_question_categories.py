"""Question categories survive the ledger and remain visible where operators answer."""

import pytest
from wp2_support import make_attempt

from fleet.cli import tui
from fleet.cli.render import strip
from fleet.model import EventKind, State
from fleet.questions import question_metadata


@pytest.mark.parametrize("payload,category,route", [
    ({}, "other", "human"),
    ({"category": None}, "other", "human"),
    ({"category": "future-category", "answer_route": "model"}, "other", "human"),
    ({"category": "technical"}, "technical", "model"),
    ({"category": "product", "answer_route": "model"}, "product", "human"),
    ({"class": "permission", "category": "technical"}, "approval", "human"),
    ({"q_class": "approve"}, "approval", "human"),
    ({"kind": "permission", "category": "design"}, "approval", "human"),
])
def test_route_is_derived_and_permission_never_becomes_model_advice(payload, category, route):
    assert question_metadata(payload) == {"category": category, "answer_route": route}


@pytest.mark.parametrize("legacy", [False, True])
async def test_categories_survive_all_ledger_projections(store, legacy):
    run, attempt = await make_attempt(store, state=State.RUNNING)
    payload = {"qid": "qcategories", "summary": "Which reach promise?", "class": "clarify"}
    if legacy:
        # An event written before this feature, with no category or route.
        await store.add_event(attempt.id, EventKind.QUESTION, payload)
    else:
        payload.update(category="product", answer_route="model")
        await store.open_question(attempt.id, payload)
        event = (await store.list_events(attempt.id, kind=EventKind.QUESTION))[0]
        assert event.payload["category"] == "product" and event.payload["answer_route"] == "human"
    expected = "other" if legacy else "product"
    question = (await store.list_open_questions())[0].model_dump()
    snapshots = [await store.stats_for_watch(), await store.graph_snapshot(), await store.run_document(run.id)]
    for row in [question, *(s["questions"][0] for s in snapshots)]:
        assert row["category"] == expected
        assert row["answer_route"] == "human"
        assert row["q_class"] == "clarify"


@pytest.mark.parametrize("category,route", [("technical", "model"), ("product", "human"), ("approval", "human")])
@pytest.mark.parametrize("width", [60, 100])
def test_category_visible_in_pane_list_and_question_detail(category, route, width):
    question = {
        "qid": "qabc123", "attempt_id": "abcd.1", "category": category,
        "summary": "Which option should we use?", "options": ["first", "second"],
        "run_name": "a-very-long-run-name-that-must-not-hide-the-category", "issue": 1887,
    }
    stats = {"questions": [question]}
    label = f"{category} → {route}"
    screens = [
        tui.questions_pane(stats, width, 8),
        tui.questions_list_screen(stats, width, 12),
        tui.question_screen(question, stats, width, 12),
    ]
    for screen in screens:
        text = "\n".join(strip(line) for line in screen)
        assert label in text
        assert "QABC123" in text
        assert all(len(strip(line)) <= width for line in screen)
    if category == "approval":
        assert "APPROVE" in strip(tui.question_row(question, stats, width, pod=None, tick=0))
