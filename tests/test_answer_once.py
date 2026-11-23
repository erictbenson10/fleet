"""A question is answered once, and the lesson lookup has an index.

`answer_question` used to accept a second answer for a qid that already had
one, write a duplicate `answer` event and report success — so which answer the
fleet acted on depended on which event a reader happened to see
(cornerstone/fleet#69). The second half of this file covers the partial index
`list_recent_lessons` needs (cornerstone/fleet#99): it runs at every attempt
start and filters `payload->>'area'` across the whole event log.
"""

from __future__ import annotations

import asyncpg
import pytest

from fleet.model import EventKind
from fleet.store import TTL_ANSWER_BY, AlreadyAnswered, Store


async def _question(store: Store, summary: str = "merge?", issue: int = 69) -> tuple[str, str]:
    run = await store.create_run("cornerstone/corner", issue, "bugfix")
    attempt = await store.create_attempt(run.id)
    qid = await store.open_question(attempt.id, {"class": "permission", "summary": summary})
    return qid, attempt.id


# --------------------------------------------------------------------- #69


async def test_a_second_answer_is_refused_and_names_the_standing_one(store: Store):
    qid, _ = await _question(store)
    assert await store.answer_question(qid, "yes", by="operator") is True

    with pytest.raises(AlreadyAnswered) as caught:
        await store.answer_question(qid, "no", by="someone-else")

    exc = caught.value
    assert exc.qid == qid and exc.answer == "yes" and exc.by == "operator"
    assert "already answered by operator" in str(exc) and "yes" in str(exc)


async def test_the_refused_answer_writes_nothing(store: Store):
    qid, attempt_id = await _question(store)
    await store.answer_question(qid, "yes", by="operator")
    with pytest.raises(AlreadyAnswered):
        await store.answer_question(qid, "no", by="someone-else")

    answers = [e for e in await store.list_events(attempt_id=attempt_id, kind="answer")]
    assert [e.payload["answer"] for e in answers] == ["yes"]
    assert [e.payload["by"] for e in answers] == ["operator"]


async def test_an_unknown_qid_is_still_false_not_a_conflict(store: Store):
    assert await store.answer_question("missing", "yes", by="operator") is False


async def test_two_questions_do_not_block_each_other(store: Store):
    first, _ = await _question(store)
    second, _ = await _question(store, summary="rebase?", issue=70)
    assert await store.answer_question(first, "yes", by="operator") is True
    assert await store.answer_question(second, "no", by="operator") is True


# --------------------------------------------------------------------- #99


async def test_the_lesson_index_exists_and_is_partial(pg_url: str):
    conn = await asyncpg.connect(pg_url)
    try:
        definition = await conn.fetchval(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = 'fleet' AND indexname = 'events_lesson_area'"
        )
    finally:
        await conn.close()
    assert definition is not None, "events_lesson_area is missing; schema.sql did not apply"
    assert "kind = 'lesson'" in definition
    assert "payload ->> 'area'" in definition.replace("->>", " ->> ").replace("  ", " ")


async def test_the_lesson_lookup_plans_on_the_index(store: Store, pg_url: str):
    """The point of the index is the plan, so the plan is what is asserted."""
    run = await store.create_run("cornerstone/corner", 99, "bugfix")
    attempt = await store.create_attempt(run.id)
    for i in range(20):
        await store.add_event(attempt.id, EventKind.LESSON, {"area": "cli", "text": f"lesson {i}"})

    conn = await asyncpg.connect(pg_url)
    try:
        # Postgres will read 20 rows sequentially whatever the index says, so
        # the planner is told to prefer the index the way it would at real
        # volume; without the index this plan does not exist at all.
        await conn.execute("SET enable_seqscan = off")
        plan = await conn.fetch(
            """
            EXPLAIN SELECT e.id FROM fleet.events e
            JOIN fleet.attempts a ON a.id = e.attempt_id
            JOIN fleet.runs r ON r.id = a.run_id
            WHERE e.kind = 'lesson' AND e.payload->>'area' = $1 AND r.repo = $2
            ORDER BY e.id DESC LIMIT 5
            """,
            "cli",
            "cornerstone/corner",
        )
    finally:
        await conn.close()
    assert "events_lesson_area" in "\n".join(r["QUERY PLAN"] for r in plan)


async def test_list_recent_lessons_still_returns_newest_first(store: Store):
    run = await store.create_run("cornerstone/corner", 99, "bugfix")
    attempt = await store.create_attempt(run.id)
    for i in range(3):
        await store.add_event(attempt.id, EventKind.LESSON, {"area": "cli", "text": f"lesson {i}"})
    await store.add_event(attempt.id, EventKind.LESSON, {"area": "daemon", "text": "elsewhere"})

    rows = await store.list_recent_lessons("cli", "cornerstone/corner", limit=2)
    assert [e.payload["text"] for e in rows] == ["lesson 2", "lesson 1"]


async def test_a_human_may_answer_after_a_ttl_expiry(store: Store):
    """The expiry marker is bookkeeping, so the human who follows it is the first answer.

    `Sentinel._answer_for` already refuses to hand `(expired)` to a pod; the
    store must not turn that marker into a lock on the question.
    """
    qid, _ = await _question(store, issue=169)
    assert await store.answer_question(qid, "(expired)", by=TTL_ANSWER_BY) is True
    assert await store.answer_question(qid, "yes, merge it", by="operator") is True

    with pytest.raises(AlreadyAnswered) as caught:
        await store.answer_question(qid, "no", by="customer")
    assert caught.value.by == "operator"


async def test_a_second_expiry_cannot_land_on_a_standing_answer(store: Store):
    qid, _ = await _question(store, issue=269)
    await store.answer_question(qid, "(expired)", by=TTL_ANSWER_BY)
    with pytest.raises(AlreadyAnswered):
        await store.answer_question(qid, "(expired)", by=TTL_ANSWER_BY)
