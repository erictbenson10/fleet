"""Finished attempts leave question history, never actionable prompts or synthetic answers."""

import asyncio

import pytest

from fleet import store as ledger
from fleet.cli.client import FleetError, PgClient
from fleet.cli.graph import flow_document, render_flow
from fleet.cli.render import strip
from fleet.model import EventKind, State
from fleet.store import FINISHED_STATES, AlreadyAnswered


async def question(store):
    run = await store.create_run("cornerstone/corner", 1337, "bugfix")
    attempt = await store.create_attempt(run.id)
    qid = await store.open_question(attempt.id, {"summary": "push this commit?", "options": ["yes", "no"]})
    return run, attempt, qid


@pytest.mark.parametrize("state", FINISHED_STATES)
async def test_finished_attempt_archives_questions_without_answering(store, state):
    run, attempt, qid = await question(store)
    await store.update_attempt_state(attempt.id, state)
    assert await store.list_open_questions() == []
    assert await store.list_events(attempt.id, kind=EventKind.ANSWER) == []
    archived = (await store.list_events(attempt.id, kind=EventKind.QUESTION))[0]
    assert archived.payload["qid"] == qid
    assert archived.payload["summary"] == "push this commit?"
    assert archived.payload["options"] == ["yes", "no"]
    assert archived.payload["answered"] is False
    assert archived.payload["archived"] is True
    assert archived.payload["archive_reason"] == f"attempt {state}"
    assert archived.payload["archived_at"]
    with pytest.raises(ledger.QuestionArchived):
        await store.answer_question(qid, "yes", by="operator")
    with pytest.raises(ledger.QuestionArchived):
        await store.open_question(attempt.id, {"summary": "late tool call"})
    doc = await store.run_document(run.id)
    assert doc["questions"][0]["archived"] is True
    assert "archived" in "\n".join(strip(line) for line in render_flow(doc, 120))
    assert "archived" in str(flow_document(doc))


async def test_replacement_records_successor_and_keeps_new_question_actionable(store):
    run, attempt, qid = await question(store)
    await store.update_attempt_state(attempt.id, State.PARKED)
    original = (await store.list_events(attempt.id, kind="question"))[0]
    replacement = await store.create_attempt(run.id, 2)
    new_qid = await store.open_question(replacement.id, {"summary": "new decision"})
    archived = (await store.list_events(attempt.id, kind="question"))[0]
    assert archived.payload["superseded_by"] == replacement.id
    assert archived.payload["archive_reason"] == "superseded"
    assert archived.payload["archived_at"] == original.payload["archived_at"]
    assert [q.qid for q in await store.list_open_questions()] == [new_qid]
    # Restarting an old attempt must not resurrect its previous questions.
    await store.update_attempt_state(attempt.id, State.QUEUED)
    assert [q.qid for q in await store.list_open_questions()] == [new_qid]
    with pytest.raises(ledger.QuestionArchived):
        await store.answer_question(qid, "yes")
    with pytest.raises(ledger.QuestionArchived):
        await store.open_question(attempt.id, {"summary": "old process still asking"})


async def test_replacement_archives_even_if_old_attempt_was_not_marked_finished(store):
    run, attempt, _ = await question(store)
    replacement = await store.create_attempt(run.id, 2)
    assert await store.list_open_questions() == []
    archived = (await store.list_events(attempt.id, kind="question"))[0]
    assert archived.payload["superseded_by"] == replacement.id


async def test_legacy_stale_questions_hidden_then_archived_idempotently(store):
    run, attempt, qid = await question(store)
    # Reproduce records written before lifecycle archival existed.
    async with store.transaction() as conn:
        await conn.execute("UPDATE fleet.attempts SET state = 'parked' WHERE id = $1", attempt.id)
    assert await store.list_open_questions() == []  # hidden even before the next tick
    with pytest.raises(ledger.QuestionArchived):
        await store.answer_question(qid, "yes")
    assert await store.archive_stale_questions() == 1
    assert await store.archive_stale_questions() == 0
    assert (await store.run_document(run.id))["questions"][0]["archived"] is True
    assert await store.list_events(attempt.id, kind="answer") == []


async def test_backfill_records_replacement_for_legacy_question(store):
    run, attempt, _ = await question(store)
    replacement = await store.create_attempt(run.id, 2)
    async with store.transaction() as conn:
        await conn.execute(
            "UPDATE fleet.events SET payload = payload - 'archived' - 'archived_at' - 'archive_reason' "
            "- 'superseded_by' WHERE attempt_id = $1 AND kind = 'question'", attempt.id,
        )
    assert await store.list_open_questions() == []
    assert await store.archive_stale_questions() == 1
    archived = (await store.list_events(attempt.id, kind="question"))[0]
    assert archived.payload["superseded_by"] == replacement.id


async def test_live_global_and_answered_questions_are_preserved(store):
    _, attempt, qid = await question(store)
    global_qid = await store.open_question(None, {"summary": "fleet-wide decision"})
    assert await store.archive_stale_questions() == 0
    assert {q.qid for q in await store.list_open_questions()} == {qid, global_qid}
    await store.answer_question(qid, "no", by="operator")
    await store.update_attempt_state(attempt.id, State.DONE)
    payload = (await store.list_events(attempt.id, kind="question"))[0].payload
    assert payload["answered"] is True and not payload.get("archived")
    with pytest.raises(AlreadyAnswered):
        await store.answer_question(qid, "yes", by="customer")
    assert [q.qid for q in await store.list_open_questions()] == [global_qid]


async def test_completion_and_question_archival_rollback_together(store):
    _, attempt, qid = await question(store)
    with pytest.raises(RuntimeError, match="rollback"):
        async with store.transaction():
            await store.update_attempt_state(attempt.id, State.DONE)
            assert await store.list_open_questions() == []
            raise RuntimeError("rollback")
    assert [q.qid for q in await store.list_open_questions()] == [qid]
    assert (await store.get_attempt(attempt.id)).state is State.QUEUED


async def test_answer_racing_completion_is_either_answered_or_archived(store):
    _, attempt, qid = await question(store)
    results = await asyncio.gather(
        store.update_attempt_state(attempt.id, State.DONE),
        store.answer_question(qid, "yes", by="operator"),
        return_exceptions=True,
    )
    assert not isinstance(results[0], Exception)
    assert results[1] is True or isinstance(results[1], ledger.QuestionArchived)
    assert await store.list_open_questions() == []
    payload = (await store.list_events(attempt.id, kind="question"))[0].payload
    answers = await store.list_events(attempt.id, kind="answer")
    assert bool(payload.get("archived")) != bool(answers)


async def test_pg_client_rejects_archived_answer_clearly(store, pg_url):
    _, attempt, qid = await question(store)
    await store.update_attempt_state(attempt.id, State.DONE)
    client = PgClient(pg_url)
    try:
        with pytest.raises(FleetError, match="archived"):
            client.answer(qid, "yes", "operator")
    finally:
        client.close()
