"""A pod may lengthen its own question, never shorten it below the floor.

One pod passed `ttl_s: 1` to `ask`. The question expired a second later — before
any human could have seen it — and the attempt parked itself with "question
q5c0170 unanswered after 1s", while `questions.human_ttl_s` said four hours
(cornerstone/fleet#75). The clamp lives in one function so the MCP tool path and
the sentinel's hook path cannot disagree about it.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from wp2_support import REPO, make_attempt

from fleet.config import QuestionsConfig, resolve_question_ttl
from fleet.mcp_tools import HANDLERS
from fleet.mcp_tools.context import ToolContext
from fleet.mcp_tools.flow_ops import ask, request_approval
from fleet.model import EventKind, State
from fleet.store import Store

FLOOR = 600
HUMAN = 14_400


# ------------------------------------------------------------------ the rule


@pytest.mark.parametrize(
    ("requested", "effective"),
    [
        (1, FLOOR),  # the incident
        (0, HUMAN),  # "no opinion" is not a request for zero
        (None, HUMAN),
        (599, FLOOR),
        (FLOOR, FLOOR),
        (7200, 7200),  # a pod may wait longer than the floor
        (86_400, 86_400),
    ],
)
def test_the_floor_only_ever_raises_a_pod_supplied_ttl(requested: int | None, effective: int):
    asked, got = resolve_question_ttl(requested, default_s=HUMAN, min_s=FLOOR)
    assert got == effective
    assert asked == (requested or HUMAN)


def test_a_negative_ttl_is_a_request_to_expire_immediately_and_is_refused():
    assert resolve_question_ttl(-5, default_s=HUMAN, min_s=FLOOR) == (-5, FLOOR)


def test_an_unasked_ttl_leaves_the_configured_value_exactly_as_written():
    """The floor guards against the *pod*, not against the operator's own config."""
    assert resolve_question_ttl(None, default_s=0, min_s=FLOOR) == (0, 0)
    assert QuestionsConfig(human_ttl_s=30, min_ttl_s=FLOOR).ttl_for(None) == (30, 30)


def test_the_defaults_are_the_documented_ones():
    q = QuestionsConfig()
    assert (q.human_ttl_s, q.min_ttl_s) == (HUMAN, FLOOR)


# --------------------------------------------------------------- the MCP path


@pytest.fixture
async def ctx(store: Store, tmp_path: Path) -> ToolContext:
    _, attempt = await make_attempt(store, state=State.RUNNING)
    return ToolContext(
        store=store,
        attempt_id=attempt.id,
        workdir=tmp_path,
        repo=REPO,
        issue=1,
        handlers=HANDLERS,
        answer_poll_s=0.02,
        question_ttl_s=HUMAN,
        question_min_ttl_s=FLOOR,
    )


async def _question_payload(ctx: ToolContext) -> dict:
    """Wait for the question the blocked tool opened, then answer it."""
    for _ in range(500):
        events = await ctx.store.list_events(ctx.attempt_id, kind=EventKind.QUESTION, limit=5)
        if events:
            payload = dict(events[0].payload)
            assert await ctx.answer(str(payload["qid"]), "yes", by="operator")
            return payload
        await asyncio.sleep(0.01)
    raise AssertionError("no question was opened")


@pytest.mark.parametrize(("requested", "effective"), [(1, FLOOR), (None, HUMAN), (7200, 7200)])
async def test_ask_records_what_was_requested_and_what_it_honoured(
    ctx: ToolContext, requested: int | None, effective: int
):
    args = {"summary": "header or footer?", "options": ["a", "b"]}
    if requested is not None:
        args["ttl_s"] = requested
    asking = asyncio.create_task(ask(ctx, args))
    payload = await _question_payload(ctx)
    assert (await asking)["answered"] is True

    assert payload["ttl_s"] == effective
    assert payload["ttl_effective"] == effective
    assert payload["ttl_requested"] == (requested or HUMAN)


async def test_request_approval_is_clamped_the_same_way(ctx: ToolContext):
    asking = asyncio.create_task(request_approval(ctx, {"draft": "drop the column", "ttl_s": 1}))
    payload = await _question_payload(ctx)
    await asking
    assert payload["class"] == "permission"
    assert (payload["ttl_requested"], payload["ttl_effective"]) == (1, FLOOR)


async def test_a_clamped_question_is_still_open_long_after_the_ttl_it_asked_for(ctx: ToolContext):
    """The incident itself: `ttl_s: 1` must not park the attempt a second later."""
    asking = asyncio.create_task(ask(ctx, {"summary": "anyone there?", "ttl_s": 1}))
    for _ in range(500):
        if await ctx.store.list_open_questions():
            break
        await asyncio.sleep(0.01)
    await asyncio.sleep(1.2)  # well past the 1s the pod asked for
    open_now = await ctx.store.list_open_questions()
    assert len(open_now) == 1 and open_now[0].ttl_s == FLOOR
    assert not asking.done()
    assert await ctx.answer(open_now[0].qid, "yes")
    assert (await asking)["answered"] is True
