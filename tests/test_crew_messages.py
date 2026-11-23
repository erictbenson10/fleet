"""Crew messages use durable task identities, explicit receipts and bounded pages."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from fleet.mcp_server import build_server
from fleet.mcp_tools import HANDLERS, ToolContext, ToolError
from fleet.model import Policy, State
from fleet.store import Store

REPO = "cornerstone/crew-tests"


@pytest.fixture
async def crew(store: Store, tmp_path: Path):
    parent = await store.create_run(REPO, 101, "feature", title="Combined change")
    backend = await store.create_run(
        REPO,
        101,
        "feature",
        title="Backend",
        parent_run_id=parent.id,
        task_id="backend",
    )
    reviewer = await store.create_run(
        REPO,
        101,
        "review",
        title="Review",
        parent_run_id=parent.id,
        task_id="review",
    )
    foreign = await store.create_run(REPO, 202, "feature", title="Other crew")
    contexts = []
    for run in (parent, backend, reviewer, foreign):
        attempt = await store.create_attempt(run.id, 1, state=State.RUNNING)
        contexts.append(ToolContext(store=store, attempt_id=attempt.id, workdir=tmp_path, repo=REPO, handlers=HANDLERS))
    return contexts


async def send(ctx: ToolContext, recipient: str, text: str = "check the interface", **args):
    return (await ctx.call("crew.send", {"recipient": recipient, "text": text, **args}))["message"]


async def test_addressed_delivery_and_replies_stay_inside_crew(crew):
    parent, backend, reviewer, foreign = crew
    sent = await send(backend, "review")
    assert sent["sender_task_id"] == "backend"
    assert sent["sender_attempt_id"] == backend.attempt_id
    assert (await parent.call("crew.inbox"))["crew_messages"] == []
    assert (await foreign.call("crew.inbox"))["crew_messages"] == []
    read = await reviewer.call("crew.inbox")
    assert [m["id"] for m in read["crew_messages"]] == [sent["id"]]
    receipt = (await backend.call("crew.status", {"message_id": sent["id"]}))["receipts"][0]
    assert receipt["delivered_at"] is not None
    assert receipt["acknowledged_at"] is None
    reply = await send(reviewer, "backend", "interface accepted", reply_to=sent["id"])
    assert reply["thread_id"] == sent["id"]
    assert reply["reply_to"] == sent["id"]
    await reviewer.call("crew.ack", {"message_id": sent["id"]})
    assert (await reviewer.call("crew.inbox"))["crew_messages"] == []
    assert (await reviewer.call("crew.inbox", {"include_acknowledged": True}))["crew_messages"][0]["id"] == sent["id"]
    with pytest.raises(ToolError, match="current crew"):
        await send(backend, foreign.run_id)
    with pytest.raises(ToolError, match="not available"):
        await foreign.call("crew.status", {"message_id": sent["id"]})
    with pytest.raises(ToolError, match="reply target"):
        await send(parent, "backend", reply_to=sent["id"])
    with pytest.raises(ToolError, match="not addressed"):
        await parent.call("crew.ack", {"message_id": sent["id"]})


async def test_retry_redirects_old_pod_address_and_redelivers_unacknowledged(crew, store):
    _, backend, reviewer, _ = crew
    original = await send(backend, reviewer.attempt_id)
    first = await reviewer.call("claims")
    assert [m["id"] for m in first["crew_messages"]] == [original["id"]]
    assert "crew_messages" not in await reviewer.call("claims")
    await store.update_attempt_state(reviewer.attempt_id, State.PARKED)
    new_attempt = await store.create_attempt(reviewer.run_id, 2, state=State.RUNNING)
    replacement = ToolContext(
        store=store, attempt_id=new_attempt.id, workdir=reviewer.workdir, repo=REPO, handlers=HANDLERS
    )
    redirected = await send(backend, reviewer.attempt_id, "sent while replacing old pod")
    delivered = await replacement.call("claims")
    assert [m["id"] for m in delivered["crew_messages"]] == [original["id"], redirected["id"]]
    assert all(m["delivered_attempt_id"] == replacement.attempt_id for m in delivered["crew_messages"])
    await replacement.call("crew.ack", {"message_id": original["id"]})
    await replacement.call("crew.ack", {"message_id": original["id"]})  # idempotent acknowledgment
    pending = (await replacement.call("crew.inbox"))["crew_messages"]
    assert [m["id"] for m in pending] == [redirected["id"]]


async def test_backlog_is_oldest_first_and_no_messages_lost(crew):
    _, backend, reviewer, _ = crew
    ids = [(await send(backend, "review", str(i)))["id"] for i in range(53)]
    seen, cursor = [], 0
    while True:
        page = await reviewer.call("crew.inbox", {"cursor": cursor, "limit": 7})
        seen.extend(m["id"] for m in page["crew_messages"])
        cursor = page["cursor"]
        if not page["has_more"]:
            break
    assert seen == ids
    # A restart before acknowledgment can recover the entire backlog by ID.
    assert len((await reviewer.call("crew.inbox", {"limit": 100}))["crew_messages"]) == 53
    with pytest.raises(ToolError, match="limit"):
        await reviewer.call("crew.inbox", {"limit": 101})


async def test_broadcast_is_crew_scoped_and_separate_from_repo_announce(crew):
    parent, backend, reviewer, foreign = crew
    message = (await backend.call("crew.broadcast", {"text": "schema ready"}))["message"]
    for recipient in (parent, reviewer):
        page = await recipient.call("crew.inbox")
        assert [m["id"] for m in page["crew_messages"]] == [message["id"]]
    assert (await backend.call("crew.inbox"))["crew_messages"] == []
    assert (await foreign.call("crew.inbox"))["crew_messages"] == []
    await backend.call("announce", {"kind": "changing", "text": "shared dependency update"})
    assert any(m["text"] == "shared dependency update" for m in (await foreign.call("inbox"))["messages"])


async def test_read_only_reviewer_can_accept_handoff_without_code_write_permissions(crew, store):
    _, backend, reviewer, _ = crew
    tools = ["crew.send", "crew.inbox", "crew.ack", "crew.respond", "crew.status", "claims"]
    await store.set_policy(reviewer.attempt_id, Policy(tools=tools))
    message = (
        await backend.call(
            "crew.handoff",
            {
                "recipient": "review",
                "summary": "Interface and tests ready",
                "sha": "a" * 40,
                "artifacts": ["git:src/interface.py", "artifact:test-results"],
                "evidence": ["unit tests passed"],
                "unresolved_questions": ["Consumer migration"],
                "acceptance_conditions": ["Verify interface compatibility"],
            },
        )
    )["message"]
    assert message["payload"]["sha"] == "a" * 40
    with pytest.raises(ToolError, match="read this message"):
        await reviewer.call("crew.respond", {"message_id": message["id"], "decision": "accepted", "reason": "checked"})
    await reviewer.call("crew.inbox")
    with pytest.raises(ToolError, match="explicit acceptance"):
        await reviewer.call("crew.ack", {"message_id": message["id"]})
    accepted = await reviewer.call(
        "crew.respond",
        {
            "message_id": message["id"],
            "decision": "accepted",
            "reason": "Verified interface and pinned evidence",
        },
    )
    assert accepted["receipt"]["disposition"] == "accepted"
    assert accepted["receipt"]["acknowledged_at"] is not None
    assert (await store.get_attempt(reviewer.attempt_id)).state == State.RUNNING
    for tool in ("git.commit", "git.push", "gitea.pr.open"):
        with pytest.raises(ToolError, match="denied"):
            await reviewer.call(tool)
    with pytest.raises(ToolError, match="different decision"):
        await reviewer.call(
            "crew.respond", {"message_id": message["id"], "decision": "rejected", "reason": "changed mind"}
        )


async def test_chat_cannot_accept_work_and_invalid_handoff_is_rejected(crew):
    _, backend, reviewer, _ = crew
    chat = await send(backend, "review")
    await reviewer.call("crew.inbox")
    with pytest.raises(ToolError, match="ordinary messages"):
        await reviewer.call("crew.respond", {"message_id": chat["id"], "decision": "accepted", "reason": "ok"})
    with pytest.raises(ToolError, match="full revision SHA"):
        await backend.call("crew.handoff", {"recipient": "review", "summary": "ready", "sha": "main"})
    with pytest.raises(ToolError, match="artifact"):
        await backend.call("crew.handoff", {"recipient": "review", "summary": "ready", "sha": "a" * 40})


async def test_send_idempotency_survives_retries_and_concurrent_requests(crew, store):
    _, backend, reviewer, _ = crew
    args = {"recipient": "review", "client_key": "contract-v1"}
    first, duplicate = await asyncio.gather(
        store.send_crew_message(backend.attempt_id, "contract", **args),
        store.send_crew_message(backend.attempt_id, "contract", **args),
    )
    assert first["id"] == duplicate["id"]
    assert len((await reviewer.call("crew.inbox"))["crew_messages"]) == 1
    await store.update_attempt_state(backend.attempt_id, State.PARKED)
    replacement = await store.create_attempt(backend.run_id, 2, state=State.RUNNING)
    replay = await store.send_crew_message(replacement.id, "contract", **args)
    assert replay["id"] == first["id"]
    with pytest.raises(ValueError, match="different message"):
        await store.send_crew_message(replacement.id, "different contract", **args)


async def test_policy_denial_prevents_automatic_message_delivery(crew, store):
    _, backend, reviewer, _ = crew
    await send(backend, "review")
    await store.set_policy(reviewer.attempt_id, Policy(tools=["claims"]))
    assert "crew_messages" not in await reviewer.call("claims")
    with pytest.raises(ToolError, match="denied"):
        await reviewer.call("crew.inbox")


async def test_human_messages_do_not_overwrite_crew_page(crew, store):
    _, backend, reviewer, _ = crew
    sent = await send(backend, "review")
    await store.add_message(reviewer.attempt_id, "operator note", "operator")
    page = await reviewer.call("crew.inbox")
    assert [m["id"] for m in page["crew_messages"]] == [sent["id"]]
    assert page["messages"][0]["text"] == "operator note"


async def test_registered_tool_schema_contains_crew_advice_and_ci_log_tools(crew):
    parent, *_ = crew
    names = {t.name for t in await build_server(parent).list_tools()}
    assert {
        "crew_send",
        "crew_broadcast",
        "crew_inbox",
        "crew_ack",
        "crew_handoff",
        "crew_respond",
        "crew_status",
        "advice_request",
        "advice_get",
        "ci_logs",
    } <= names


async def test_handoff_can_target_dependency_before_its_pod_exists(crew, store):
    parent, backend, _, _ = crew
    await store.initialize_crew(parent.run_id, [{"id": "integration"}])
    handoff = (
        await backend.call(
            "crew.handoff",
            {
                "recipient": "integration",
                "summary": "Output ready for later integration",
                "sha": "b" * 40,
                "artifacts": ["branch:backend"],
                "acceptance_conditions": ["Run combined tests"],
            },
        )
    )["message"]
    assert handoff["recipient_task_id"] == "integration"
    child = await store.create_run(
        REPO,
        101,
        "feature",
        parent_run_id=parent.run_id,
        task_id="integration",
    )
    await store.update_crew_task(parent.run_id, "integration", state="running", child_run_id=child.id)
    attempt = await store.create_attempt(child.id, 1, state=State.RUNNING)
    integration = ToolContext(store=store, attempt_id=attempt.id, workdir=backend.workdir, repo=REPO, handlers=HANDLERS)
    page = await integration.call("crew.inbox")
    assert [m["id"] for m in page["crew_messages"]] == [handoff["id"]]
    result = await integration.call(
        "crew.respond",
        {
            "message_id": handoff["id"],
            "decision": "rejected",
            "reason": "Combined tests exposed incompatibility",
        },
    )
    assert result["receipt"]["disposition"] == "rejected"
    status = await backend.call("crew.status", {"message_id": handoff["id"]})
    assert status["receipts"][0]["reason"] == "Combined tests exposed incompatibility"


async def test_nested_advisor_has_stable_address_within_root_crew(crew, store):
    parent, backend, _, _ = crew
    child = await store.create_run(REPO, 101, "__advisor__", parent_run_id=backend.run_id, task_id="advisor-abcd")
    attempt = await store.create_attempt(child.id, 1, state=State.RUNNING)
    advisor = ToolContext(store=store, attempt_id=attempt.id, workdir=backend.workdir, repo=REPO, handlers=HANDLERS)
    sent = await send(parent, "backend/advisor-abcd", "Read the shared interface")
    page = await advisor.call("crew.inbox")
    assert page["crew_id"] == parent.run_id
    assert page["task_id"] == "backend/advisor-abcd"
    assert [m["id"] for m in page["crew_messages"]] == [sent["id"]]


async def test_legacy_human_inbox_does_not_skip_backlog(crew, store):
    _, _, reviewer, _ = crew
    for i in range(47):
        await store.add_message(reviewer.attempt_id, str(i), "operator")
    seen = []
    for _ in range(3):
        result = await reviewer.call("claims")
        seen.extend(m["text"] for m in result["messages"])
    assert seen == [str(i) for i in range(47)]


async def test_pause_rejects_crew_send_before_any_message_is_persisted(crew, store):
    _, backend, reviewer, _ = crew
    await store.set_policy(backend.attempt_id, Policy(paused=True))
    with pytest.raises(ToolError, match="paused"):
        await send(backend, "review")
    assert (await reviewer.call("crew.inbox"))["crew_messages"] == []


async def test_pause_during_call_finishes_current_handler_then_stops(crew, store):
    _, backend, _, _ = crew
    ran = []

    async def in_flight(ctx, args):
        await store.set_policy(ctx.attempt_id, Policy(paused=True))
        ran.append("completed")
        return {"ok": True}

    backend.handlers = {**HANDLERS, "in-flight": in_flight}
    with pytest.raises(ToolError, match="paused"):
        await backend.call("in-flight")
    assert ran == ["completed"]
    events = await store.list_events(backend.attempt_id, kind="tool.call")
    assert events[0].payload["ran"] is True
    with pytest.raises(ToolError, match="paused"):
        await backend.call("in-flight")
    assert ran == ["completed"]


@pytest.mark.parametrize(
    "control, reason", [({"paused": True}, "crew paused"), ({"cancelled": True}, "crew cancelled")]
)
async def test_crew_controls_prevent_child_tool_side_effects(crew, store, control, reason):
    parent, backend, reviewer, _ = crew
    await store.kv_set(f"crew.control:{parent.run_id}", control)
    with pytest.raises(ToolError, match=reason):
        await send(backend, "review")
    page = await store.crew_inbox(reviewer.attempt_id)
    assert page["messages"] == []


async def test_dependency_handoff_requires_acceptance_of_exact_sha(crew, store):
    _, backend, reviewer, _ = crew
    await store.set_run_overrides(reviewer.run_id, {"crew_inputs": {"backend": "a" * 40}})
    assert (await store.pending_input_handoffs(reviewer.run_id))[0]["reason"] == "missing pinned handoff"
    old = (
        await backend.call(
            "crew.handoff",
            {
                "recipient": "review",
                "summary": "older output",
                "sha": "b" * 40,
                "artifacts": ["branch:backend"],
                "acceptance_conditions": ["inspect"],
            },
        )
    )["message"]
    await reviewer.call("crew.inbox")
    await reviewer.call("crew.respond", {"message_id": old["id"], "decision": "accepted", "reason": "old checked"})
    assert await store.pending_input_handoffs(reviewer.run_id)
    current = (
        await backend.call(
            "crew.handoff",
            {
                "recipient": "review",
                "summary": "current output",
                "sha": "a" * 40,
                "artifacts": ["branch:backend"],
                "acceptance_conditions": ["inspect"],
            },
        )
    )["message"]
    await reviewer.call("crew.inbox")
    assert (await store.pending_input_handoffs(reviewer.run_id))[0]["message_id"] == current["id"]
    await reviewer.call(
        "crew.respond", {"message_id": current["id"], "decision": "accepted", "reason": "current checked"}
    )
    assert await store.pending_input_handoffs(reviewer.run_id) == []
