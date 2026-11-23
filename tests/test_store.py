"""Ledger tests. Acceptance §10.1 (idempotent migrate) and §10.4 (branch uniqueness)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from fleet.db.migrate import migrate
from fleet.model import EventKind, FailureClass, ModelRef, Outcome, Policy, Route, State, Tier
from fleet.store import BranchConflict, RunConflict, Store, StoreError, priority_label_rank, waiting_priority


async def _run(store: Store, issue: int = 1, repo: str = "cornerstone/corner"):
    return await store.create_run(repo, issue, "bugfix")


# ------------------------------------------------------------------ acceptance 1


async def test_migrate_is_idempotent(pg_url: str):
    """§10.1 — `fleet db migrate` twice changes nothing and raises nothing."""
    await migrate(pg_url)
    await migrate(pg_url)
    conn = await asyncpg.connect(pg_url)
    try:
        tables = {
            r["tablename"]
            for r in await conn.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'fleet'")
        }
        indexes = {
            r["indexname"]
            for r in await conn.fetch("SELECT indexname FROM pg_indexes WHERE schemaname = 'fleet'")
        }
    finally:
        await conn.close()
    assert {"models", "routes", "runs", "attempts", "events", "kv"} <= tables
    assert {"runs_open_per_issue", "attempts_active_branch"} <= indexes


async def test_migrate_adds_the_merit_ledger_columns(pg_url: str):
    """13b — the phase-2 ledger keys exist from phase 1, on old and fresh DBs alike."""
    await migrate(pg_url)
    conn = await asyncpg.connect(pg_url)
    try:
        # A database that predates the columns (and the ledger views): drop
        # them, then migrate again. `fleet.credits` depends on `fleet.merit`,
        # so both pin the key columns and both have to go first.
        await conn.execute("DROP VIEW IF EXISTS fleet.credits")
        await conn.execute("DROP VIEW IF EXISTS fleet.merit")
        await conn.execute(
            "ALTER TABLE fleet.attempts "
            "DROP COLUMN IF EXISTS prompt_version, DROP COLUMN IF EXISTS effort, DROP COLUMN IF EXISTS area"
        )
        await conn.execute("ALTER TABLE fleet.models DROP COLUMN IF EXISTS group_name")
        await migrate(pg_url)
        await migrate(pg_url)  # and the ALTERs are themselves idempotent
        attempt_cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'fleet' AND table_name = 'attempts'"
            )
        }
        model_cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'fleet' AND table_name = 'models'"
            )
        }
    finally:
        await conn.close()
    assert {"prompt_version", "effort", "area"} <= attempt_cols
    assert "group_name" in model_cols


async def test_migrate_adds_the_session_log_column(pg_url: str):
    """Issue 13 — the transcript path column exists on old and fresh DBs alike."""
    await migrate(pg_url)
    conn = await asyncpg.connect(pg_url)
    try:
        # A database that predates the column: drop it, then migrate again.
        await conn.execute("ALTER TABLE fleet.attempts DROP COLUMN IF EXISTS session_log")
        await migrate(pg_url)
        await migrate(pg_url)  # and the ALTER itself is idempotent
        cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'fleet' AND table_name = 'attempts'"
            )
        }
    finally:
        await conn.close()
    assert "session_log" in cols


async def test_migrate_preserves_data(pg_url: str, store: Store):
    run = await _run(store, issue=4242)
    await migrate(pg_url)
    assert (await store.get_run(run.id)) is not None


# ------------------------------------------------------------------------ runs


async def test_new_run_id_is_four_hex(store: Store):
    rid = await store.new_run_id()
    assert len(rid) == 4
    int(rid, 16)


async def test_create_run_writes_a_run_start_event(store: Store):
    run = await _run(store, issue=7)
    assert run.state is State.QUEUED
    kinds = [e.kind for e in await store.list_events()]
    assert str(EventKind.RUN_START) in kinds


async def test_one_open_run_per_issue(store: Store):
    await _run(store, issue=11)
    with pytest.raises(RunConflict):
        await _run(store, issue=11)


async def test_closing_a_run_frees_the_issue(store: Store):
    first = await _run(store, issue=12)
    await store.set_run_state(first.id, State.DONE)
    second = await _run(store, issue=12)
    assert second.id != first.id
    assert (await store.get_run(first.id)).closed_at is not None


async def test_list_runs_open_only(store: Store):
    a = await _run(store, issue=21)
    await _run(store, issue=22)
    await store.set_run_state(a.id, State.PARKED)
    assert {r.id for r in await store.list_runs(open_only=True)} == {
        r.id for r in await store.list_runs(open_only=False)
    } - {a.id}


async def test_latest_run_is_the_newest_run_for_the_issue(store: Store):
    """#235 — what last worked an issue, open or closed, in one query."""
    repo = "cornerstone/corner"
    first = await _run(store, issue=27)
    await store.set_run_state(first.id, State.PARKED)
    second = await _run(store, issue=27)
    third = await _run(store, issue=28)

    assert (await store.latest_run(repo, 27)) is not None
    assert (await store.latest_run(repo, 27)).id == second.id
    # A closed run is still the answer; the open one simply is the newest.
    await store.set_run_state(second.id, State.PARKED)
    assert (await store.latest_run(repo, 27)).id == second.id
    # Another issue's run never leaks in.
    assert (await store.latest_run(repo, 28)).id == third.id
    assert await store.latest_run(repo, 99) is None


# --------------------------------------------------------------------- attempts


async def test_attempt_ids_and_numbering(store: Store):
    run = await _run(store, issue=31)
    first = await store.create_attempt(run.id)
    second = await store.create_attempt(run.id)
    assert first.id == f"{run.id}.1"
    assert second.id == f"{run.id}.2"
    assert (await store.next_attempt_n(run.id)) == 3


async def test_attempt_carries_the_merit_ledger_keys(store: Store):
    """13b — prompt_version/effort/area round-trip, and a later stamp never overwrites."""
    run = await _run(store, issue=131)
    attempt = await store.create_attempt(
        run.id, 1, prompt_version="fix@0badcafe", effort="high", area="client"
    )
    assert (attempt.prompt_version, attempt.effort, attempt.area) == ("fix@0badcafe", "high", "client")
    assert (await store.get_attempt(attempt.id)).area == "client"

    # A blank attempt is filled in; an already-stamped one is left alone.
    blank = await store.create_attempt(run.id, 2)
    assert (blank.prompt_version, blank.effort, blank.area) == (None, None, None)
    stamped = await store.stamp_attempt(blank.id, prompt_version="fix@0badcafe", area="ingest")
    assert (stamped.prompt_version, stamped.effort, stamped.area) == ("fix@0badcafe", None, "ingest")
    kept = await store.stamp_attempt(attempt.id, prompt_version="critic@deadbeef", area="ingest")
    assert (kept.prompt_version, kept.area) == ("fix@0badcafe", "client")
    assert (await store.stamp_attempt("no.such", area="x")) is None


async def test_record_session_log_round_trips(store: Store):
    """Issue 13 — the transcript path is persisted and read back on `Attempt`."""
    run = await _run(store, issue=1313)
    att = await store.create_attempt(run.id, 1)
    assert (await store.get_attempt(att.id)).session_log is None

    recorded = await store.record_session_log(att.id, "/tmp/dsh-home/sessions/s1.jsonl")
    assert recorded is not None
    assert recorded.session_log == "/tmp/dsh-home/sessions/s1.jsonl"
    assert (await store.get_attempt(att.id)).session_log == "/tmp/dsh-home/sessions/s1.jsonl"

    # A later attempt of the same `n` overwrites the path.
    overwritten = await store.record_session_log(att.id, "/tmp/dsh-home/sessions/s2.jsonl")
    assert overwritten is not None
    assert overwritten.session_log == "/tmp/dsh-home/sessions/s2.jsonl"


async def test_record_session_log_unknown_attempt_is_none(store: Store):
    assert await store.record_session_log("no.such", "/tmp/x.jsonl") is None


async def test_update_attempt_state_mirrors_run_and_writes_event(store: Store):
    run = await _run(store, issue=32)
    att = await store.create_attempt(run.id, branch="fix/issue-32")
    await store.update_attempt_state(att.id, State.RUNNING)
    assert (await store.get_run(run.id)).state is State.RUNNING
    assert (await store.get_attempt(att.id)).started_at is not None

    done = await store.update_attempt_state(
        att.id, State.DONE, outcome=Outcome.DONE, reason="merged and smoked"
    )
    assert done.ended_at is not None
    assert done.outcome is Outcome.DONE
    closed = await store.get_run(run.id)
    assert closed.state is State.DONE and closed.closed_at is not None
    kinds = [e.kind for e in await store.list_events(attempt_id=att.id)]
    assert str(EventKind.ATTEMPT_END) in kinds


async def test_failure_transition_writes_a_failure_event(store: Store):
    run = await _run(store, issue=33)
    att = await store.create_attempt(run.id)
    await store.update_attempt_state(
        att.id, State.QUEUED, failure_class=FailureClass.INFRA, reason="clone failed"
    )
    events = await store.list_events(attempt_id=att.id, kind=EventKind.FAILURE)
    assert events and events[0].payload["failure_class"] == "infra"
    assert (await store.get_attempt(att.id)).failure_class is FailureClass.INFRA


async def test_clear_failure_keeps_a_new_reason(store: Store):
    run = await _run(store, issue=34)
    att = await store.create_attempt(run.id)
    await store.update_attempt_state(att.id, State.QUEUED, failure_class=FailureClass.TASK, reason="old")
    refreshed = await store.update_attempt_state(att.id, State.QUEUED, reason="retrying", clear_failure=True)
    assert refreshed.failure_class is None
    assert refreshed.reason == "retrying"


async def test_reason_is_truncated(store: Store):
    run = await _run(store, issue=35)
    att = await store.create_attempt(run.id)
    updated = await store.update_attempt_state(att.id, State.PARKED, reason="x" * 900)
    assert len(updated.reason) == 500


async def test_update_unknown_attempt_raises(store: Store):
    with pytest.raises(StoreError):
        await store.update_attempt_state("nope.1", State.RUNNING)


# ------------------------------------------------------------------ acceptance 4


async def test_two_attempts_cannot_be_active_on_one_branch(store: Store):
    """§10.4 — the partial unique index is the guard; the second claim is refused."""
    run_a = await _run(store, issue=41)
    run_b = await _run(store, issue=42)
    branch = "fix/issue-41-shared"

    first = await store.create_attempt(run_a.id, branch=branch)
    await store.update_attempt_state(first.id, State.RUNNING)

    second = await store.create_attempt(run_b.id, branch=branch)
    with pytest.raises(BranchConflict):
        await store.update_attempt_state(second.id, State.RUNNING)

    # the refusal left the loser untouched, and the winner still owns the branch
    assert (await store.get_attempt(second.id)).state is State.QUEUED
    assert (await store.get_attempt(first.id)).state is State.RUNNING


async def test_branch_frees_when_the_holder_finishes(store: Store):
    run_a = await _run(store, issue=43)
    run_b = await _run(store, issue=44)
    branch = "fix/issue-43"
    first = await store.create_attempt(run_a.id, branch=branch)
    await store.update_attempt_state(first.id, State.RUNNING)
    await store.update_attempt_state(first.id, State.PARKED)

    second = await store.create_attempt(run_b.id, branch=branch)
    await store.update_attempt_state(second.id, State.RUNNING)
    assert (await store.get_attempt(second.id)).state is State.RUNNING


async def test_creating_a_second_running_attempt_on_a_branch_is_refused(store: Store):
    run_a = await _run(store, issue=45)
    run_b = await _run(store, issue=46)
    branch = "fix/issue-45"
    await store.create_attempt(run_a.id, branch=branch, state=State.RUNNING)
    with pytest.raises(BranchConflict):
        await store.create_attempt(run_b.id, branch=branch, state=State.RUNNING)


# ----------------------------------------------------------------- transactions


async def test_transaction_rolls_back_the_event_with_the_change(store: Store):
    run = await _run(store, issue=51)
    att = await store.create_attempt(run.id)
    before = len(await store.list_events(limit=500))
    with pytest.raises(RuntimeError, match="boom"):
        async with store.transaction():
            await store.update_attempt_state(att.id, State.RUNNING)
            raise RuntimeError("boom")
    assert (await store.get_attempt(att.id)).state is State.QUEUED
    assert len(await store.list_events(limit=500)) == before


# --------------------------------------------------------------- policy, tokens


async def test_policy_round_trip_and_event(store: Store):
    run = await _run(store, issue=61)
    att = await store.create_attempt(run.id)
    assert (await store.get_policy(att.id)) == Policy()

    await store.set_policy(att.id, Policy(tools=["git.status"], paused=True, tier_ceiling=Tier.IC), by="operator")
    pol = await store.get_policy(att.id)
    assert pol.paused and pol.tools == ["git.status"] and pol.tier_ceiling is Tier.IC
    assert not pol.allows("git.status")  # paused beats the allowlist

    events = await store.list_events(attempt_id=att.id, kind=EventKind.POLICY)
    assert events[0].payload["by"] == "operator"


async def test_add_tokens_accumulates_and_bills_the_tier(store: Store):
    await store.upsert_model(ModelRef(name="m-ic", endpoint="http://x/v1", tier=Tier.IC, ctx_tokens=262144))
    run = await _run(store, issue=62)
    att = await store.create_attempt(run.id, model_name="m-ic")
    await store.add_tokens(att.id, 100, 20, 5)
    updated = await store.add_tokens(att.id, 1, 2, 3)
    assert (updated.tokens_in, updated.tokens_out, updated.tokens_cache) == (101, 22, 8)
    # The bill is new input plus output (#105): (100-5)+20, then max(1-3,0)+2.
    # The old bill (100+20+5 + 1+2+3 = 131) charged the cached part of the
    # re-sent prompt twice.
    assert await store.budget_today("ic") == 117
    assert await store.budget_today("review") == 0


async def test_add_tokens_bills_new_input_and_weights_in(store: Store):
    """cornerstone/fleet#105: the gate charged the re-sent prompt at full price.

    `cache` is a *part* of `in` (the prefix cache re-serves it), so the bill is
    `in - cache + out`; until dsh puts `cached_tokens` on the wire, a local
    fleet weights `in` down with `budgets.input_weight`. The raw numbers stay
    on the event, only `total` is what the gate sums.
    """
    await store.upsert_model(ModelRef(name="m-ic", endpoint="http://x/v1", tier=Tier.IC, ctx_tokens=262144))
    run = await _run(store, issue=63)
    att = await store.create_attempt(run.id, model_name="m-ic")
    await store.add_tokens(att.id, 1_000_000, 100, 900_000)
    assert await store.budget_today("ic") == 100_100
    event = (await store.list_events(attempt_id=att.id, kind=EventKind.BUDGET))[-1]
    assert (event.payload["in"], event.payload["out"], event.payload["cache"]) == (1_000_000, 100, 900_000)
    assert event.payload["total"] == 100_100

    run2 = await _run(store, issue=64)
    att2 = await store.create_attempt(run2.id, model_name="m-ic")
    await store.add_tokens(att2.id, 1_000_000, 0, 0, input_weight=0.2)
    assert await store.budget_today("ic") == 100_100 + 200_000


# ------------------------------------------------------------- routes and models


async def test_upsert_route_is_a_correction_not_a_duplicate(store: Store):
    await store.upsert_route(
        Route(
            repo="cornerstone/corner",
            issue=71,
            labels_seen=["bug"],
            workflow="bugfix",
            change_class="code-shaped",
            owner="agent",
            required_evidence=["tests-red-green"],
            decided_by="triage:rules",
        )
    )
    await store.upsert_route(
        {
            "repo": "cornerstone/corner",
            "issue": 71,
            "labels_seen": ["bug", "migration"],
            "workflow": "bugfix",
            "change_class": "human-only",
            "risk": ["migration"],
            "owner": "human",
            "required_evidence": [],
            "decided_by": "human:operator",
        }
    )
    routes = await store.list_routes("cornerstone/corner")
    assert len(routes) == 1
    assert routes[0].owner == "human" and routes[0].risk == ["migration"]
    assert (await store.get_route("cornerstone/corner", 71)).change_class == "human-only"


async def test_model_upsert_and_probe_cache(store: Store):
    await store.upsert_model(ModelRef(name="q", endpoint="http://vllm:8002/v1", tier=Tier.IC, ctx_tokens=262144))
    await store.upsert_model(ModelRef(name="o", endpoint="http://litellm:4000", tier=Tier.REVIEW, ctx_tokens=200000))
    assert [m.name for m in await store.list_models()] == ["o", "q"]
    assert [m.name for m in await store.list_models(tier="ic")] == ["q"]

    probed = await store.record_probe("q", True)
    assert probed.probe_ok is True and probed.probed_at is not None
    # a re-upsert must not silently wipe the cached probe result
    again = await store.upsert_model(ModelRef(name="q", endpoint="http://vllm:8002/v1", tier=Tier.IC, ctx_tokens=1))
    assert again.probe_ok is True


async def test_model_group_name_round_trips(store: Store):
    """One row per deployment; `group_name` is what ties them into a logical model."""
    await store.upsert_model(
        ModelRef(name="q@a", group_name="q", endpoint="http://vllm:8001/v1", tier=Tier.IC, ctx_tokens=262144)
    )
    await store.upsert_model(
        ModelRef(name="solo", endpoint="http://vllm:8003/v1", tier=Tier.IC, ctx_tokens=262144)
    )
    assert (await store.get_model("q@a")).group_name == "q"
    assert (await store.get_model("solo")).group_name is None
    # an upsert is a correction, so a re-declared group wins
    moved = await store.upsert_model(
        ModelRef(name="q@a", group_name="q-next", endpoint="http://vllm:8001/v1", tier=Tier.IC, ctx_tokens=262144)
    )
    assert moved.group_name == "q-next"


# -------------------------------------------------------------- questions and kv


async def test_question_lifecycle(store: Store):
    run = await _run(store, issue=81)
    att = await store.create_attempt(run.id)
    qid = await store.open_question(att.id, {"class": "permission", "summary": "merge?", "options": ["yes", "no"]})

    open_qs = await store.list_open_questions()
    assert [q.qid for q in open_qs] == [qid]
    assert open_qs[0].q_class == "permission" and open_qs[0].options == ["yes", "no"]
    assert open_qs[0].repo == "cornerstone/corner"
    assert open_qs[0].issue == 81
    assert open_qs[0].attempt_state is not None

    assert await store.answer_question(qid, "yes", by="operator") is True
    assert await store.list_open_questions() == []
    assert await store.answer_question("missing", "yes", by="operator") is False


async def test_kv_round_trip(store: Store):
    assert await store.kv_get("paused", False) is False
    await store.kv_set("paused", True)
    assert await store.kv_get("paused") is True
    await store.kv_set("labels:cornerstone/corner:9", ["bug", "ui"])
    assert await store.kv_get("labels:cornerstone/corner:9") == ["bug", "ui"]


# ------------------------------------------------------------------- watch stats


async def test_list_events_filters(store: Store):
    run = await _run(store, issue=91)
    att = await store.create_attempt(run.id)
    await store.add_event(att.id, EventKind.TOOL_CALL, {"tool": "git.status", "ok": True})
    await store.add_event(None, EventKind.BUDGET, {"tier": "ic", "total": 5})

    assert len(await store.list_events(attempt_id=att.id)) >= 2
    assert [e.payload["tool"] for e in await store.list_events(kind=EventKind.TOOL_CALL)] == ["git.status"]
    assert await store.list_events(since=datetime.now(UTC) + timedelta(minutes=1)) == []
    assert len(await store.list_events(limit=1)) == 1


async def test_stats_for_watch_shape(store: Store):
    await store.upsert_model(ModelRef(name="q", endpoint="http://vllm:8002/v1", tier=Tier.IC, ctx_tokens=262144))
    run = await _run(store, issue=101)
    att = await store.create_attempt(run.id, branch="fix/issue-101", model_name="q")
    await store.set_lease(att.id, "fleet-1", 90, ctx_reserve=262144)
    await store.add_tokens(att.id, 1000, 500, 0)
    await store.add_event(att.id, EventKind.VERDICT, {"verdict": "held", "reason": "no tests"})
    await store.add_event(att.id, EventKind.MERGE, {"run": run.id})
    await store.open_question(att.id, {"summary": "which branch?"})

    stats = await store.stats_for_watch()
    assert stats["counts"]["running"] == 1
    assert len(stats["tokens_per_min"]) == 120
    assert sum(stats["tokens_per_min"]) == 1500
    assert len(stats["heat_24h"]["merged"]) == 24 and stats["heat_24h"]["merged"][-1] == 1
    assert stats["kv_reserved"] == {"q": 262144} and stats["seqs"] == {"q": 1}
    assert stats["budget_today"] == {"ic": 1500}
    assert [q["summary"] for q in stats["questions"]] == ["which branch?"]
    assert stats["questions"][0]["repo"] == "cornerstone/corner"
    assert stats["questions"][0]["issue"] == 101
    assert [h["verdict"] for h in stats["held"]] == ["held"]
    assert stats["funnel"]["merged"] == 1
    assert [a["id"] for a in stats["active"]] == [att.id]
    assert stats["active"][0]["repo"] == "cornerstone/corner"
    assert stats["active"][0]["last_event"]["kind"] is not None
    assert len(stats["events"]) == 7  # last 10, capped by what exists
    assert stats["paused"] is False


async def test_stats_counts_failures_and_parked(store: Store):
    run = await _run(store, issue=102)
    att = await store.create_attempt(run.id)
    await store.update_attempt_state(att.id, State.QUEUED, failure_class=FailureClass.INFRA, reason="dns")
    await store.update_attempt_state(att.id, State.PARKED, failure_class=FailureClass.TASK, reason="no changes")
    stats = await store.stats_for_watch()
    assert stats["failures_today"] == {"infra": 1, "task": 1}
    assert stats["heat_24h"]["infra"][-1] == 1
    assert [p["attempt"] for p in stats["parked"]] == [att.id]


async def test_stats_for_watch_surfaces_gate_warnings(store: Store):
    """#304 — a gate that passed with a warning is counted, not left in a bool."""
    run = await _run(store, issue=1001)
    att = await store.create_attempt(run.id)
    clean = {"name": "schema", "ok": True, "detail": "1 facts", "warned": False}
    warned = {"name": "evidence-in-text", "ok": True, "detail": "no pages/ text layer", "warned": True}
    await store.add_event(att.id, EventKind.ARTIFACT, {"path": "/a", "delivered": True, "gates": [clean, warned]})
    await store.add_event(att.id, EventKind.ARTIFACT, {"path": "/b", "delivered": True, "gates": [clean]})

    rows = (await store.stats_for_watch())["gate_warnings"]
    assert len(rows) == 1, "the clean artifact contributes nothing"
    assert rows[0]["attempt"] == att.id and rows[0]["run"] == run.id
    assert rows[0]["gates"] == ["evidence-in-text"]


# -------------------------------------------------- the waiting-on-you flag (#140)


async def test_waiting_parked_counts_actionable_only(store: Store):
    """#140 — a parked row waits only while it is the run's last word and the run has not moved on.

    Superseded (a later attempt exists) and run-moved-on (a sibling is live)
    parks are history: rendered, but out of the count.
    """
    superseded = await _run(store, issue=6101)
    a1 = await store.create_attempt(superseded.id)
    await store.update_attempt_state(
        a1.id, State.PARKED, failure_class=FailureClass.MODEL, reason="superseded by attempt 2"
    )
    await store.create_attempt(superseded.id)  # the retry: a later attempt

    moved_on = await _run(store, issue=6102)
    b1 = await store.create_attempt(moved_on.id)
    await store.update_attempt_state(
        b1.id, State.PARKED, failure_class=FailureClass.MODEL, reason="superseded by attempt 2"
    )
    b2 = await store.create_attempt(moved_on.id, state=State.RUNNING)  # a live sibling

    waiting_run = await _run(store, issue=6103)
    c1 = await store.create_attempt(waiting_run.id)
    await store.update_attempt_state(c1.id, State.PARKED, failure_class=FailureClass.TASK, reason="no changes produced")

    stats = await store.stats_for_watch()
    assert stats["waiting"]["parked"] == 1
    assert stats["waiting"]["total"] == 1
    assert [p["attempt"] for p in stats["parked"] if p["waiting"]] == [c1.id]
    assert {p["attempt"] for p in stats["parked"] if not p["waiting"]} == {a1.id, b1.id}
    assert b2.id not in {p["attempt"] for p in stats["parked"]}


async def test_parked_advice_for_an_ended_requester_is_not_blocked(store: Store):
    """An advice job parks on its deadline or token cap; once its requester has
    ended nothing can act on it, so it must not inflate the blocked count."""
    parent = await _run(store, issue=6201)
    pa = await store.create_attempt(parent.id)
    await store.update_attempt_state(pa.id, State.DECLINED, reason="already fixed")
    await store.set_run_state(parent.id, State.DECLINED)
    orphan = await store.create_run("cornerstone/corner", 6201, "__advisor__", parent_run_id=parent.id)
    oa = await store.create_attempt(orphan.id)
    await store.update_attempt_state(oa.id, State.PARKED, reason="advisor queue deadline exceeded")
    await store.set_run_state(orphan.id, State.PARKED)

    live_parent = await _run(store, issue=6202)
    await store.create_attempt(live_parent.id, state=State.RUNNING)
    child = await store.create_run("cornerstone/corner", 6202, "__advisor__", parent_run_id=live_parent.id)
    ca = await store.create_attempt(child.id)
    await store.update_attempt_state(ca.id, State.PARKED, reason="token budget exceeded")
    await store.set_run_state(child.id, State.PARKED)

    stats = await store.stats_for_watch()
    waiting = {p["attempt"] for p in stats["parked"] if p["waiting"]}
    assert oa.id not in waiting
    assert ca.id in waiting


async def test_waiting_held_counts_only_held_on_the_latest_attempt(store: Store):
    """#140 — `advisory` is out of the flag entirely; a held verdict on a superseded attempt is history."""
    advisory_run = await _run(store, issue=6201)
    a = await store.create_attempt(advisory_run.id)
    await store.update_attempt_state(a.id, State.PARKED, failure_class=FailureClass.TASK, reason="reviewed")
    await store.add_event(a.id, EventKind.VERDICT, {"verdict": "advisory", "reason": "no reviewer configured"})

    held_run = await _run(store, issue=6202)
    b = await store.create_attempt(held_run.id)
    await store.update_attempt_state(b.id, State.PARKED, reason="held for corrections")
    await store.add_event(b.id, EventKind.VERDICT, {"verdict": "held", "reason": "missing an edge case"})

    superseded_run = await _run(store, issue=6203)
    c1 = await store.create_attempt(superseded_run.id)
    await store.add_event(c1.id, EventKind.VERDICT, {"verdict": "held", "reason": "missing an edge case"})
    await store.update_attempt_state(
        c1.id, State.PARKED, failure_class=FailureClass.MODEL, reason="superseded by attempt 2"
    )
    await store.create_attempt(superseded_run.id)  # the run moved on

    stats = await store.stats_for_watch()
    assert stats["waiting"]["held"] == 1
    assert [h["attempt"] for h in stats["held"] if h["waiting"]] == [b.id]
    # the advisory row stays rendered for the history pane, just out of the flag
    assert {h["attempt"] for h in stats["held"] if not h["waiting"]} == {a.id, c1.id}
    assert stats["waiting"]["parked"] == 1  # only the advisory run's park still waits


async def test_waiting_rows_remain_actionable_after_one_day(store: Store):
    """An unresolved park remains actionable regardless of its age."""

    run = await _run(store, issue=6301)
    att = await store.create_attempt(run.id)
    await store.update_attempt_state(
        att.id, State.PARKED, failure_class=FailureClass.TASK, reason="no changes produced"
    )
    assert (await store.stats_for_watch())["waiting"]["parked"] == 1

    ended = datetime.now(UTC) - timedelta(hours=25)
    started = ended - timedelta(hours=1)
    async with store.pool.acquire() as conn:
        await conn.execute(
            "UPDATE fleet.attempts SET ended_at = $1, started_at = $2 WHERE id = $3",
            ended,
            started,
            att.id,
        )
    stats = await store.stats_for_watch()
    assert stats["waiting"]["parked"] == 1
    assert [p["waiting"] for p in stats["parked"]] == [True]
    assert len(stats["parked"]) == 1, "unresolved work remains rendered and counted"

# ------------------------------------------------------- waiting rows (issue 141)


def test_waiting_priority_orders_the_kind_then_the_label():
    # The kind of blocker dominates: a low-priority blocker still beats a
    # high-priority landable row, which beats a high-priority nit.
    assert waiting_priority("blocking", ["priority:high"]) == 10
    assert waiting_priority("blocking", ["bug"]) == 9, "no label: the documented medium fallback"
    assert waiting_priority("blocking", ["priority:low"]) == 8
    assert waiting_priority("landable", ["priority:high"]) == 6
    assert waiting_priority("landable", ["bug"]) == 5
    assert waiting_priority("informational", ["priority:high"]) == 2
    assert waiting_priority("informational", ["bug"]) == 1
    assert waiting_priority("blocking", ["priority:low"]) > waiting_priority("landable", ["priority:high"])


def test_priority_label_rank_reads_labels_seen():
    assert priority_label_rank(["bug", "priority:high"]) == 2
    assert priority_label_rank(["bug", "priority:low"]) == 0
    assert priority_label_rank(["bug"]) == 1, "an issue with no label gets the fallback, not an error"
    assert priority_label_rank(None) == 1, "no route row at all is the same as no label"
    assert priority_label_rank(["priority:HIGH"]) == 2, "labels match case-insensitively"
    assert priority_label_rank({"priority:low": {}}) == 0, "a dict of labels reads by its keys"
    assert priority_label_rank(["priority:low", "priority:high"]) == 2, "both labels: the higher rank wins"


async def test_held_rows_carry_the_issue_priority_label(store: Store):
    """#141: the `priority:*` label the route saw rides on every held row."""
    for issue, labels in ((201, ["bug", "priority:high"]), (202, ["bug", "priority:low"]), (203, ["bug"])):
        route = await store.upsert_route(
            Route(
                repo="cornerstone/corner",
                issue=issue,
                labels_seen=labels,
                workflow="bugfix",
                change_class="code-shaped",
                decided_by="triage:rules",
            )
        )
        run = await store.create_run("cornerstone/corner", issue, "bugfix", route_id=route.id)
        att = await store.create_attempt(run.id)
        await store.add_event(att.id, EventKind.VERDICT, {"verdict": "held", "reason": "needs eyes"})

    held = (await store.stats_for_watch())["held"]
    assert len(held) == 3
    by_issue = {h["issue"]: h for h in held}
    assert all(h["tier"] == "blocking" for h in held)
    assert by_issue[201]["priority"] == 10, "blocking + priority:high"
    assert by_issue[203]["priority"] == 9, "blocking + no label: the medium fallback"
    assert by_issue[202]["priority"] == 8, "blocking + priority:low"
    assert held[0]["issue"] == 201, "highest priority first"
    assert [h["priority"] for h in held] == sorted((h["priority"] for h in held), reverse=True)

    # An advisory on a priority:high issue is still only informational.
    route = await store.upsert_route(
        Route(
            repo="cornerstone/corner",
            issue=204,
            labels_seen=["priority:high"],
            workflow="bugfix",
            change_class="code-shaped",
            decided_by="triage:rules",
        )
    )
    run = await store.create_run("cornerstone/corner", 204, "bugfix", route_id=route.id)
    att = await store.create_attempt(run.id)
    await store.add_event(att.id, EventKind.VERDICT, {"verdict": "advisory", "reason": "minor"})
    held = (await store.stats_for_watch())["held"]
    advisory = next(h for h in held if h["issue"] == 204)
    assert advisory["tier"] == "informational" and advisory["priority"] == 2
    assert held[-1]["issue"] == 204, "an advisory sorts below every held verdict"


async def test_parked_rows_carry_tier_and_priority(store: Store):
    """#141: a parked run with an open PR is landable; a failed one is not."""

    async def park(issue: int, labels: list[str], reason: str, *, push: bool = False, merge: bool = False) -> str:
        route = await store.upsert_route(
            Route(
                repo="cornerstone/corner",
                issue=issue,
                labels_seen=labels,
                workflow="bugfix",
                change_class="code-shaped",
                decided_by="triage:rules",
            )
        )
        run = await store.create_run("cornerstone/corner", issue, "bugfix", route_id=route.id)
        att = await store.create_attempt(run.id, branch=f"fix/issue-{issue}")
        await store.update_attempt_state(att.id, State.RUNNING)
        if push:
            await store.add_event(att.id, EventKind.PUSH, {"branch": f"fix/issue-{issue}", "pr": issue})
        if merge:
            await store.update_attempt_state(att.id, State.MERGED)
            await store.add_event(att.id, EventKind.MERGE, {"pr": issue})
        await store.update_attempt_state(att.id, State.PARKED, failure_class=FailureClass.TASK, reason=reason)
        return att.id

    landable = await park(301, ["priority:high"], "fingerprint seen twice", push=True)
    withheld = await park(302, ["bug"], "merge withheld: CI still red")
    merged = await park(303, ["bug"], "smoke failed: nothing to smoke", push=True, merge=True)
    failed = await park(304, ["priority:low"], "no changes produced")

    parked = (await store.stats_for_watch())["parked"]
    by_attempt = {p["attempt"]: p for p in parked}
    assert by_attempt[landable]["tier"] == "landable"
    assert by_attempt[landable]["priority"] == 6, "landable + priority:high"
    assert by_attempt[withheld]["tier"] == "landable", "a withheld merge has an open PR by definition"
    assert by_attempt[withheld]["priority"] == 5, "landable + no label: the medium fallback"
    assert by_attempt[merged]["tier"] == "informational", "already merged: nothing left to land"
    assert by_attempt[merged]["priority"] == 1
    assert by_attempt[failed]["tier"] == "informational"
    assert by_attempt[failed]["priority"] == 0, "informational + priority:low"
    assert [p["attempt"] for p in parked] == [landable, withheld, merged, failed]


async def test_waiting_tie_breaks_to_the_longest_wait(store: Store):
    """#141: equal priority sorts oldest first, so a burning TTL floats up."""
    for issue in (501, 502):
        route = await store.upsert_route(
            Route(
                repo="cornerstone/corner",
                issue=issue,
                labels_seen=["priority:high"],
                workflow="bugfix",
                change_class="code-shaped",
                decided_by="triage:rules",
            )
        )
        run = await store.create_run("cornerstone/corner", issue, "bugfix", route_id=route.id)
        att = await store.create_attempt(run.id)
        await store.add_event(att.id, EventKind.VERDICT, {"verdict": "held", "reason": "needs eyes"})

    # Backdate the 501 verdict an hour, so the tie is broken by how long the
    # row has been waiting, not by the order the verdicts were inserted.
    async with store.pool.acquire() as conn:
        await conn.execute(
            "UPDATE fleet.events SET ts = ts - interval '1 hour' WHERE id = "
            "(SELECT e.id FROM fleet.events e JOIN fleet.attempts a ON a.id = e.attempt_id "
            "JOIN fleet.runs r ON r.id = a.run_id WHERE e.kind = 'verdict' AND r.issue = 501)"
        )

    held = (await store.stats_for_watch())["held"]
    by_issue = {h["issue"]: h for h in held}
    assert by_issue[501]["priority"] == by_issue[502]["priority"] == 10
    assert held[0]["issue"] == 501, "equal priority: the longest-waiting row comes first"
    assert held[1]["issue"] == 502


# ------------------------------------------------------------- run name (slug)


async def test_run_name_from_title(store: Store):
    run = await store.create_run(
        "cornerstone/corner", 1130, "bugfix", title="The report button on the package page is dead"
    )
    assert run.name == "the-report-button-on-the-package-page-is"
    assert (await store.get_run(run.id)).name == run.name


async def test_run_name_explicit_and_default(store: Store):
    named = await store.create_run("cornerstone/corner", 1131, "bugfix", name="dead-package-report-button")
    assert named.name == "dead-package-report-button"
    fallback = await store.create_run("cornerstone/corner", 1132, "bugfix")
    assert fallback.name == "issue-1132"


async def test_stats_active_rows_carry_name_and_activity(store: Store):
    run = await store.create_run("cornerstone/corner", 1133, "bugfix", title="Dead package-report button")
    att = await store.create_attempt(run.id, branch="fix/issue-1133", state=State.RUNNING)
    await store.add_event(att.id, EventKind.LEASE, {"action": "acquire"})
    await store.add_event(
        att.id, EventKind.TOOL_CALL, {"tool": "tests.run", "ok": True, "args": {"against": "branch"}}
    )
    await store.add_event(att.id, EventKind.LEASE, {"action": "heartbeat"})

    row = (await store.stats_for_watch())["active"][0]
    assert row["name"] == "dead-package-report-button"
    # a heartbeat is not activity — the last real tool call is
    assert row["activity"] == "Running tests.run against branch"
    assert row["last_event"]["kind"] == "lease"


async def test_activity_falls_back_to_the_last_event(store: Store):
    run = await store.create_run("cornerstone/corner", 1134, "bugfix", title="No tools yet")
    att = await store.create_attempt(run.id, state=State.RUNNING)
    row = (await store.stats_for_watch())["active"][0]
    assert row["activity"] == "Entered running"
    assert att.id == row["id"]


async def test_stats_for_watch_ignores_finished_attempts_for_activity(store: Store):
    """A finished attempt's event log must not drown the live pod's last_event."""
    done_run = await store.create_run("cornerstone/corner", 1135, "bugfix", title="already merged")
    done = await store.create_attempt(done_run.id, state=State.RUNNING)
    await store.add_event(done.id, EventKind.TOOL_CALL, {"tool": "git.commit", "ok": True})
    await store.update_attempt_state(done.id, State.DONE, outcome=Outcome.DONE, reason="merged")

    live_run = await store.create_run("cornerstone/corner", 1136, "bugfix", title="still running")
    live = await store.create_attempt(live_run.id, state=State.RUNNING)
    await store.add_event(
        live.id, EventKind.TOOL_CALL, {"tool": "tests.run", "ok": True, "args": {"against": "branch"}}
    )

    stats = await store.stats_for_watch()
    assert [a["id"] for a in stats["active"]] == [live.id]
    assert stats["active"][0]["activity"] == "Running tests.run against branch"
    assert done.id not in {a["id"] for a in stats["active"]}


# ------------------------------------------------- contested claims (spec §6a)


async def _attempt_running(store: Store, issue: int, branch: str):
    run = await store.create_run("cornerstone/corner", issue, "bugfix")
    att = await store.create_attempt(run.id, 1, state=State.RUNNING, branch=branch, harness="fake")
    return run, att


async def test_stats_for_watch_surfaces_contested_claims(store: Store):
    """§6a — the panel's `⚑ contested` flag is computed from active claim overlap.

    An attempt with an active claim whose glob overlaps an active claim of a
    different attempt is contested; one claiming a disjoint path is not.
    """
    _, a = await _attempt_running(store, 51, "fix/issue-51-a")
    b_run, b = await _attempt_running(store, 52, "fix/issue-52-b")
    _, c = await _attempt_running(store, 53, "fix/issue-53-c")

    await store.add_claim(a.id, "cornerstone/corner", "client/src/**", note="restyling the map")
    await store.add_claim(b.id, "cornerstone/corner", "client/src/campaign/**", note="second page")
    await store.add_claim(c.id, "cornerstone/corner", "ingest/**")

    stats = await store.stats_for_watch()
    contested = stats["contested"]
    assert set(contested) == {a.id, b.id}, "the overlapping pair is contested, the third is not"
    assert {p["attempt"] for p in contested[a.id]} == {b.id}
    assert {p["attempt"] for p in contested[b.id]} == {a.id}
    partner = contested[a.id][0]
    assert partner["run"] == b_run.id
    assert partner["name"] == b_run.name
    assert partner["path_glob"] == "client/src/campaign/**"

    flagged = {row["id"]: row["contested"] for row in stats["active"]}
    assert flagged[a.id] is True and flagged[b.id] is True
    assert flagged[c.id] is False


async def test_contested_claims_ignores_released_and_other_repos(store: Store):
    """A released claim drops out of the flag; a same-named glob in another repo never overlaps."""
    _, a = await _attempt_running(store, 61, "fix/issue-61-a")
    _, b = await _attempt_running(store, 62, "fix/issue-62-b")
    await store.add_claim(a.id, "cornerstone/corner", "client/src/**")
    await store.add_claim(b.id, "cornerstone/other", "client/src/**")
    assert (await store.stats_for_watch())["contested"] == {}

    await store.add_claim(b.id, "cornerstone/corner", "client/src/**", contested=True)
    assert set((await store.stats_for_watch())["contested"]) == {a.id, b.id}
    await store.release_claims(b.id)
    assert (await store.stats_for_watch())["contested"] == {}


# ----------------------------------------------- pure helpers behind the panel


@pytest.mark.parametrize(
    ("title", "expected"),
    [
        ("Dead package-report button", "dead-package-report-button"),
        ("  Fix   the __init__ crash!  ", "fix-the-init-crash"),
        ("Café résumé encoding", "cafe-resume-encoding"),
        ("", ""),
        ("!!!", ""),
        ("A" * 60, "a" * 40),
    ],
)
def test_slugify(title: str, expected: str):
    from fleet.model import slugify

    assert slugify(title) == expected


def test_slugify_truncates_on_a_word_boundary():
    from fleet.model import slugify

    slug = slugify("the report button on the package page is completely dead")
    assert len(slug) <= 40
    assert not slug.endswith("-")
    assert slug.split("-")[-1] in {"is", "page", "completely"}


@pytest.mark.parametrize(
    ("kind", "payload", "expected"),
    [
        ("tool.call", {"tool": "tests.run", "args": {"against": "branch"}}, "Running tests.run against branch"),
        ("tool.call", {"tool": "git.commit", "args": {"paths": ["a.py", "b.py"]}}, "Committed 2 files"),
        ("tool.call", {"tool": "git.commit", "args": {"paths": ["a.py"]}}, "Committed 1 file"),
        ("tool.call", {"tool": "git.commit"}, "Committed changes"),
        ("tool.call", {"tool": "git.push", "ok": False, "error": "denied"}, "Pushed the branch — failed: denied"),
        ("tool.call", {"tool": "something.new"}, "Called something.new"),
        ("question", {"qid": "q41", "class": "P3 clarify"}, "Asked Q41 (P3 clarify)"),
        ("answer", {"qid": "q41"}, "Answered Q41"),
        ("evidence", {"type": "tests-red-green", "ok": True}, "Recorded evidence tests-red-green"),
        ("evidence", {"type": "build-log", "ok": False}, "Evidence build-log failed"),
        ("failure", {"failure_class": "infra"}, "Failed (infra)"),
        ("verdict", {"verdict": "held"}, "Review held"),
        ("budget", {"total": 12345}, "Spent 12,345 tokens"),
        ("merge", {}, "Merged"),
        (None, None, ""),
    ],
)
def test_activity_phrase(kind, payload, expected):
    from fleet.model import activity_phrase

    assert activity_phrase(kind, payload) == expected


async def test_paid_usage_is_not_discounted_by_local_input_weight(store: Store):
    await store.upsert_model(ModelRef(name="paid", endpoint="http://paid", tier=Tier.REVIEW, ctx_tokens=200000))
    run = await _run(store, issue=65)
    att = await store.create_attempt(run.id, model_name="paid", harness="claude-code")
    await store.add_tokens(att.id, 100, 20, 900, input_weight=0.1)
    assert await store.budget_today("review") == 1020


async def test_completed_run_does_not_appear_as_an_active_ci_wait(store):
    run = await store.create_run("cornerstone/test", 314, "bugfix")
    attempt = await store.create_attempt(run.id, 1, state=State.CI_WAIT)
    await store.set_run_state(run.id, State.DONE)
    stats = await store.stats_for_watch()
    assert all(row["id"] != attempt.id for row in stats["active"])
    assert stats["work"]["waiting"] == 0
    assert (await store.get_attempt(attempt.id)).state is State.CI_WAIT, "history is retained"
