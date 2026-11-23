"""HTTP API tests (spec §6b).

Read endpoints are open; every write needs the bearer token and leaves an event
behind. These run against the real aiohttp application over a real socket, via
aiohttp's test client.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from aiohttp.test_utils import TestClient, TestServer
from wp2_support import REPO, make_attempt, make_config, seed_model

from fleet.api import MAX_EVENT_LIMIT, build_app
from fleet.model import EventKind, Policy, State

TOKEN = "test-admin-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


@pytest.fixture
async def client(store, tmp_path):
    cfg = make_config(tmp_path)
    await seed_model(store)
    app = build_app(store, cfg, token=TOKEN)
    async with TestClient(TestServer(app)) as c:
        yield c


# ------------------------------------------------------------------ read side


@pytest.mark.parametrize("subject", [False, True])
async def test_authenticated_priority_override_reaches_run(client, store, subject):
    body = {"repo": REPO, "priority": "critical", "by": "operator"}
    body.update({"workflow": "plan-extract", "subject": "sha256:" + "a" * 64} if subject else {"issue": 93})
    response = await client.post("/api/runs", json=body, headers=AUTH)
    assert response.status == 201
    result = await response.json()
    run_id = result["runs"][0]["run"] if subject else result["run"]
    run = await store.get_run(run_id)
    assert run.overrides["priority"] == "critical"
    assert run.overrides["by"] == "operator"


async def test_priority_override_does_not_grant_anonymous_admission(client, store):
    response = await client.post("/api/runs", json={"repo": REPO, "issue": 94, "priority": "critical"})
    assert response.status == 401
    assert await store.get_open_run(REPO, 94) is None


async def test_healthz_reports_tick_age(client, store) -> None:
    resp = await client.get("/healthz")
    assert resp.status == 200
    body = await resp.json()
    assert body["ok"] is True and body["daemon"] == "up"
    assert body["tick_age_s"] is None  # no tick has run yet
    assert body["paused"] is False and body["draining"] is False

    await store.kv_set("tick", {"ts": datetime.now(UTC).isoformat(), "node": "test-node"})
    body = await (await client.get("/healthz")).json()
    assert 0 <= body["tick_age_s"] < 5


async def test_healthz_reports_the_last_good_sha(client, store, tmp_path, monkeypatch) -> None:
    # #138: the version the CLI reports comes from .last-good-sha, not `git describe` —
    # a hot-patched checkout must not claim a sha the deploy pipeline never verified.
    monkeypatch.setenv("FLEET_CHECKOUT", str(tmp_path))
    body = await (await client.get("/healthz")).json()
    assert body.get("sha") is None

    (tmp_path / ".last-good-sha").write_text("9b38c05" * 6 + "\n")
    body = await (await client.get("/healthz")).json()
    assert body["sha"] == "9b38c05" * 6


async def test_status_is_exactly_stats_for_watch(client, store) -> None:
    await make_attempt(store)
    resp = await client.get("/api/status")
    assert resp.status == 200
    body = await resp.json()
    # `last_tick` and `tick_error` are the keys the endpoint adds: the
    # daemon's last tick report, so `fleet status` can show the unworked
    # backlog (#235), and its last tick error, so a raising tick reads as
    # degraded rather than ok (#109).
    assert set(body) == set(await store.stats_for_watch()) | {"last_tick", "tick_error", "budget", "alerts"}
    assert body["last_tick"] is None  # no tick has run yet
    assert body["tick_error"] is None  # no tick has raised
    assert body["active"] and body["active"][0]["repo"] == REPO


async def test_status_includes_the_last_tick_report(client, store) -> None:
    await store.kv_set("tick-report", {"routed": 0, "runs_created": 1, "unworked": 55})
    body = await (await client.get("/api/status")).json()
    assert body["last_tick"] == {"routed": 0, "runs_created": 1, "unworked": 55}


async def test_status_exposes_the_budget_gate_and_the_alert_channel(client, store) -> None:
    """cornerstone/fleet#105: an exhausted gate and a disabled ntfy channel must
    be in `fleet status`, not only a per-tick debug line."""
    run, attempt = await make_attempt(store)
    await store.set_lease(attempt.id, "test-node", 60, model=await store.get_model("test-ic"))
    await store.add_tokens(attempt.id, 500_000, 0, 0)
    body = await (await client.get("/api/status")).json()
    assert body["alerts"] == "disabled"  # ntfy is off by default
    ic = next(b for b in body["budget"] if b["tier"] == "ic")
    assert ic["spent"] == 500_000 and ic["ceiling"] == 1_000_000
    assert ic["exhausted"] is False

    await store.add_tokens(attempt.id, 600_000, 0, 0)
    body = await (await client.get("/api/status")).json()
    ic = next(b for b in body["budget"] if b["tier"] == "ic")
    assert ic["spent"] == 1_100_000 and ic["exhausted"] is True


async def test_status_reports_enabled_alerts_from_config(store, tmp_path) -> None:
    from aiohttp.test_utils import TestClient, TestServer

    from fleet.api import build_app

    cfg = make_config(tmp_path, ntfy={"enabled": True})
    app = build_app(store, cfg, token=TOKEN)
    async with TestClient(TestServer(app)) as c:
        body = await (await c.get("/api/status")).json()
    assert body["alerts"] == "enabled"


async def test_attempts_and_events_read_endpoints(client, store) -> None:
    _, attempt = await make_attempt(store)
    listed = await (await client.get("/api/attempts")).json()
    assert [a["id"] for a in listed["attempts"]] == [attempt.id]

    filtered = await (await client.get("/api/attempts", params={"state": "running"})).json()
    assert filtered["attempts"] == []

    detail = await (await client.get(f"/api/attempts/{attempt.id}")).json()
    assert detail["attempt"]["id"] == attempt.id
    assert detail["events"], "an attempt always has at least its start event"

    events = await (await client.get("/api/events", params={"kind": "attempt.start", "limit": "5"})).json()
    assert all(e["kind"] == "attempt.start" for e in events["events"])

    assert (await client.get("/api/attempts/nope.1")).status == 404


async def test_attempt_detail_carries_the_session_log(client, store) -> None:
    """Issue 13 — the transcript path persisted by the sentinel reaches the API."""
    _, attempt = await make_attempt(store)
    await store.record_session_log(attempt.id, "/tmp/dsh/sessions/s1.jsonl")
    detail = await (await client.get(f"/api/attempts/{attempt.id}")).json()
    assert detail["attempt"]["session_log"] == "/tmp/dsh/sessions/s1.jsonl"


async def test_graph_endpoint_is_open_and_takes_repo_and_since(client, store) -> None:
    """`/api/graph` (spec §12c) — the same ledger, joined for `fleet graph`."""
    _, attempt = await make_attempt(store)
    await store.add_claim(attempt.id, REPO, "src/thing.py")
    await store.add_event(attempt.id, EventKind.PUSH, {"pr": 77, "url": "https://git/pulls/77"})

    body = await (await client.get("/api/graph")).json()
    assert [a["id"] for a in body["attempts"]] == [attempt.id]
    assert [c["path_glob"] for c in body["claims"]] == ["src/thing.py"]
    assert [p["pr"] for p in body["prs"]] == [77]
    assert body["nodes"] == [{"node": attempt.node}]

    other = await (await client.get("/api/graph", params={"repo": "cornerstone/elsewhere"})).json()
    assert other["attempts"] == []

    since = (await client.get("/api/graph", params={"since": datetime.now(UTC).isoformat()})).status
    assert since == 200
    assert (await client.get("/api/graph", params={"since": "yesterday"})).status == 400


async def test_claims_endpoint_is_open_and_takes_repo(client, store) -> None:
    """`/api/claims` — the ledger's live claims, as `fleet graph --once` reads them."""
    _, attempt = await make_attempt(store)
    await store.add_claim(attempt.id, REPO, "src/thing.py", contested=True)

    body = await (await client.get("/api/claims")).json()
    assert [c["path_glob"] for c in body["claims"]] == ["src/thing.py"]
    assert body["claims"][0]["contested"] is True and body["claims"][0]["attempt_id"] == attempt.id

    other = await (await client.get("/api/claims", params={"repo": "cornerstone/elsewhere"})).json()
    assert other["claims"] == []


async def test_run_events_endpoint_returns_only_the_runs_graph_kinds(client, store) -> None:
    """`/api/runs/{id}/events` — one run's push/ci/merge/tool.call events, newest first."""
    run, attempt = await make_attempt(store)
    await store.add_event(attempt.id, EventKind.PUSH, {"pr": 77, "url": "https://git/pulls/77"})
    await store.add_event(attempt.id, EventKind.TOOL_CALL, {"tool": "gitea.issue.create", "issue": 9})

    body = await (await client.get(f"/api/runs/{run.id}/events")).json()
    kinds = [e["kind"] for e in body["events"]]
    assert "push" in kinds and "tool.call" in kinds
    assert all(e["attempt_id"] == attempt.id for e in body["events"])
    ids = [e["id"] for e in body["events"]]
    assert ids == sorted(ids, reverse=True), "newest first"

    assert (await client.get("/api/runs/nope/events")).status == 404


async def test_questions_endpoint(client, store) -> None:
    _, attempt = await make_attempt(store)
    qid = await store.open_question(attempt.id, {"summary": "which button?", "options": ["a", "b"]})
    body = await (await client.get("/api/questions")).json()
    assert [q["qid"] for q in body["questions"]] == [qid]


async def test_archived_question_is_history_and_cannot_be_answered(client, store) -> None:
    _, attempt = await make_attempt(store)
    qid = await store.open_question(attempt.id, {"summary": "obsolete decision"})
    await store.update_attempt_state(attempt.id, State.PARKED)
    body = await (await client.get("/api/questions")).json()
    assert body["questions"] == []
    response = await client.post(f"/api/questions/{qid}/answer", json={"answer": "yes"}, headers=AUTH)
    assert response.status == 409
    assert (await response.json())["archived"] is True
    detail = await (await client.get(f"/api/attempts/{attempt.id}")).json()
    history = [e for e in detail["events"] if e["kind"] == "question"]
    assert history[0]["payload"]["qid"] == qid and history[0]["payload"]["archived"] is True
    assert not any(e["kind"] == "answer" for e in detail["events"])


# ----------------------------------------------------------------- write side


@pytest.mark.parametrize(
    "method,path,payload",
    [
        ("post", "/api/questions/q1/answer", {"answer": "a"}),
        ("post", "/api/attempts/x.1/eject", {"reason": "no"}),
        ("post", "/api/attempts/x.1/policy", {"paused": True}),
        ("post", "/api/pause", {}),
        ("post", "/api/resume", {}),
        ("post", f"/api/routes/{REPO}/1", {"owner": "human"}),
    ],
)
async def test_writes_require_the_token(client, method, path, payload) -> None:
    resp = await getattr(client, method)(path, json=payload)
    assert resp.status == 401
    resp = await getattr(client, method)(path, json=payload, headers={"Authorization": "Bearer wrong"})
    assert resp.status == 401


async def test_answer_writes_an_event(client, store) -> None:
    _, attempt = await make_attempt(store)
    qid = await store.open_question(attempt.id, {"summary": "which button?"})
    resp = await client.post(f"/api/questions/{qid}/answer", json={"answer": "header", "by": "operator"}, headers=AUTH)
    assert resp.status == 200
    answers = await store.list_events(kind=EventKind.ANSWER, limit=5)
    assert answers[0].payload == {"qid": qid, "answer": "header", "by": "operator"}
    assert await store.list_open_questions() == []

    assert (await client.post("/api/questions/nope/answer", json={"answer": "x"}, headers=AUTH)).status == 404
    assert (await client.post(f"/api/questions/{qid}/answer", json={}, headers=AUTH)).status == 400


async def test_a_second_answer_is_409_and_returns_the_standing_one(client, store) -> None:
    """cornerstone/fleet#69 — the API used to accept it and report success."""
    _, attempt = await make_attempt(store)
    qid = await store.open_question(attempt.id, {"summary": "which button?"})
    assert (
        await client.post(f"/api/questions/{qid}/answer", json={"answer": "header", "by": "operator"}, headers=AUTH)
    ).status == 200

    resp = await client.post(f"/api/questions/{qid}/answer", json={"answer": "footer", "by": "customer"}, headers=AUTH)
    assert resp.status == 409
    body = await resp.json()
    assert body["ok"] is False and body["answer"] == "header" and body["by"] == "operator"
    assert [e.payload["answer"] for e in await store.list_events(kind=EventKind.ANSWER, limit=5)] == ["header"]


async def test_eject_declines_and_records(client, store) -> None:
    _, attempt = await make_attempt(store)
    resp = await client.post(
        f"/api/attempts/{attempt.id}/eject", json={"reason": "not a real bug", "by": "operator"}, headers=AUTH
    )
    assert resp.status == 200
    updated = await store.get_attempt(attempt.id)
    assert updated.state is State.DECLINED
    assert "operator" in updated.reason
    ejects = [
        e for e in await store.list_events(attempt_id=attempt.id, limit=20) if e.payload.get("tool") == "eject"
    ]
    assert ejects and ejects[0].payload["by"] == "operator"
    assert (await client.post("/api/attempts/nope.1/eject", json={"reason": "x"}, headers=AUTH)).status == 404


async def test_policy_merges_and_records(client, store) -> None:
    _, attempt = await make_attempt(store)
    await store.set_policy(attempt.id, Policy(tools=["git.commit"], wall_s=120))
    resp = await client.post(
        f"/api/attempts/{attempt.id}/policy", json={"paused": True, "by": "operator"}, headers=AUTH
    )
    assert resp.status == 200
    policy = await store.get_policy(attempt.id)
    assert policy.paused is True
    assert policy.tools == ["git.commit"], "a policy POST merges, it does not replace"
    assert policy.wall_s == 120
    events = await store.list_events(attempt_id=attempt.id, kind=EventKind.POLICY, limit=5)
    assert events and events[0].payload["by"] == "operator"


async def test_pause_resume_and_drain(client, store) -> None:
    assert (await client.post("/api/pause", json={"by": "operator"}, headers=AUTH)).status == 200
    assert await store.kv_get("paused") is True
    assert await store.kv_get("draining") is False

    body = await (await client.post("/api/pause", json={"by": "operator", "drain": True}, headers=AUTH)).json()
    assert body["draining"] is True
    assert await store.kv_get("draining") is True
    assert (await (await client.get("/healthz")).json())["draining"] is True

    assert (await client.post("/api/resume", json={"by": "operator"}, headers=AUTH)).status == 200
    assert await store.kv_get("paused") is False
    assert await store.kv_get("draining") is False
    policy_events = await store.list_events(kind=EventKind.POLICY, limit=10)
    assert len(policy_events) == 3


async def test_route_correction_is_recorded_as_human(client, store) -> None:
    resp = await client.post(
        f"/api/routes/{REPO}/1", json={"owner": "human", "by": "operator"}, headers=AUTH
    )
    assert resp.status == 200
    route = await store.get_route(REPO, 1)
    assert route.owner == "human"
    assert route.decided_by == "human:operator"
    assert route.change_class == "code-shaped"
    events = await store.list_events(kind=EventKind.ROUTE, limit=5)
    assert events and events[0].payload["owner"] == "human"


# ---------------------------------------------------- fail closed, not open
#
# `_require_token`'s first branch — "no token configured means nobody writes" —
# had no coverage at all. Deleting it turned a mis-provisioned box (the state
# the documented deploy actually produces: `deploy/pct-create.md` writes no
# FLEET_ADMIN_TOKEN) into an open write API for anyone who could reach the port,
# and the whole suite stayed green.

WRITE_PATHS = [
    ("/api/questions/q-1/answer", {"answer": "yes"}),
    ("/api/attempts/a.1/eject", {"reason": "stop"}),
    ("/api/attempts/a.1/policy", {"paused": True}),
    ("/api/pause", {}),
    ("/api/resume", {}),
    (f"/api/routes/{REPO}/1", {"owner": "agent"}),
]


@pytest.fixture
async def tokenless_client(store, tmp_path, monkeypatch):
    """An app built with no admin token — a mis-provisioned daemon."""
    monkeypatch.delenv("FLEET_ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("FLEET_TEST_ADMIN_TOKEN", raising=False)
    cfg = make_config(tmp_path)
    await seed_model(store)
    app = build_app(store, cfg, token=None)
    async with TestClient(TestServer(app)) as c:
        yield c


@pytest.mark.parametrize("path,body", WRITE_PATHS)
async def test_no_configured_token_refuses_every_write(tokenless_client, path, body) -> None:
    """Not "allow everyone" — refuse everyone, with and without a header."""
    bare = await tokenless_client.post(path, json=body)
    assert bare.status == 401, f"{path} accepted an unauthenticated write"

    guessed = await tokenless_client.post(path, json=body, headers={"Authorization": "Bearer anything"})
    assert guessed.status == 401, f"{path} accepted an invented token"


@pytest.mark.parametrize("path,body", WRITE_PATHS)
async def test_a_wrong_token_is_refused(client, path, body) -> None:
    resp = await client.post(path, json=body, headers={"Authorization": f"Bearer not-{TOKEN}"})
    assert resp.status == 401, f"{path} accepted the wrong token"


async def test_reads_stay_open_when_no_token_is_configured(tokenless_client) -> None:
    """The read side is deliberately open (§6b); the fix must not close it."""
    assert (await tokenless_client.get("/healthz")).status == 200
    assert (await tokenless_client.get("/api/attempts")).status == 200


@pytest.mark.parametrize(
    "query",
    ["?since=yesterday", "?limit=x", "?limit=", "?since=2026-13-45"],
)
async def test_unparseable_event_query_is_a_400_not_a_500(client, query) -> None:
    """An unauthenticated caller must not be able to raise into a server error."""
    resp = await client.get(f"/api/events{query}")
    assert resp.status == 400, await resp.text()


async def test_event_limit_is_clamped(client, store) -> None:
    """`?limit=99999999` was an unbounded read of the whole events table."""
    resp = await client.get("/api/events?limit=99999999")
    assert resp.status == 200
    assert len((await resp.json())["events"]) <= MAX_EVENT_LIMIT


async def test_a_missing_admin_token_is_announced_at_startup(store, tmp_path, monkeypatch, caplog) -> None:
    """Fail-closed must not be fail-silent.

    The documented deploy used to write no FLEET_ADMIN_TOKEN, so a daemon built
    by the runbook came up looking healthy with its whole write surface dead —
    discovered when `fleet eject` did not work during an incident.
    """
    import logging

    monkeypatch.delenv("FLEET_ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("FLEET_TEST_ADMIN_TOKEN", raising=False)
    cfg = make_config(tmp_path)

    with caplog.at_level(logging.WARNING, logger="fleet.api"):
        build_app(store, cfg, token=None)

    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert warnings, "a tokenless daemon must say so"
    message = warnings[0].getMessage()
    assert "write API disabled" in message
    assert cfg.api.token_env in message, "name the variable the operator has to set"


async def test_a_configured_token_says_nothing(store, tmp_path, caplog) -> None:
    import logging

    cfg = make_config(tmp_path)
    with caplog.at_level(logging.WARNING, logger="fleet.api"):
        build_app(store, cfg, token=TOKEN)
    assert not [r for r in caplog.records if "write API disabled" in r.getMessage()]


def test_the_deploy_recipe_provisions_the_admin_token() -> None:
    """The runbook has to produce a daemon whose write surface works."""
    from pathlib import Path

    recipe = (Path(__file__).resolve().parents[1] / "deploy" / "pct-create.md").read_text(encoding="utf-8")
    assert "FLEET_ADMIN_TOKEN=" in recipe, "the .env step must set the admin token"
    assert "openssl rand" in recipe, "generate it, do not invite the operator to invent one"


async def test_run_endpoint_serves_one_job_whole_and_404s_on_unknown(client, store) -> None:
    """`fleet graph #1209` over HTTP: the run, its attempts, events and open questions; a bad ref is 404."""
    from fleet.cli import demo

    await demo.seed(store)
    doc = await (await client.get("/api/runs/%231209")).json()
    assert doc["run"]["issue"] == 1209 and doc["attempts"] and doc["questions"]
    assert all(e["kind"] not in ("budget", "lease") for e in doc["events"])
    assert (await client.get("/api/runs/nope")).status == 404


async def test_attempt_detail_exposes_observed_subagents(client, store, tmp_path):
    _, attempt = await make_attempt(store)
    workspace = tmp_path / attempt.id
    log = tmp_path / (attempt.id + ".dsh") / "sessions" / "child" / "session.jsonl"
    log.parent.mkdir(parents=True)
    log.write_text('{"type":"session","id":"child","delegationDepth":1}\n'
                   '{"type":"session/title","data":{"title":"Check tests"}}\n')
    await store.add_event(attempt.id, "attempt.start", {"stage":"workspace", "path":str(workspace)})
    detail = await (await client.get(f"/api/attempts/{attempt.id}")).json()
    assert detail["agents"]["available"]
    assert detail["agents"]["sessions"][0]["depth"] == 1
    assert detail["agents"]["sessions"][0]["title"] == "Check tests"


async def test_question_categories_are_available_for_routing(client, store):
    run, attempt = await make_attempt(store, state=State.RUNNING)
    await store.open_question(attempt.id, {
        "qid": "qroute", "summary": "Which algorithm?", "class": "clarify", "category": "technical",
    })
    for path in ("/api/questions", "/api/status", "/api/graph", f"/api/runs/{run.id}"):
        response = await client.get(path)
        assert response.status == 200
        question = (await response.json())["questions"][0]
        assert question["category"] == "technical"
        assert question["answer_route"] == "model"
        assert question["q_class"] == "clarify"
