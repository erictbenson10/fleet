"""WP4: the two client backends behave the same way (spec §6b).

`PgClient` runs against the ephemeral cluster with the demo scene seeded, which
is also the fixture the status and TUI tests use.  `HttpClient` runs against a
stdlib HTTP stub implementing the §6b paths, so these tests do not depend on
`api.py` existing yet — the point is that the CLI speaks the documented protocol.
"""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest

from fleet.cli import demo
from fleet.cli.client import (
    HEARTBEAT_KEY,
    FleetError,
    HttpClient,
    PgClient,
    make_client,
    token_from_env,
)
from fleet.model import State

# --------------------------------------------------------------------- fixtures


@pytest.fixture
async def seeded(store):
    """The demo scene in a clean database."""
    result = await demo.seed(store)
    assert result["seeded"] is True
    return store


@pytest.fixture
async def pg_client(seeded, pg_url):
    client = PgClient(pg_url)
    try:
        yield client
    finally:
        client.close()


# ------------------------------------------------------------------- PgClient


async def test_seed_is_idempotent_and_checkable(store):
    assert await demo.check(store) is False
    first = await demo.seed(store)
    assert await demo.check(store) is True
    again = await demo.seed(store)
    assert again["seeded"] is False
    forced = await demo.seed(store, force=True)
    assert forced["seeded"] is True
    assert forced["runs"] != first["runs"]


async def test_status_carries_every_documented_key(pg_client):
    stats = pg_client.status()
    expected = {
        "now",
        "paused",
        "counts",
        "attempt_counts",
        "funnel",
        "tokens_per_min",
        "failures_today",
        "heat_24h",
        "kv_reserved",
        "seqs",
        "budget_today",
        "models",
        "questions",
        "held",
        "parked",
        "events",
        "active",
    }
    assert expected <= set(stats)
    assert len(stats["tokens_per_min"]) == 120
    assert {"merged", "infra"} == set(stats["heat_24h"])
    assert len(stats["active"]) == 5  # six runs, one of them parked
    assert {p["state"] for p in stats["active"]} >= {"running", "needs_answer", "queued"}
    assert stats["parked"] and stats["parked"][0]["failure_class"] == "infra"
    assert len(stats["questions"]) == 2
    assert len(stats["held"]) == 2
    assert all(a.get("activity") for a in stats["active"] if a["state"] != "queued")


async def test_healthz_reads_the_heartbeat(pg_client, store):
    assert pg_client.healthz()["daemon"] == "up"
    await store.kv_set(HEARTBEAT_KEY, {"ts": (datetime.now(UTC) - timedelta(minutes=5)).isoformat()})
    stale = pg_client.healthz()
    assert stale["daemon"] == "down" and stale["ok"] is False and "300s" in stale["reason"]


async def test_healthz_tick_fresh_is_up_and_stale_is_down(pg_client, store):
    # The reconcile loop writes this key every tick; the CLI must read the same one.
    await store.kv_set(
        HEARTBEAT_KEY, {"ts": (datetime.now(UTC) - timedelta(seconds=5)).isoformat(), "node": "test-node"}
    )
    fresh = pg_client.healthz()
    assert fresh["daemon"] == "up" and fresh["ok"] is True and fresh["tick_age_s"] <= 5

    await store.kv_set(
        HEARTBEAT_KEY, {"ts": (datetime.now(UTC) - timedelta(seconds=61)).isoformat(), "node": "test-node"}
    )
    stale = pg_client.healthz()
    assert stale["daemon"] == "down" and stale["ok"] is False and "61s" in stale["reason"]


async def test_healthz_without_a_heartbeat_is_down(pg_client, store, tmp_path, monkeypatch):
    # #138: healthz also carries `sha` — the `.last-good-sha` the deploy job
    # writes — so a `--pg` session (the box, the smoke test) sees the running
    # version without a daemon to ask.
    monkeypatch.setenv("FLEET_CHECKOUT", str(tmp_path))
    await store.kv_set(HEARTBEAT_KEY, None)
    health = pg_client.healthz()
    assert health == {
        "ok": False,
        "daemon": "down",
        "tick_age_s": None,
        "sha": None,
        "reason": "no heartbeat in fleet.kv",
    }
    (tmp_path / ".last-good-sha").write_text("9b38c05" * 6)
    assert pg_client.healthz()["sha"] == "9b38c05" * 6


async def test_watch_snapshot_pairs_status_and_health(pg_client, store):
    stats, health = pg_client.watch_snapshot()
    assert stats["paused"] is False
    assert "active" in stats
    assert health["daemon"] == "up"
    assert health["ok"] is True


async def test_attempts_and_attempt_detail(pg_client):
    running = pg_client.attempts(state="running")
    assert len(running) == 1
    doc = pg_client.attempt(running[0]["id"])
    assert doc["attempt"]["id"] == running[0]["id"]
    assert doc["run"]["issue"] == 1349
    kinds = {e["kind"] for e in doc["events"]}
    assert {"tool.call", "evidence"} <= kinds
    with pytest.raises(FleetError):
        pg_client.attempt("nope.1")


async def test_events_filter(pg_client):
    tool_calls = pg_client.events(kind="tool.call", limit=50)
    assert tool_calls and all(e["kind"] == "tool.call" for e in tool_calls)
    since = datetime.now(UTC) - timedelta(minutes=10)
    recent = pg_client.events(since=since.isoformat(), limit=200)
    assert all(datetime.fromisoformat(e["ts"]) >= since for e in recent)


async def test_answer_closes_the_question(pg_client):
    assert {q["qid"] for q in pg_client.questions()} == {"q40", "q41"}
    pg_client.answer("q41", "drawer", "operator")
    assert {q["qid"] for q in pg_client.questions()} == {"q40"}
    with pytest.raises(FleetError):
        pg_client.answer("q99", "x", "operator")


async def test_eject_declines_the_attempt_and_records_who(pg_client, store):
    attempt_id = pg_client.attempts(state="running")[0]["id"]
    pg_client.eject(attempt_id, "wrong issue", "operator")
    attempt = await store.get_attempt(attempt_id)
    assert attempt.state is State.DECLINED
    assert attempt.outcome == "declined" and "operator" in attempt.reason
    ejects = [e for e in await store.list_events(attempt_id=attempt_id) if e.payload.get("action") == "eject"]
    assert ejects and ejects[0].payload["by"] == "operator"


async def test_set_policy_merges_rather_than_replaces(pg_client):
    attempt_id = pg_client.attempts(state="running")[0]["id"]
    before = pg_client.attempt(attempt_id)["attempt"]["policy"]
    assert before["tools"]
    after = pg_client.set_policy(attempt_id, {"paused": True}, "operator")["policy"]
    assert after["paused"] is True and after["tools"] == before["tools"]


async def test_pause_and_resume_flip_the_kv_switch(pg_client, store):
    pg_client.pause("operator")
    assert await store.kv_get("paused") is True
    assert pg_client.status()["paused"] is True
    assert await store.kv_get("draining") is False
    pg_client.resume("operator")
    assert await store.kv_get("paused") is False


async def test_pause_drain_sets_and_resume_clears_the_drain_switch(pg_client, store):
    result = pg_client.pause("operator", drain=True)
    assert await store.kv_get("paused") is True and await store.kv_get("draining") is True
    assert result["draining"] is True
    assert pg_client.status()["paused"] is True and pg_client.status()["draining"] is True
    # A plain pause keeps the drain switch off; resume always clears it.
    pg_client.resume("operator")
    assert await store.kv_get("draining") is False
    pg_client.pause("operator", drain=True)
    pg_client.pause("operator")
    assert await store.kv_get("draining") is False
    pg_client.resume("operator")
    assert await store.kv_get("paused") is False and await store.kv_get("draining") is False


async def test_route_updates_the_owner(pg_client, store):
    payload = pg_client.route(demo.REPO, 1420, {"owner": "human"}, "operator")
    assert payload["route"]["owner"] == "human"
    route = await store.get_route(demo.REPO, 1420)
    assert route.owner == "human" and route.decided_by == "human:operator"
    fresh = pg_client.route(demo.REPO, 9999, {"owner": "human", "workflow": "triage"}, "operator")
    assert fresh["route"]["workflow"] == "triage"


# ------------------------------------------------------------------ HttpClient


class _Stub(ThreadingHTTPServer):
    """A tiny §6b server: canned reads, recorded writes."""

    allow_reuse_address = True
    calls: list[tuple[str, str, dict[str, Any], str | None]] = []
    status_payload: dict[str, Any] = {}


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args: Any) -> None:  # keep pytest output clean
        pass

    def _send(self, code: int, payload: Any) -> None:
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler's contract
        parsed = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        self.server.calls.append(("GET", parsed.path, query, self.headers.get("Authorization")))
        if parsed.path == "/healthz":
            self._send(200, {"ok": True, "daemon": "up", "tick_age_s": 3})
        elif parsed.path == "/api/status":
            self._send(200, self.server.status_payload)
        elif parsed.path == "/api/attempts":
            self._send(200, [{"id": "7f3a.2", "state": query.get("state", "running")}])
        elif parsed.path.startswith("/api/attempts/"):
            self._send(200, {"attempt": {"id": parsed.path.rsplit("/", 1)[-1]}, "events": []})
        elif parsed.path == "/api/events":
            self._send(200, {"events": [{"id": 1, "kind": query.get("kind", "tool.call")}]})
        elif parsed.path == "/api/questions":
            self._send(200, [{"qid": "q41"}])
        else:
            self._send(404, {"error": "no such path"})

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length) or b"{}")
        self.server.calls.append(("POST", urlparse(self.path).path, body, self.headers.get("Authorization")))
        if not self.headers.get("Authorization"):
            self._send(401, {"error": "unauthorized"})
            return
        self._send(200, {"ok": True, **body})


@pytest.fixture
def stub():
    server = _Stub(("127.0.0.1", 0), _Handler)
    server.calls = []
    server.status_payload = {"now": datetime.now(UTC).isoformat(), "active": [], "counts": {"done": 4}}
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _url(server: _Stub) -> str:
    host, port = server.server_address[:2]
    return f"http://{host}:{port}"


def test_http_reads_follow_the_documented_paths(stub):
    with HttpClient(_url(stub)) as client:
        assert client.healthz()["daemon"] == "up"
        assert client.status()["counts"] == {"done": 4}
        assert client.attempts("running")[0]["id"] == "7f3a.2"
        assert client.attempt("7f3a.2")["attempt"]["id"] == "7f3a.2"
        assert client.events(kind="push", limit=5)[0]["kind"] == "push"
        assert client.questions()[0]["qid"] == "q41"
    paths = [c[1] for c in stub.calls]
    assert paths == [
        "/healthz",
        "/api/status",
        "/api/attempts",
        "/api/attempts/7f3a.2",
        "/api/events",
        "/api/questions",
    ]
    assert stub.calls[2][2] == {"state": "running"}
    assert stub.calls[4][2] == {"limit": "5", "kind": "push"}


def test_http_writes_carry_the_bearer_token_and_the_actor(stub):
    with HttpClient(_url(stub), token="s3cret") as client:
        client.answer("q41", "drawer", "operator")
        client.eject("7f3a.2", "wrong issue", "operator")
        client.set_policy("7f3a.2", {"paused": True}, "operator")
        client.pause("operator")
        client.resume("operator")
        client.route("cornerstone/corner", 1420, {"owner": "human"}, "operator")
    writes = [c for c in stub.calls if c[0] == "POST"]
    assert [c[1] for c in writes] == [
        "/api/questions/q41/answer",
        "/api/attempts/7f3a.2/eject",
        "/api/attempts/7f3a.2/policy",
        "/api/pause",
        "/api/resume",
        "/api/routes/cornerstone/corner/1420",
    ]
    assert all(c[3] == "Bearer s3cret" for c in writes)
    assert all(c[2]["by"] == "operator" for c in writes)
    pause_calls = [c for c in writes if c[1] == "/api/pause"]
    assert [c[2] for c in pause_calls] == [{"by": "operator", "drain": False}]


def test_http_pause_posts_the_drain_flag(stub):
    with HttpClient(_url(stub), token="s3cret") as client:
        client.pause("operator", drain=True)
    assert stub.calls[-1][:3] == ("POST", "/api/pause", {"by": "operator", "drain": True})


def test_http_write_without_a_token_explains_itself(stub):
    with HttpClient(_url(stub)) as client, pytest.raises(FleetError) as exc:
        client.pause("operator")
    assert "401" in str(exc.value) and "FLEET_TOKEN" in str(exc.value)


def test_http_healthz_never_raises_when_the_daemon_is_gone():
    with HttpClient("http://127.0.0.1:1") as client:
        health = client.healthz()
    assert health["ok"] is False and health["daemon"] == "down" and health["reason"]


def test_http_status_accepts_both_envelopes(stub):
    stub.status_payload = {"status": {"counts": {"done": 9}}}
    with HttpClient(_url(stub)) as client:
        assert client.status()["counts"] == {"done": 9}


# ------------------------------------------------------------------ resolution


def test_make_client_prefers_postgres(monkeypatch):
    monkeypatch.delenv("FLEET_PG_URL", raising=False)
    monkeypatch.setenv("FLEET_URL", "http://fleet.example")
    client = make_client()
    assert isinstance(client, HttpClient) and client.base_url == "http://fleet.example"
    client.close()

    monkeypatch.setenv("FLEET_PG_URL", "postgresql://x@localhost/fleet")
    client = make_client()
    assert isinstance(client, PgClient)
    client.close()

    client = make_client(url="http://other.example")  # env still wins for pg
    assert isinstance(client, PgClient)
    client.close()


def test_make_client_defaults_to_the_public_url(monkeypatch):
    monkeypatch.delenv("FLEET_PG_URL", raising=False)
    monkeypatch.delenv("FLEET_URL", raising=False)
    client = make_client()
    assert isinstance(client, HttpClient) and client.base_url == "https://fleet.example.internal"
    client.close()


def test_token_comes_from_either_variable():
    assert token_from_env({"FLEET_TOKEN": "a", "FLEET_ADMIN_TOKEN": "b"}) == "a"
    assert token_from_env({"FLEET_ADMIN_TOKEN": "b"}) == "b"
    assert token_from_env({}) is None
