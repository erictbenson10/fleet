"""Real-Postgres regression tests for the native meeting workflow."""

import asyncio
import hashlib
import json
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from aiohttp.test_utils import TestClient, TestServer

from fleet.api import build_app
from fleet.config import Config
from fleet.meetings import STAGES, MeetingRequest, MeetingWorker, MinutesUnavailable
from fleet.workflow import load_workflow

ROOT = Path(__file__).resolve().parents[1]
REQUEST = dict(room_token="standup", room_name="Standup", source_path="Recording/standup/a.ogg", source_name="a.ogg")
MINUTES = "# Minutes\n## Summary\nA useful meeting.\n## Decisions\nNone\n## Action items\nNone\n## Open questions\nNone"


@pytest.fixture
def cfg(monkeypatch):
    monkeypatch.setenv("FLEET_MEETINGS_TOKEN", "meetings-secret")
    monkeypatch.setenv("MEETINGS_NC_PASS", "nc-secret")
    monkeypatch.setenv("MEETINGS_LLM_KEY", "llm-secret")
    return Config(meetings={"enabled": True, "retry_s": 1, "max_attempts": 2})


def worker(store, cfg, handler=None):
    return MeetingWorker(
        store,
        cfg,
        load_workflow(ROOT / "workflows/meeting.yaml", cfg),
        http=httpx.AsyncClient(transport=httpx.MockTransport(handler or (lambda r: httpx.Response(500)))),
    )


async def queued(store, **overrides):
    request = MeetingRequest(**(REQUEST | overrides))
    return await store.enqueue_meeting(request.job_id(), request.model_dump())


async def test_api_auth_idempotent_enqueue_and_private_status(store, cfg):
    async with TestClient(TestServer(build_app(store, cfg, token="admin"))) as client:
        assert (await client.post("/api/meetings", json=REQUEST)).status == 401
        assert (await client.get("/api/meetings")).status == 401
        auth = {"Authorization": "Bearer meetings-secret"}
        assert (await client.post("/api/pause", json={}, headers=auth)).status == 401
        assert (
            await client.post("/api/meetings", json=REQUEST | {"source_path": "../secret"}, headers=auth)
        ).status == 400
        responses = [await client.post("/api/meetings", json=REQUEST, headers=auth) for _ in range(2)]
        assert [r.status for r in responses] == [202, 202]
        ids = [(await r.json())["meeting"]["id"] for r in responses]
        assert ids[0] == ids[1]
        jobs = (await (await client.get("/api/meetings", headers=auth)).json())["meetings"]
        assert len(jobs) == 1 and "data" not in jobs[0]
        assert len(await store.list_events(kind="meeting.queued")) == 1


async def test_disabled_workflow_refuses_enqueue(store):
    async with TestClient(TestServer(build_app(store, Config(), token="admin"))) as client:
        assert (await client.post("/api/meetings", json=REQUEST)).status == 503


async def test_shutdown_finishes_current_meeting_checkpoint_before_exit(store, cfg, tmp_path):
    from wp2_support import make_reconcile

    from fleet.daemon import Shutdown
    from fleet.gitea import FakeGitea

    job = await queued(store)
    meeting = worker(store, cfg)
    entered, finish = asyncio.Event(), asyncio.Event()

    async def step(current):
        entered.set()
        await finish.wait()
        return {"checkpoint": "finished during drain"}

    meeting.step = step
    task = asyncio.create_task(meeting.run())
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    stop = asyncio.Event()
    shutdown = Shutdown(loop, store, cfg, stop, meeting_worker=meeting, meeting_task=task)
    try:
        await asyncio.wait_for(entered.wait(), 2)
        shutdown.request()
        await asyncio.sleep(0.05)
        assert not stop.is_set(), "a meeting stage is in-flight work even without any author pods"
        finish.set()
        await asyncio.wait_for(shutdown.task, 2)
        assert task.done() and stop.is_set()
        saved = next(row for row in await store.list_meetings() if row["id"] == job["id"])
        assert saved["data"] == {"checkpoint": "finished during drain"}
        assert saved["status"] == "queued"
        assert saved["stage"] == "save_transcript"
    finally:
        finish.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await shutdown.close()
        await meeting.http.aclose()


async def test_failed_minutes_resume_from_saved_transcript_after_restart(store, cfg):
    job = await queued(store)
    data = {"transcript": "Already transcribed", "date": "today", "base": "Meetings/Standup/one"}
    await store.checkpoint_meeting(job["id"], "minutes", data)
    first = worker(store, cfg)
    first.generate = AsyncMock(side_effect=httpx.ConnectError("provider down"))
    assert await first.tick()
    failed = (await store.list_meetings())[0]
    assert failed["stage"] == "minutes" and failed["status"] == "retry"
    assert failed["data"] == data
    assert await store.retry_meeting(job["id"])
    restarted = worker(store, cfg)
    restarted.generate = AsyncMock(return_value=(MINUTES, "healthy-model"))
    restarted.nc = AsyncMock(side_effect=AssertionError("must not download or transcribe again"))
    assert await restarted.tick()
    resumed = (await store.list_meetings())[0]
    assert resumed["stage"] == "save_minutes" and resumed["data"]["minutes"] == MINUTES
    assert resumed["failures"] == 0


async def test_repeated_failure_parks_without_losing_checkpoint(store, cfg):
    job = await queued(store)
    await store.checkpoint_meeting(job["id"], "minutes", {"transcript": "saved"}, failures=1)
    w = worker(store, cfg)
    w.step = AsyncMock(side_effect=ValueError("private transcript should not leak"))
    await w.tick()
    parked = (await store.list_meetings())[0]
    assert parked["status"] == "parked" and parked["stage"] == "minutes"
    assert parked["data"]["transcript"] == "saved"
    assert "private" not in json.dumps(await store.list_events(kind="meeting.parked"), default=str)
    assert not await w.tick()
    assert await store.retry_meeting(job["id"])


async def test_crash_after_stage_start_replays_only_unfinished_stage(store, cfg):
    job = await queued(store)
    await store.checkpoint_meeting(job["id"], "save_minutes", {"minutes": MINUTES}, status="running")
    restarted = worker(store, cfg)
    restarted.step = AsyncMock(return_value={"minutes": MINUTES})
    await restarted.tick()
    assert restarted.step.call_args.args[0]["stage"] == "save_minutes"
    assert (await store.list_meetings())[0]["stage"] == "share_minutes"


async def test_two_workers_cannot_process_same_job_and_pause_is_honored(store, cfg):
    await queued(store)
    w = worker(store, cfg)
    w.step = AsyncMock(return_value={})
    async with store.meeting_lock() as acquired:
        assert acquired
        assert not await w.tick()
    await store.kv_set("paused", True)
    assert not await w.tick()
    w.step.assert_not_called()


async def test_model_fallback_and_success_validation(store, cfg):
    cfg.meetings.fallback_models = ["local-fallback"]
    called = []

    def handler(request):
        body = json.loads(request.content)
        called.append(body["model"])
        if body["model"] == cfg.models.ic:
            return httpx.Response(500, json={"error": "connection failed"})
        assert body["chat_template_kwargs"]["enable_thinking"] is False
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": MINUTES}}]})

    result = await worker(store, cfg, handler).generate(
        MeetingRequest(**REQUEST), {"date": "today", "transcript": "saved"}
    )
    assert result == (MINUTES, "local-fallback")
    assert called == [cfg.models.ic, "local-fallback"]


async def test_unset_llm_key_names_the_missing_variable_not_local_protocol_error(store, cfg, monkeypatch):
    # #361: an unset key must surface as a named missing-key error, not the
    # bare "Bearer " header that the HTTP/1.1 stack rejects as
    # LocalProtocolError before any bytes are sent. A real localhost socket
    # reproduces that wire validation, which a MockTransport skips.
    monkeypatch.delenv("MEETINGS_LLM_KEY", raising=False)
    accepted = []

    async def accept(reader, writer):
        accepted.append(True)
        writer.close()

    server = await asyncio.start_server(accept, "127.0.0.1", 0)
    cfg.meetings.llm_url = "http://127.0.0.1:" + str(server.sockets[0].getsockname()[1])
    try:
        w = MeetingWorker(store, cfg, load_workflow(ROOT / "workflows/meeting.yaml", cfg))
        with pytest.raises(MinutesUnavailable, match="MEETINGS_LLM_KEY"):
            await w.generate(MeetingRequest(**REQUEST), {"date": "today", "transcript": "saved"})
    finally:
        await w.close()
        server.close()
        await server.wait_closed()
    assert accepted == []


@pytest.mark.parametrize(
    ("finish", "content"),
    [
        ("length", MINUTES),
        ("stop", ""),
        ("stop", "<think>secret</think>"),
        ("stop", "# Some partial notes"),
        ("stop", None),
    ],
)
async def test_empty_or_truncated_minutes_never_publish(store, cfg, finish, content):
    def handler(request):
        return httpx.Response(200, json={"choices": [{"finish_reason": finish, "message": {"content": content}}]})

    with pytest.raises(ValueError):
        await worker(store, cfg, handler).generate(MeetingRequest(**REQUEST), {"date": "today", "transcript": "saved"})


@pytest.mark.parametrize(
    "share",
    [
        {"share_type": 10, "share_with": "standup"},
        {"shareType": 10, "shareWith": "standup"},
    ],
)
async def test_existing_share_is_not_created_again(store, cfg, share):
    w = worker(store, cfg)
    w.ocs = AsyncMock(return_value=[share])
    await w.share("Meetings/a minutes.md", "standup")
    assert w.ocs.call_count == 1 and w.ocs.call_args.args[0] == "GET"


async def test_ambiguous_chat_post_reconciles_history_beyond_one_page(store, cfg):
    job = await queued(store)
    reference = hashlib.sha256((job["id"] + ":minutes-ready").encode()).hexdigest()
    recent = [{"id": i, "timestamp": job["created_at"].timestamp() + 10} for i in range(101, 201)]
    w = worker(store, cfg)
    w.ocs = AsyncMock(side_effect=[recent, [{"id": 100, "referenceId": reference}]])
    await w.notify(job, MeetingRequest(**REQUEST), {"minutes": MINUTES})
    assert w.ocs.call_count == 2
    assert w.ocs.call_args.kwargs["params"]["lastKnownMessageId"] == 101
    assert all(call.args[0] == "GET" for call in w.ocs.call_args_list)


async def test_full_recording_workflow_and_repeat_delivery(store, cfg):
    requests = []

    def handler(request):
        requests.append(request)
        if request.url.path.endswith("/transcribe"):
            return httpx.Response(
                200,
                json={
                    "duration": 10,
                    "speakers": ["the operator"],
                    "segments": [{"speaker": "the operator", "text": "A meeting"}],
                },
            )
        if request.url.path.endswith("/chat/completions"):
            return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": MINUTES}}]})
        if "/ocs/" in request.url.path:
            return httpx.Response(200, json={"ocs": {"meta": {"statuscode": 100}, "data": []}})
        return httpx.Response(200, content=b"audio")

    job = await queued(store)
    w = worker(store, cfg, handler)
    for _ in STAGES:
        assert await w.tick()
    final = (await store.list_meetings())[0]
    assert final["status"] == "done"
    assert final["data"]["model"] == cfg.models.ic
    assert final["data"]["minutes"] == MINUTES
    assert (await queued(store))["id"] == job["id"]
    assert not await w.tick()
    assert sum(r.url.path.endswith("/transcribe") for r in requests) == 1
    assert sum(r.url.path.endswith("/chat/completions") for r in requests) == 1
    assert sum("/dav/" in r.url.path and r.method == "PUT" for r in requests) == 2


def pipeline_handler(requests: list, audio_by_path: dict[str, bytes]):
    """NC GET -> per-path bytes; STT and LLM -> fixed success; OCS -> empty."""

    def handler(request):
        requests.append(request)
        if request.url.path.endswith("/transcribe"):
            return httpx.Response(
                200,
                json={
                    "duration": 10,
                    "speakers": ["the operator"],
                    "segments": [{"speaker": "the operator", "text": "A meeting"}],
                },
            )
        if request.url.path.endswith("/chat/completions"):
            return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": MINUTES}}]})
        if "/ocs/" in request.url.path:
            return httpx.Response(200, json={"ocs": {"meta": {"statuscode": 100}, "data": []}})
        if request.method == "GET":
            for suffix, content in audio_by_path.items():
                if request.url.path.endswith(suffix):
                    return httpx.Response(200, content=content)
            return httpx.Response(404)
        return httpx.Response(200)  # MKCOL / PUT / share acks

    return handler


async def test_identical_content_different_paths_transcribes_once(store, cfg):
    requests = []
    handler = pipeline_handler(
        requests, {"/Recording/standup/a.ogg": b"identical bytes", "/Recording/standup/final.ogg": b"identical bytes"}
    )
    first = await queued(store)
    renamed = await queued(store, source_path="Recording/standup/final.ogg", source_name="final.ogg")
    assert first["id"] != renamed["id"]
    w = worker(store, cfg, handler)
    for _ in range(2 * len(STAGES) + 1):
        if not await w.tick():
            break
    jobs = {job["id"]: job for job in await store.list_meetings()}
    assert {job["status"] for job in jobs.values()} == {"done", "duplicate"}
    canonical = next(j for j in jobs.values() if j["status"] == "done")
    duplicate = next(j for j in jobs.values() if j["status"] == "duplicate")
    assert duplicate["canonical_meeting_id"] == canonical["id"]
    digest = hashlib.sha256(b"identical bytes").hexdigest()
    assert canonical["content_sha256"] == digest == duplicate["content_sha256"]
    # The duplicate keeps its own source alias in the ledger for audit.
    assert duplicate["request"]["source_path"] == "Recording/standup/final.ogg"
    # One set of side effects for both submissions: one transcription, one
    # minutes run, the canonical's two published files, one chat message.
    assert sum(r.url.path.endswith("/transcribe") for r in requests) == 1
    assert sum(r.url.path.endswith("/chat/completions") for r in requests) == 1
    assert sum("/dav/" in r.url.path and r.method == "PUT" for r in requests) == 2
    assert sum(r.method == "POST" and "/spreed/" in r.url.path for r in requests) == 1
    # A duplicate is terminal: never retryable, never reprocessed.
    assert not await store.retry_meeting(duplicate["id"])
    assert not await w.tick()


async def test_distinct_content_same_name_processes_both(store, cfg):
    requests = []
    handler = pipeline_handler(
        requests, {"/Recording/standup/a.ogg": b"first bytes", "/Recording/standup/other/a.ogg": b"second bytes"}
    )
    first = await queued(store)
    second = await queued(store, source_path="Recording/standup/other/a.ogg")
    w = worker(store, cfg, handler)
    for _ in range(2 * len(STAGES) + 1):
        if not await w.tick():
            break
    jobs = {job["id"]: job for job in await store.list_meetings()}
    assert {job["status"] for job in jobs.values()} == {"done"}
    assert jobs[first["id"]]["content_sha256"] != jobs[second["id"]]["content_sha256"]
    assert all(job["canonical_meeting_id"] is None for job in jobs.values())
    assert sum(r.url.path.endswith("/transcribe") for r in requests) == 2
    assert sum("/dav/" in r.url.path and r.method == "PUT" for r in requests) == 4


async def test_concurrent_content_claims_resolve_to_one_owner(store):
    a = await queued(store)
    b = await queued(store, source_path="Recording/standup/b.ogg", source_name="b.ogg")
    digest = hashlib.sha256(b"identical bytes").hexdigest()
    owners = await asyncio.gather(
        store.claim_meeting_content("standup", digest, a["id"]),
        store.claim_meeting_content("standup", digest, b["id"]),
    )
    assert owners[0] == owners[1] and owners[0] in (a["id"], b["id"])
    async with store.pool.acquire() as conn:
        claims = await conn.fetch("SELECT meeting_id FROM fleet.meeting_content")
    assert [c["meeting_id"] for c in claims] == [owners[0]]
    # Both meeting rows record the hash; the losing job still knows its content.
    jobs = {job["id"]: job for job in await store.list_meetings()}
    assert jobs[a["id"]]["content_sha256"] == digest == jobs[b["id"]]["content_sha256"]
    # A different room keeps its own slot: same content, no interference.
    assert await store.claim_meeting_content("other-room", digest, b["id"]) == b["id"]


async def test_failed_canonical_retries_once_and_duplicate_stays_linked(store, cfg):
    requests = []
    stt_attempts = []

    def handler(request):
        requests.append(request)
        if request.url.path.endswith("/transcribe"):
            stt_attempts.append(1)
            if len(stt_attempts) == 1:
                return httpx.Response(500, json={"error": "stt down"})
            return httpx.Response(
                200,
                json={
                    "duration": 10,
                    "speakers": ["the operator"],
                    "segments": [{"speaker": "the operator", "text": "A meeting"}],
                },
            )
        if request.url.path.endswith("/chat/completions"):
            return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": MINUTES}}]})
        if "/ocs/" in request.url.path:
            return httpx.Response(200, json={"ocs": {"meta": {"statuscode": 100}, "data": []}})
        if request.method == "GET":
            return httpx.Response(200, content=b"identical bytes")
        return httpx.Response(200)

    canonical = await queued(store)
    duplicate = await queued(store, source_path="Recording/standup/final.ogg", source_name="final.ogg")
    w = worker(store, cfg, handler)
    assert await w.tick()  # canonical: fetch, claim, STT fails -> retry
    rows = {job["id"]: job for job in await store.list_meetings()}
    assert rows[canonical["id"]]["status"] == "retry"
    assert await w.tick()  # the in-window duplicate resolves against the failed owner
    rows = {job["id"]: job for job in await store.list_meetings()}
    assert rows[duplicate["id"]]["status"] == "duplicate"
    assert rows[duplicate["id"]]["canonical_meeting_id"] == canonical["id"]
    # Restart: the operator retries the canonical; the duplicate never runs.
    assert await store.retry_meeting(canonical["id"])
    restarted = worker(store, cfg, handler)
    for _ in range(len(STAGES) + 1):
        if not await restarted.tick():
            break
    rows = {job["id"]: job for job in await store.list_meetings()}
    assert rows[canonical["id"]]["status"] == "done"
    assert rows[duplicate["id"]]["status"] == "duplicate"
    assert len(stt_attempts) == 2  # one failed attempt, one success; the duplicate never transcribes
    assert sum(r.url.path.endswith("/chat/completions") for r in requests) == 1
    assert sum("/dav/" in r.url.path and r.method == "PUT" for r in requests) == 2
    assert not await store.retry_meeting(duplicate["id"])


async def test_same_content_in_different_rooms_is_not_shared(store, cfg):
    requests = []
    handler = pipeline_handler(
        requests, {"/Recording/standup/a.ogg": b"identical bytes", "/Recording/standup/other.ogg": b"identical bytes"}
    )
    first = await queued(store)
    other_room = await queued(
        store, room_token="other", room_name="Other room", source_path="Recording/standup/other.ogg"
    )
    w = worker(store, cfg, handler)
    for _ in range(2 * len(STAGES) + 1):
        if not await w.tick():
            break
    jobs = {job["id"]: job for job in await store.list_meetings()}
    assert {job["status"] for job in jobs.values()} == {"done"}
    assert all(job["canonical_meeting_id"] is None for job in jobs.values())
    assert jobs[first["id"]]["content_sha256"] == jobs[other_room["id"]]["content_sha256"]
    assert sum(r.url.path.endswith("/transcribe") for r in requests) == 2


def test_native_workflow_rejects_unknown_or_reordered_stages(cfg):
    spec = load_workflow(ROOT / "workflows/meeting.yaml", cfg)
    spec.stages.reverse()
    with pytest.raises(ValueError):
        MeetingWorker(None, cfg, spec)


async def test_daemon_refuses_to_start_without_the_llm_key(pg_url, tmp_path, monkeypatch):
    # #361: the LLM key is a required meeting secret, like the token and the NC
    # password, so a missing key is a startup error, not per-job retries.
    from wp2_support import make_config

    from fleet import daemon
    from fleet.daemon import run
    from fleet.gitea import FakeGitea

    cfg = make_config(tmp_path, pg_url, meetings={"enabled": True})
    monkeypatch.setenv(cfg.meetings.token_env, "meetings-secret")
    monkeypatch.setenv(cfg.meetings.nc_password_env, "nc-secret")
    monkeypatch.delenv(cfg.meetings.llm_key_env, raising=False)
    monkeypatch.setattr(daemon, "build_gitea", lambda _cfg: FakeGitea())

    with pytest.raises(ValueError, match="MEETINGS_LLM_KEY"):
        await run(cfg, once=True, config_path=str(tmp_path / "config.yaml"))


async def test_followup_create_timeout_does_not_duplicate_issue_after_restart(store, cfg):
    cfg.meetings.followups_repo = "cornerstone/corner"
    import os
    from unittest.mock import patch

    issues, created = [], []

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json=[] if request.url.path.endswith("/labels") else issues)
        body = json.loads(request.content)
        created.append(body)
        issues.append({"number": 123, "body": body["body"], "title": body["title"], "state": "closed"})
        raise httpx.ReadTimeout("server committed, client lost response")

    job = await queued(store)
    data = {"transcript": "Repair the export bug", "minutes": MINUTES, "base": "Meetings/a", "date": "today"}
    await store.checkpoint_meeting(job["id"], "followups", data)
    w = worker(store, cfg, handler)
    w.generate_json = AsyncMock(
        return_value={
            "items": [{"kind": "bug", "title": "Export fails", "details": "Export fails on submit", "priority": None}]
        }
    )
    w.put, w.notify = AsyncMock(), AsyncMock()
    with patch.dict(os.environ, {"MEETINGS_GITEA_TOKEN": "scoped-secret"}):
        await w.tick()
        failed = (await store.list_meetings())[0]
        assert failed["status"] == "retry" and failed["data"]["followup_items"]
        assert await store.retry_meeting(job["id"])
        restarted = worker(store, cfg, handler)
        restarted.generate_json = AsyncMock(side_effect=AssertionError("must reuse extracted items"))
        restarted.put, restarted.notify = AsyncMock(), AsyncMock()
        await restarted.tick()
    done = (await store.list_meetings())[0]
    assert done["stage"] == "ntfy"
    assert done["data"]["followup_items"][0]["number"] == 123
    assert done["data"]["followup_items"][0]["priority"] == "medium"
    assert len(created) == 1


async def test_retry_api_rejects_done_job_and_cli_lists_durable_state(store, cfg, pg_url):
    import asyncio

    from click.testing import CliRunner

    from fleet.cli import cli

    job = await queued(store)
    await store.checkpoint_meeting(job["id"], "done", {}, status="done")
    async with TestClient(TestServer(build_app(store, cfg, token="admin"))) as client:
        response = await client.post(
            "/api/meetings/" + job["id"] + "/retry", headers={"Authorization": "Bearer meetings-secret"}
        )
        assert response.status == 409
    result = await asyncio.to_thread(CliRunner().invoke, cli, ["--pg", pg_url, "meetings"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["meetings"][0]["status"] == "done"


@pytest.mark.parametrize("kind", ["dsh", "claude_code"])
def test_meeting_secrets_do_not_reach_any_agent_harness(kind):
    from fleet.harness.claude_code import ClaudeCodeHarness
    from fleet.harness.dsh import DshHarness
    from fleet.model import ModelRef

    harness = DshHarness() if kind == "dsh" else ClaudeCodeHarness()
    env = harness.env(
        None,
        ModelRef(name="local", endpoint="http://local"),
        base={
            "PATH": "/bin",
            "MEETINGS_NC_PASS": "private",
            "MEETINGS_LLM_KEY": "private",
            "MEETINGS_GITEA_TOKEN": "private",
            "FLEET_MEETINGS_TOKEN": "private",
        },
    )
    assert env["PATH"] == "/bin"
    assert not any("MEETINGS" in key for key in env)


@pytest.mark.parametrize(("confidence", "linked"), [(True, False), (1.5, False), (0.7, False), (0.9, True)])
async def test_followup_match_requires_real_high_confidence(store, cfg, monkeypatch, confidence, linked):
    monkeypatch.setenv("MEETINGS_GITEA_TOKEN", "test-secret")
    cfg.meetings.followups_repo = "cornerstone/corner"
    writes = []

    def handler(request):
        if request.method == "GET":
            result = [{"number": 99, "title": "Export", "state": "open", "body": ""}]
            if request.url.path.endswith(("/comments", "/labels")):
                result = []
            return httpx.Response(200, json=result)
        writes.append(request.url.path)
        return httpx.Response(201, json={"number": 123})

    job = await queued(store)
    await store.checkpoint_meeting(
        job["id"],
        "followups",
        {
            "transcript": "Export fails",
            "minutes": MINUTES,
            "base": "Meetings/a",
            "date": "today",
        },
    )
    w = worker(store, cfg, handler)
    w.generate_json = AsyncMock(
        side_effect=[
            {"items": [{"kind": "bug", "title": "Export", "details": "Export fails", "priority": "medium"}]},
            {"number": 99, "confidence": confidence},
        ]
    )
    w.put, w.notify = AsyncMock(), AsyncMock()
    await w.tick()
    assert len(writes) == 1
    assert writes[0].endswith("/issues/99/comments" if linked else "/issues")
