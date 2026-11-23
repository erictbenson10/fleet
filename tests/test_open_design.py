"""Studio requests must stay queued/leased and exchange only project files."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import json
import os
import sys
import tarfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import zstandard
from aiohttp.test_utils import TestClient, TestServer
from wp2_support import REPO, make_config, make_origin, make_reconcile, seed_model

from fleet.api import build_app
from fleet.gitea import FakeGitea
from fleet.harness.base import HarnessResult
from fleet.harness.fake import FakeHarness
from fleet.model import Outcome, State
from fleet.open_design import OpenDesignHarness, write_json
from fleet.open_design_files import (
    ARCHIVE_TYPE,
    apply_files,
    decode_files,
    manifest,
    snapshot,
    unpack_archive,
    write_archive,
)
from fleet.queue import queue_subject_runs
from fleet.sandbox import NullSandbox
from fleet.workflow import load_workflows

AUTH = {"Authorization": "Bearer design-test"}


def files(**items):
    return [{"path": k, "data": base64.b64encode(v.encode()).decode()} for k, v in items.items()]


def body(**extra):
    return {
        "command": {
            "v": 1,
            "type": "execute",
            "request_id": "req-1",
            "cwd": "/app/.od/projects/one",
            "prompt": "Create a page",
            "mcp_servers": [],
            **extra,
        },
        "files": files(index="before"),
    }


@pytest.fixture
async def studio(store, tmp_path, monkeypatch):
    cfg = make_config(
        tmp_path,
        open_design={
            "enabled": True,
            "home": str(tmp_path / "studio"),
            "template_home": str(tmp_path / "profile"),
            "repo": REPO,
        },
    )
    monkeypatch.setenv("FLEET_OPEN_DESIGN_TOKEN", "design-test")

    async def submit(repo, subjects, **kwargs):
        return await queue_subject_runs(store, repo=repo, subjects=subjects, harness="open-design", **kwargs)

    async def eject(attempt_id, reason, *, by):
        await store.update_attempt_state(attempt_id, State.DECLINED, reason=reason)

    loop = SimpleNamespace(queue_subjects=AsyncMock(side_effect=submit), eject=AsyncMock(side_effect=eject))
    async with TestClient(TestServer(build_app(store, cfg, token="admin-test", reconcile=loop))) as client:
        yield client, cfg, loop


@pytest.mark.parametrize(
    "name",
    [
        "../outside",
        "/etc/passwd",
        "a/../../b",
        "a\\b",
        "./file",
        "a//b",
        ".env",
        "sub/.env.local",
        "node_modules/x",
        ".git/config",
    ],
)
def test_snapshot_rejects_unsafe_members(name):
    with pytest.raises(ValueError):
        decode_files(files(**{name: "bad"}))


def test_snapshot_rejects_duplicate_and_prefix_collision():
    with pytest.raises(ValueError):
        decode_files(files(a="one") * 2)
    with pytest.raises(ValueError):
        decode_files(files(**{"a": "one", "a/b": "two"}))


def test_snapshot_ignores_symlinks_and_credentials(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    (tmp_path / "secret").write_text("outside")
    (root / "link").symlink_to(tmp_path / "secret")
    (root / ".env").write_text("KEY=secret")
    (root / "index.html").write_text("hello")
    assert decode_files(snapshot(root)) == {"index.html": b"hello"}


def test_apply_preserves_unmodified_and_detects_concurrent_edits(tmp_path):
    before = files(a="old", b="stay")
    apply_files(tmp_path, [], before)
    (tmp_path / "b").write_text("user edited")
    apply_files(tmp_path, before, files(a="new", b="stay", c="added"))
    assert (tmp_path / "a").read_text() == "new"
    assert (tmp_path / "b").read_text() == "user edited"
    with pytest.raises(ValueError, match="changed while Fleet"):
        apply_files(tmp_path, before, files(a="agent edits", b="agent edits"))
    assert (tmp_path / "a").read_text() == "new"


def test_apply_rejects_symlink_parent(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    root = tmp_path / "project"
    root.mkdir()
    (root / "link").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        apply_files(root, [], files(**{"link/write": "bad"}))
    assert not (outside / "write").exists()


async def test_transport_is_disabled_by_default(store, tmp_path):
    async with TestClient(TestServer(build_app(store, make_config(tmp_path)))) as client:
        response = await client.post("/api/open-design/requests", headers=AUTH, json=body())
        assert response.status == 503


async def test_token_scoped_and_project_privacy(studio):
    client, _cfg, loop = studio
    for headers in ({}, {"Authorization": "Bearer admin-test"}):
        response = await client.post("/api/open-design/requests", json=body(), headers=headers)
        assert response.status == 401
    assert not loop.queue_subjects.called
    response = await client.post("/api/pause", json={}, headers=AUTH)
    assert response.status == 401  # Studio key cannot administer the rest of Fleet.


async def test_submit_queues_without_starting_a_pod(studio, store):
    client, cfg, loop = studio
    response = await client.post("/api/open-design/requests", headers=AUTH, json=body())
    assert response.status == 202
    result = await response.json()
    attempt = await store.get_attempt(result["attempt"])
    run = await store.get_run(result["run"])
    assert attempt.state == State.QUEUED
    assert attempt.lease_expires is None
    assert run.issue is None and run.workflow == "open-design"
    assert loop.queue_subjects.call_args.kwargs["model"] == cfg.models.ic
    assert loop.queue_subjects.call_args.kwargs["by"] == "open-design"
    denied = await client.get(f"/api/open-design/requests/{run.id}")
    assert denied.status == 401


@pytest.mark.parametrize(
    "extra",
    [
        {"model": {"provider": "cloud", "id": "paid"}},
        {"mcp_servers": [{"command": "evil"}]},
        {"resume_session_id": "../../outside"},
        {"prompt": ""},
    ],
)
async def test_rejects_arbitrary_execution_configuration(studio, extra):
    client, _cfg, loop = studio
    response = await client.post("/api/open-design/requests", headers=AUTH, json=body(**extra))
    assert response.status == 400
    assert not loop.queue_subjects.called


async def test_cancel_ejects_only_the_studio_attempt(studio, store):
    client, _cfg, loop = studio
    run = await (await client.post("/api/open-design/requests", headers=AUTH, json=body())).json()
    response = await client.post(f"/api/open-design/requests/{run['run']}/cancel", headers=AUTH, json={})
    assert response.status == 200
    loop.eject.assert_awaited_once_with(run["attempt"], "cancelled in OpenDesign", by="open-design")
    assert (await store.get_attempt(run["attempt"])).state == State.DECLINED


async def test_stream_and_delivery_wait_for_terminal_success(studio, store):
    client, cfg, _loop = studio
    run = await (await client.post("/api/open-design/requests", headers=AUTH, json=body())).json()
    root = Path(cfg.node.workdir) / run["attempt"] / ".fleet-artifacts"
    write_json(root / "project.json", files(index="after"))
    write_json(root / "result.json", {"status": "completed"})
    stream = root / "events.jsonl"
    stream.write_text('{"type":"text","content":"hello"}\n{"type":')
    url = f"/api/open-design/requests/{run['run']}"
    status = await (await client.get(url, headers=AUTH)).json()
    assert status["events"] == [{"type": "text", "content": "hello"}]
    assert status["result"] is None and not status["terminal"]
    assert (await client.get(url + "/project", headers=AUTH)).status == 409
    await store.update_attempt_state(run["attempt"], State.DONE)
    status = await (await client.get(url + f"?cursor={status['cursor']}", headers=AUTH)).json()
    assert status["terminal"] and not status["events"]
    assert status["result"] == {"status": "completed"}
    assert await (await client.get(url + "/project", headers=AUTH)).json() == files(index="after")


async def test_resume_rejects_unknown_and_concurrent_sessions(studio, store):
    client, cfg, _loop = studio
    assert (
        await client.post("/api/open-design/requests", headers=AUTH, json=body(resume_session_id="fleet-" + "a" * 32))
    ).status == 409
    first = await (await client.post("/api/open-design/requests", headers=AUTH, json=body())).json()
    root = Path(cfg.open_design.home) / "sessions" / first["session"].removeprefix("fleet-")
    write_json(root / "native.json", {"id": "od-native"})
    assert (
        await client.post("/api/open-design/requests", headers=AUTH, json=body(resume_session_id=first["session"]))
    ).status == 409
    await store.update_attempt_state(first["attempt"], State.DONE)
    resumed = await client.post(
        "/api/open-design/requests", headers=AUTH, json=body(resume_session_id=first["session"])
    )
    assert resumed.status == 202
    assert (await resumed.json())["session"] == first["session"]


def test_workflow_keeps_sandbox_and_budgets(tmp_path):
    cfg = make_config(tmp_path)
    wf = load_workflows(Path(__file__).parents[1] / "workflows", cfg)["open-design"]
    assert wf.executor == "design" and wf.submit_only
    assert wf.pod_budget.tokens == 300000 and wf.pod_budget.wall_s == 14400
    assert wf.stage("fix").pod.tools == ["announce"]
    assert wf.stage("fix").pod.dsh.subagents == 0
    assert OpenDesignHarness.sandboxed


@pytest.fixture
def native(tmp_path):
    cfg = make_config(
        tmp_path,
        open_design={"home": str(tmp_path / "studio"), "runtime": str(tmp_path / "runtime")},
        harness={"dsh": {"node": sys.executable}},
    )
    binary = Path(cfg.open_design.runtime) / "node_modules/.bin/dsh"
    binary.parent.mkdir(parents=True)
    binary.write_text("""
import json, os, pathlib, sys, time
def emit(**frame): print(json.dumps(dict(v=1, **frame)), flush=True)
emit(type="ready")
command = json.loads(sys.stdin.readline())
home = pathlib.Path(os.environ["DSH_HOME"])
if command["prompt"] == "wait":
    (home / "pid").write_text(str(os.getpid()))
    time.sleep(60)
if command.get("resume_session_id"):
    assert (home / "sessions/native").read_text() == "saved"
    assert command["resume_session_id"] == "native-id"
assert "model" not in command
pathlib.Path("index.html").write_text("<h1>Fleet wrote this</h1>")
(home / "sessions").mkdir(exist_ok=True)
(home / "sessions/native").write_text("saved")
common = dict(request_id=command["request_id"])
emit(type="session", session_id="native-id", **common)
emit(type="text", content="Created the page", **common)
emit(type="usage", input_tokens=11, output_tokens=7, cache_read_tokens=3, **common)
emit(type="result", session_id="native-id", status="completed", output="Done", **common)
""")
    source, session = "a" * 32, "b" * 32
    payload = {**body(), "session": session, "resume": False}
    path = Path(cfg.open_design.home) / "requests" / source / "request.json"
    write_json(path, payload)
    run = SimpleNamespace(subject={"source": source})
    attempt = SimpleNamespace(id="run.1")
    ws = SimpleNamespace(path=tmp_path / "checkout", dsh_home=tmp_path / "home")
    ws.path.mkdir()
    ws.dsh_home.mkdir()
    return cfg, run, attempt, ws, path, payload


async def test_native_dsh_stream_usage_artifacts_and_cold_resume(native):
    cfg, run, attempt, ws, request_path, payload = native
    for resumed in (False, True):
        payload["resume"] = resumed
        write_json(request_path, payload)
        harness = OpenDesignHarness(cfg, run, attempt)
        await harness.prepare_workspace(ws)
        usage, heartbeat = AsyncMock(), AsyncMock()
        result = await harness.run(
            workdir=ws.path,
            dsh_home=ws.dsh_home,
            model=SimpleNamespace(served_name="test", endpoint=""),
            sandbox=NullSandbox(),
            on_heartbeat=heartbeat,
            on_usage=usage,
        )
        assert result.exit_code == 0
        usage.assert_awaited_once_with(14, 7, 3)
        root = harness.request_dir / "output" / attempt.id
        frames = [json.loads(line) for line in (root / "events.jsonl").read_text().splitlines()]
        assert [frame["type"] for frame in frames] == ["session", "text", "usage"]
        assert frames[0]["session_id"] == "fleet-" + "b" * 32
        with tarfile.open(root / "project.tar") as archive:
            assert archive.extractfile("project/index.html").read() == b"<h1>Fleet wrote this</h1>"
        assert json.loads((root / "result.json").read_text())["status"] == "completed"
        with tarfile.open(harness.session_dir / "sessions.tar") as archive:
            assert archive.extractfile("project/native").read() == b"saved"
        (ws.dsh_home / "sessions/native").unlink()  # The next turn must restore persisted session state.


async def test_native_cancel_kills_child_and_never_delivers_success(native):
    cfg, run, attempt, ws, request_path, payload = native
    payload["command"]["prompt"] = "wait"
    write_json(request_path, payload)
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    task = asyncio.create_task(
        harness.run(
            workdir=ws.path,
            dsh_home=ws.dsh_home,
            model=SimpleNamespace(served_name="test", endpoint=""),
            sandbox=NullSandbox(),
            on_heartbeat=AsyncMock(),
            on_usage=AsyncMock(),
        )
    )
    async with asyncio.timeout(5):
        while not (ws.dsh_home / "pid").exists():
            await asyncio.sleep(0.01)
    pid = int((ws.dsh_home / "pid").read_text())
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    assert not (ws.path / ".fleet-artifacts/result.json").exists()


async def test_design_workflow_is_admitted_as_a_dsh_job_with_scoped_tools(store, tmp_path):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    assert loop.workflows["open-design"].executor == "design"
    queued = await loop.queue_subjects(
        REPO,
        [{"kind": "open-design", "ref": "open-design:test", "source": "a" * 32}],
        workflow="open-design",
        by="test",
    )
    attempt = await store.get_attempt(queued["runs"][0]["attempt"])
    assert attempt.harness == "open-design"
    assert attempt.policy.tools == ["announce"]
    assert attempt.state == State.QUEUED


@pytest.mark.parametrize("background_paused", [False, True])
async def test_design_delivery_uses_its_artifacts_and_preserves_extract_evidence(store, tmp_path, background_paused):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    cfg.open_design.enabled = cfg.open_design.admit_while_paused = True
    cfg.open_design.repo = REPO
    await store.kv_set("paused", background_paused)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    class StudioPod(FakeHarness):
        async def run(self, *, workdir, on_usage, on_heartbeat, **kwargs):
            await on_heartbeat()
            await on_usage(123, 45, 6)
            root = workdir / ".fleet-artifacts"
            write_json(root / "result.json", {"status": "completed", "output": "created"})
            generated = workdir / "generated"
            generated.mkdir()
            (generated / "index.html").write_text("<html/>")
            write_archive(generated, root / "project.tar")
            return HarnessResult(outcome=Outcome.DONE, exit_code=0)

    loop.extract_harness_factory = lambda *_args: StudioPod()
    queued = await loop.queue_subjects(
        REPO, [{"kind": "open-design", "ref": "design:one", "source": "a" * 32}], workflow="open-design", by="test"
    )
    await loop.admit_queued()
    await loop.wait_idle()
    attempt = await store.get_attempt(queued["runs"][0]["attempt"])
    assert attempt.state == State.DONE, attempt.reason
    assert await store.kv_get("paused") is background_paused
    assert attempt.tokens_in == 123 and attempt.tokens_out == 45 and attempt.tokens_cache == 6
    artifact = (await store.run_document(attempt.run_id))["artifact"]
    assert artifact["delivered"] is True
    assert "facts.json" in cfg.required_evidence("data-shaped")
    assert "pages/" in cfg.required_evidence("data-shaped")


@pytest.fixture
def transport(monkeypatch, tmp_path):
    import importlib.util
    import queue

    from fleet import open_design_files

    monkeypatch.setitem(sys.modules, "open_design_files", open_design_files)
    spec = importlib.util.spec_from_file_location(
        "studio_transport", Path(__file__).parents[1] / "integrations/open-design/client.py"
    )
    client = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(client)
    project = tmp_path / "projects" / "one"
    project.mkdir(parents=True)
    monkeypatch.setenv("FLEET_OPEN_DESIGN_PROJECTS", str(project.parent))
    monkeypatch.setattr(client.signal, "signal", lambda *_: None)
    incoming = queue.Queue()
    incoming.put(json.dumps(body(cwd=str(project))["command"]) + "\n")
    monkeypatch.setattr(client.sys, "stdin", iter(incoming.get, None))
    frames = []
    monkeypatch.setattr(client, "emit", frames.append)
    calls = []
    responses = {}

    def api(path, payload=None):
        calls.append((path, payload))
        if path == "/capabilities":
            return {"probe": {"v": 1, "runtime": "open-design", "protocol_version": 1}}
        if path == "/requests":
            return {"run": "studio.1", "session": "fleet-session"}
        response = responses[path]
        if isinstance(response, Exception):
            raise response
        return response

    monkeypatch.setattr(client, "api", api)
    yield client, project, frames, calls, responses, incoming
    incoming.put(None)


def test_transport_emits_one_session_before_content_and_applies_delivery(transport):
    client, project, frames, calls, responses, _incoming = transport
    (project / "index.html").write_text("before")
    result = {
        "v": 1,
        "type": "result",
        "request_id": "req-1",
        "session_id": "fleet-session",
        "status": "completed",
        "resume_rejected": False,
    }
    responses["/requests/studio.1?cursor=0"] = {
        "events": [{"type": "session", "session_id": "fleet-session"}, {"type": "text", "content": "Created the page"}],
        "cursor": 20,
        "terminal": True,
        "state": "done",
        "result": result,
    }
    responses["/requests/studio.1/project"] = files(**{"index.html": "generated"})
    client.serve()
    assert [frame["type"] for frame in frames] == ["ready", "session", "thinking", "text", "result"]
    assert frames[1]["session_id"] == frames[-1]["session_id"] == "fleet-session"
    assert not frames[1]["resumed"]
    assert (project / "index.html").read_text() == "generated"
    assert decode_files(calls[1][1]["files"]) == {"index.html": b"before"}
    assert not any(path.endswith("/cancel") for path, _ in calls)


def test_transport_reports_failed_delivery_without_applying_files(transport):
    client, project, frames, calls, responses, _incoming = transport
    (project / "index.html").write_text("before")
    responses["/requests/studio.1?cursor=0"] = {
        "events": [],
        "cursor": 0,
        "terminal": True,
        "state": "blocked",
        "reason": "pod budget exhausted",
        "result": None,
    }
    client.serve()
    assert frames[-1]["status"] == "failed"
    assert frames[-1]["session_id"] == "fleet-session"
    assert frames[-1]["error"]["message"] == "pod budget exhausted"
    assert (project / "index.html").read_text() == "before"
    assert not any(path.endswith("/project") for path, _ in calls)


def test_transport_cancels_accepted_run_when_polling_fails(transport):
    client, _project, frames, calls, responses, _incoming = transport
    responses["/requests/studio.1?cursor=0"] = RuntimeError("Fleet unreachable")
    responses["/requests/studio.1/cancel"] = {}
    with pytest.raises(RuntimeError, match="unreachable"):
        client.serve()
    assert calls[-1] == ("/requests/studio.1/cancel", {})
    assert not any(frame.get("status") == "completed" for frame in frames)


async def test_docker_stdio_keeps_input_open_for_native_execute(native, monkeypatch, tmp_path):
    """Docker's default closed stdin must not turn a design request into early EOF."""
    from fleet.sandbox import DockerSandbox

    cfg, run, attempt, ws, _request_path, _payload = native
    shim = tmp_path / "docker"
    shim.write_text(
        f"#!{sys.executable}\n"
        + """
import os, pathlib, sys
args = sys.argv[1:]
separator = args.index('fleet-run.1')
env = {}
for i, arg in enumerate(args[:separator]):
    if arg == '--env':
        key, value = args[i + 1].split('=', 1)
        env[key] = value
os.chdir(pathlib.Path(env['DSH_HOME']) / 'open-design-project')
if '--interactive' not in args[:separator]:
    os.close(0)
os.execvpe(args[separator + 1], args[separator + 1:], env)
"""
    )
    shim.chmod(0o755)
    sandbox = DockerSandbox(
        cfg.sandbox.model_copy(update={"docker_bin": str(shim)}),
        attempt_id=attempt.id,
        workspace=ws.path,
        dsh_home=ws.dsh_home,
    )
    sandbox.id = "test-container"
    monkeypatch.setattr(sandbox, "handover", AsyncMock())
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    result = await harness.run(
        workdir=ws.path,
        dsh_home=ws.dsh_home,
        model=SimpleNamespace(served_name="test", endpoint=""),
        sandbox=sandbox,
        on_heartbeat=AsyncMock(),
        on_usage=AsyncMock(),
    )
    assert result.outcome == Outcome.DONE
    with tarfile.open(ws.path / ".fleet-artifacts/project.tar") as archive:
        assert archive.extractfile("project/index.html").read() == b"<h1>Fleet wrote this</h1>"


async def test_native_delivers_large_project_and_session(native):
    cfg, run, attempt, ws, _request_path, _payload = native
    binary = Path(cfg.open_design.runtime) / "node_modules/.bin/dsh"
    binary.write_text(
        binary.read_text().replace(
            "common = dict(",
            """
with pathlib.Path("movie.mp4").open("wb") as asset:
    asset.truncate(32 * 1024 * 1024)
with (home / "sessions/large-session").open("wb") as session:
    session.truncate(32 * 1024 * 1024)
pathlib.Path("core.123").write_bytes(b"crash")
common = dict(""",
        )
    )
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    result = await harness.run(
        workdir=ws.path,
        dsh_home=ws.dsh_home,
        model=SimpleNamespace(served_name="test", endpoint=""),
        sandbox=NullSandbox(),
        on_heartbeat=AsyncMock(),
        on_usage=AsyncMock(),
    )
    assert result.outcome == Outcome.DONE
    with tarfile.open(ws.path / ".fleet-artifacts/project.tar") as archive:
        assert archive.getmember("project/movie.mp4").size == 32 * 1024 * 1024
        assert "project/core.123" not in archive.getnames()
    with tarfile.open(harness.session_dir / "sessions.tar") as archive:
        assert archive.getmember("project/large-session").size == 32 * 1024 * 1024


async def test_streamed_upload_download_survives_workspace_cleanup(studio, store, tmp_path):
    client, cfg, _loop = studio
    original = tmp_path / "original"
    original.mkdir()
    with (original / "movie.mp4").open("wb") as handle:
        handle.truncate(32 * 1024 * 1024)
    upload = tmp_path / "upload.tar"
    hashes = write_archive(original, upload, {"command": body()["command"]})
    with upload.open("rb") as handle:
        response = await client.post(
            "/api/open-design/requests", headers={**AUTH, "Content-Type": ARCHIVE_TYPE}, data=handle
        )
        assert response.status == 202, await response.text()
        queued = await response.json()
    run = await store.get_run(queued["run"])
    directory = Path(cfg.open_design.home) / "requests" / run.subject["source"]
    assert json.loads((directory / "request.json").read_text())["files_archive"] == "project.tar"
    assert not list((Path(cfg.open_design.home) / "uploads").iterdir())
    restored = tmp_path / "restored"
    unpack_archive(directory / "project.tar", restored)
    assert manifest(restored) == hashes
    # No workdir remains: the request's durable output must still be collectible.
    output = directory / "output" / queued["attempt"]
    write_archive(restored, output / "project.tar")
    write_json(output / "result.json", {"status": "completed"})
    url = f"/api/open-design/requests/{run.id}"
    assert (await client.get(url + "/project", headers=AUTH)).status == 409
    await store.update_attempt_state(queued["attempt"], State.DONE)
    assert (await (await client.get(url, headers=AUTH)).json())["result"]["status"] == "completed"
    response = await client.get(url + "/project", headers={**AUTH, "Accept": ARCHIVE_TYPE})
    assert response.status == 200 and response.content_type == ARCHIVE_TYPE
    download = tmp_path / "download.tar"
    with download.open("wb") as handle:
        async for chunk in response.content.iter_chunked(65536):
            handle.write(chunk)
    unpack_archive(download, tmp_path / "downloaded")
    assert manifest(tmp_path / "downloaded") == hashes
    # Old JSON clients get an explicit upgrade error, never a false successful run.
    assert (await client.get(url + "/project", headers=AUTH)).status == 406


async def test_archive_submit_rejects_bad_upload_and_cleans_staging(studio):
    client, cfg, loop = studio
    for headers, expected in (({"Content-Type": ARCHIVE_TYPE}, 401), ({**AUTH, "Content-Type": ARCHIVE_TYPE}, 400)):
        response = await client.post("/api/open-design/requests", headers=headers, data=b"not a tar archive")
        assert response.status == expected
    assert not loop.queue_subjects.called
    assert not list((Path(cfg.open_design.home) / "uploads").iterdir())


async def test_native_result_is_preserved_if_archive_delivery_fails(native, monkeypatch):
    cfg, run, attempt, ws, _request_path, _payload = native
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)

    def fail(*_args):
        raise OSError("disk full")

    monkeypatch.setattr("fleet.open_design.write_archive", fail)
    with pytest.raises(OSError, match="disk full"):
        await harness.run(
            workdir=ws.path,
            dsh_home=ws.dsh_home,
            model=SimpleNamespace(served_name="test", endpoint=""),
            sandbox=NullSandbox(),
            on_heartbeat=AsyncMock(),
        )
    output = harness.request_dir / "output" / attempt.id
    assert json.loads((output / "native-result.json").read_text())["status"] == "completed"
    assert not (output / "result.json").exists()
    assert (harness.project / "index.html").read_text() == "<h1>Fleet wrote this</h1>"


def test_transport_streams_large_project_in_both_directions(transport, monkeypatch, tmp_path):
    client, project, frames, calls, responses, _incoming = transport
    with (project / "movie.mp4").open("wb") as handle:
        handle.truncate(32 * 1024 * 1024)
    real_api = client.api
    monkeypatch.setattr(
        client,
        "api",
        lambda path, body=None: (
            {"probe": {"v": 1}, "project_transport": "tar-v1"} if path == "/capabilities" else real_api(path, body)
        ),
    )

    def exchange(path, target, *, upload=False):
        if upload:
            metadata = unpack_archive(target, tmp_path / "server")
            assert metadata["command"]["request_id"] == "req-1"
            assert (tmp_path / "server/movie.mp4").stat().st_size == 32 * 1024 * 1024
            (tmp_path / "server/index.html").write_text("generated")
            return {"run": "studio.1", "session": "fleet-session"}
        write_archive(tmp_path / "server", target)

    monkeypatch.setattr(client, "archive_api", exchange)
    responses["/requests/studio.1?cursor=0"] = {
        "events": [],
        "cursor": 0,
        "terminal": True,
        "state": "done",
        "result": {"status": "completed", "type": "result"},
    }
    client.serve()
    assert (project / "index.html").read_text() == "generated"
    assert (project / "movie.mp4").stat().st_size == 32 * 1024 * 1024
    assert frames[-1]["status"] == "completed"
    assert not any(path.endswith("/cancel") for path, _ in calls)


async def test_output_token_exhaustion_is_not_success(native):
    cfg, run, attempt, ws, _request_path, _payload = native
    binary = Path(cfg.open_design.runtime) / "node_modules/.bin/dsh"
    binary.write_text(
        binary.read_text().replace(
            'status="completed", output="Done"', 'status="completed", stop_reason="max-tokens", output="Still thinking"'
        )
    )
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    result = await harness.run(
        workdir=ws.path,
        dsh_home=ws.dsh_home,
        model=SimpleNamespace(served_name="test", endpoint=""),
        sandbox=NullSandbox(),
        on_heartbeat=AsyncMock(),
    )
    assert result.outcome == Outcome.ERROR
    output = harness.request_dir / "output" / attempt.id
    assert json.loads((output / "native-result.json").read_text())["stop_reason"] == "max-tokens"
    terminal = json.loads((output / "result.json").read_text())
    assert terminal["status"] == "failed" and terminal["error"]["code"] == "MODEL_OUTPUT_LIMIT"
    assert (output / "project.tar").is_file()


async def test_archive_input_prepares_large_project_and_resets_retry(native, tmp_path):
    cfg, run, attempt, ws, request_path, payload = native
    original = tmp_path / "input"
    original.mkdir()
    with (original / "movie.mp4").open("wb") as handle:
        handle.truncate(32 * 1024 * 1024)
    hashes = write_archive(original, request_path.parent / "project.tar")
    payload.pop("files")
    payload["files_archive"] = "project.tar"
    write_json(request_path, payload)
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    assert manifest(harness.project) == hashes
    (harness.project / "partial.html").write_text("unfinished")
    await harness.prepare_workspace(ws)
    assert manifest(harness.project) == hashes


def test_archive_api_uses_file_upload_and_chunked_download(transport, monkeypatch, tmp_path):
    from email.message import Message

    client, *_ = transport
    monkeypatch.setenv("FLEET_OPEN_DESIGN_URL", "http://fleet")
    monkeypatch.setenv("FLEET_OPEN_DESIGN_TOKEN", "test")
    upload = tmp_path / "upload.tar"
    upload.write_bytes(b"archive")

    class Response(io.BytesIO):
        headers = Message()

    response = Response(b'{"run":"one"}')

    def send(request, **kwargs):
        assert not isinstance(request.data, bytes)
        assert request.data.read() == b"archive"
        assert request.headers["Content-length"] == "7"
        return response

    monkeypatch.setattr(client.urllib.request, "urlopen", send)
    assert client.archive_api("/requests", upload, upload=True) == {"run": "one"}

    class ChunkedResponse(Response):
        def read(self, size=-1):
            assert 0 < size <= 1024 * 1024
            return super().read(size)

    response = ChunkedResponse(b"x" * (2 * 1024 * 1024))
    response.headers["Content-Type"] = ARCHIVE_TYPE
    monkeypatch.setattr(client.urllib.request, "urlopen", lambda request, **kwargs: response)
    target = tmp_path / "download.tar"
    client.archive_api("/requests/one/project", target)
    assert target.stat().st_size == 2 * 1024 * 1024


def _image_data(n: int) -> str:
    return base64.b64encode(f"png-bytes-{n}".encode()).decode()


def _digest(n: int) -> str:
    return hashlib.sha256(f"png-bytes-{n}".encode()).hexdigest()[:16]


def _session_log_text(images: int = 5) -> str:
    lines = [json.dumps({"type": "session", "version": 0, "id": "native-id", "cwd": "/workspace/open-design-project"})]
    seq = 0
    for i in range(1, images + 1):
        seq += 1
        lines.append(
            json.dumps(
                {
                    "type": "user/message",
                    "seq": seq,
                    "time": f"2026-09-16T04:00:{i:02d}Z",
                    "data": {
                        "id": f"msg-{i}",
                        "role": "user",
                        "source": "studio",
                        "content": [
                            {"type": "text", "text": f"make it look like screenshot {i}"},
                            {"type": "image", "mimeType": "image/png", "data": _image_data(i)},
                        ],
                    },
                }
            )
        )
        seq += 1
        lines.append(
            json.dumps(
                {
                    "type": "assistant/message",
                    "seq": seq,
                    "time": f"2026-09-16T04:01:{i:02d}Z",
                    "data": {
                        "id": f"as-{i}",
                        "role": "assistant",
                        "content": [{"type": "text", "text": f"updated pass {i}"}],
                    },
                }
            )
        )
    return "\n".join(lines) + "\n"


def _write_session_log(root: Path, name: str = "session.jsonl.zstd", text: str | None = None) -> Path:
    text = text or _session_log_text()
    log_dir = root / "workspace-open-design-project" / "session-abc123def456"
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / name
    if name.endswith((".zstd", ".zst")):
        path.write_bytes(zstandard.ZstdCompressor().compress(text.encode()))
    else:
        path.write_text(text, encoding="utf-8")
    return path


def _zstd_text(blob: bytes) -> str:
    return zstandard.ZstdDecompressor().stream_reader(io.BytesIO(blob), read_across_frames=True).read().decode()


def _log_records(path: Path) -> list[dict]:
    from fleet.harness.dsh import session_records

    return list(session_records(path))


def _log_images(records) -> list[dict]:
    return [
        block
        for record in records
        if record.get("type") == "user/message"
        for block in record["data"]["content"]
        if isinstance(block, dict) and block.get("type") == "image"
    ]


def test_session_image_cap_keeps_newest_and_reports_drops(tmp_path):
    from fleet.open_design import cap_session_images

    log = _write_session_log(tmp_path)
    dropped = cap_session_images(tmp_path, 4)
    assert len(dropped) == 1
    entry = dropped[0]
    assert entry["file"] == "workspace-open-design-project/session-abc123def456/session.jsonl.zstd"
    assert (entry["seq"], entry["message"], entry["block"]) == (1, "msg-1", 1)
    assert entry["mimeType"] == "image/png"
    assert entry["sha256"] == _digest(1)

    records = _log_records(log)
    assert [block["data"] for block in _log_images(records)] == [_image_data(i) for i in (2, 3, 4, 5)]
    first = next(r for r in records if r["type"] == "user/message" and r["data"]["id"] == "msg-1")
    assert first["data"]["content"][0] == {"type": "text", "text": "make it look like screenshot 1"}
    placeholder = first["data"]["content"][1]
    assert placeholder["type"] == "text" and _digest(1) in placeholder["text"] and "4" in placeholder["text"]
    # Untouched records keep every field: header and all assistant messages.
    assert records[0]["type"] == "session" and records[0]["id"] == "native-id"
    assert [r["data"]["id"] for r in records if r["type"] == "assistant/message"] == [f"as-{i}" for i in range(1, 6)]
    # The capped copy converges: a second pass drops nothing and rewrites no bytes.
    before = log.read_bytes()
    assert cap_session_images(tmp_path, 4) == []
    assert log.read_bytes() == before


def test_session_image_cap_disabled_at_zero_or_missing(tmp_path):
    from fleet.open_design import cap_session_images

    log = _write_session_log(tmp_path)
    before = log.read_bytes()
    assert cap_session_images(tmp_path, 0) == []
    assert cap_session_images(tmp_path / "no-such-root", 4) == []
    assert log.read_bytes() == before


def test_session_image_cap_plain_jsonl_and_unparseable_lines(tmp_path):
    from fleet.open_design import cap_session_images

    def user(seq, mid, images):
        return json.dumps(
            {
                "type": "user/message",
                "seq": seq,
                "time": f"2026-09-16T04:00:{seq:02d}Z",
                "data": {
                    "id": mid,
                    "role": "user",
                    "source": "studio",
                    "content": [{"type": "image", "mimeType": "image/png", "data": _image_data(n)} for n in images],
                },
            }
        )

    text = "\n".join(
        [
            '{"type":"session","version":0,"id":"native-id"}',
            user(1, "m1", (1, 2)),
            "truncated line that is not json",
            user(2, "m2", (3,)),
            json.dumps(
                {
                    "type": "assistant/message",
                    "seq": 3,
                    "time": "2026-09-16T04:01:03Z",
                    "data": {"id": "a3", "role": "assistant", "content": [{"type": "text", "text": "ok"}]},
                }
            ),
            user(4, "m4", (4, 5)),
        ]
    ) + "\n"
    log = _write_session_log(tmp_path, name="session.jsonl", text=text)
    dropped = cap_session_images(tmp_path, 3)
    assert [entry["sha256"] for entry in dropped] == [_digest(1), _digest(2)]
    assert [entry["message"] for entry in dropped] == ["m1", "m1"]
    assert [entry["block"] for entry in dropped] == [0, 1]
    assert "truncated line that is not json" in log.read_text(encoding="utf-8")
    records = _log_records(log)
    assert [block["data"] for block in _log_images(records)] == [_image_data(i) for i in (3, 4, 5)]
    assistant = next(r for r in records if r["type"] == "assistant/message")
    assert assistant == {
        "type": "assistant/message",
        "seq": 3,
        "time": "2026-09-16T04:01:03Z",
        "data": {"id": "a3", "role": "assistant", "content": [{"type": "text", "text": "ok"}]},
    }


async def test_native_run_caps_persisted_session_and_logs_drops(native):
    cfg, run, attempt, ws, _request_path, _payload = native
    cfg.open_design.max_request_images = 4
    _write_session_log(Path(cfg.open_design.home) / "sessions" / ("b" * 32) / "sessions")
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    result = await harness.run(
        workdir=ws.path,
        dsh_home=ws.dsh_home,
        model=SimpleNamespace(served_name="test", endpoint=""),
        sandbox=NullSandbox(),
        on_heartbeat=AsyncMock(),
        on_usage=AsyncMock(),
    )
    assert result.outcome == Outcome.DONE
    root = harness.request_dir / "output" / attempt.id
    frames = [json.loads(line) for line in (root / "events.jsonl").read_text().splitlines()]
    assert frames[0]["type"] == "dropped-images"
    assert frames[0]["request_id"] == "req-1"
    assert frames[0]["max_images"] == 4
    assert [entry["message"] for entry in frames[0]["dropped"]] == ["msg-1"]
    assert json.loads((root / "dropped-images.json").read_text()) == {
        "max_images": 4,
        "dropped": frames[0]["dropped"],
    }
    assert (ws.path / ".fleet-artifacts/dropped-images.json").is_file()
    # The persisted session converges to the newest 4 images for the next turn.
    member = "project/workspace-open-design-project/session-abc123def456/session.jsonl.zstd"

    def archived_records():
        with tarfile.open(harness.session_dir / "sessions.tar") as archive:
            return [json.loads(line) for line in _zstd_text(archive.extractfile(member).read()).splitlines()]

    assert [block["data"] for block in _log_images(archived_records())] == [_image_data(i) for i in (2, 3, 4, 5)]
    # The resumed turn restores the capped archive and drops nothing new.
    payload = {**_payload, "resume": True}
    write_json(_request_path, payload)
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    result = await harness.run(
        workdir=ws.path,
        dsh_home=ws.dsh_home,
        model=SimpleNamespace(served_name="test", endpoint=""),
        sandbox=NullSandbox(),
        on_heartbeat=AsyncMock(),
        on_usage=AsyncMock(),
    )
    assert result.outcome == Outcome.DONE
    frames = [json.loads(line) for line in (root / "events.jsonl").read_text().splitlines()]
    assert not [frame for frame in frames if frame.get("type") == "dropped-images"]
    assert [block["data"] for block in _log_images(archived_records())] == [_image_data(i) for i in (2, 3, 4, 5)]


async def test_long_event_stream_is_persisted_without_aggregate_size_cap(native):
    cfg, run, attempt, ws, _request_path, _payload = native
    binary = Path(cfg.open_design.runtime) / "node_modules/.bin/dsh"
    binary.write_text(
        binary.read_text().replace(
            'emit(type="text", content="Created the page", **common)',
            'for _ in range(66): emit(type="thinking", content="x" * (512 * 1024), **common)',
        )
    )
    harness = OpenDesignHarness(cfg, run, attempt)
    await harness.prepare_workspace(ws)
    result = await harness.run(
        workdir=ws.path,
        dsh_home=ws.dsh_home,
        model=SimpleNamespace(served_name="test", endpoint=""),
        sandbox=NullSandbox(),
        on_heartbeat=AsyncMock(),
    )
    assert result.outcome == Outcome.DONE
    assert (harness.request_dir / "output" / attempt.id / "events.jsonl").stat().st_size > 32 * 1024 * 1024
