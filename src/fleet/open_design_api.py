"""A scoped token can submit, observe and cancel only OpenDesign work."""

from __future__ import annotations

import asyncio
import hmac
import json
import os
import tarfile
import tempfile
import uuid
from pathlib import Path
from typing import Any

from aiohttp import web

from fleet.model import TERMINAL_STATES, State
from fleet.open_design import identifier, request_directory, write_json
from fleet.open_design_files import ARCHIVE_TYPE, CHUNK_BYTES, MAX_BYTES, decode_files, snapshot, unpack_archive

_LOCK = web.AppKey("open_design_submit_lock", asyncio.Lock)
STOPPED = TERMINAL_STATES


def authorize(request: web.Request) -> Any:
    from fleet.api import CFG_KEY

    cfg = request.app[CFG_KEY]
    if not cfg.open_design.enabled:
        raise web.HTTPServiceUnavailable(text="OpenDesign transport is disabled")
    expected = os.environ.get(cfg.open_design.token_env, "")
    header = request.headers.get("Authorization", "")
    if not expected or not hmac.compare_digest(header, "Bearer " + expected):
        raise web.HTTPUnauthorized(text="invalid studio token")
    return cfg


def identity(kind: str) -> dict[str, Any]:
    return {
        "v": 1,
        "type": kind,
        "runtime": "open-design",
        "protocol_version": 1,
        "plugin_version": "0.1.0",
        "capabilities": {"session_resume": True, "session_cancel": True, "structured_events": True},
    }


async def capabilities(request: web.Request) -> web.Response:
    cfg = authorize(request)
    if not (Path(cfg.open_design.template_home) / "profiles/open-design/package.json").is_file():
        raise web.HTTPServiceUnavailable(text="Fleet's OpenDesign DSH profile is not installed")
    manifest = Path(cfg.open_design.runtime) / "node_modules/@deepseek-ai/dsh/package.json"
    if not manifest.is_file():
        raise web.HTTPServiceUnavailable(text="Fleet's compatible DSH runtime is not installed")
    version = json.loads(manifest.read_text())["version"]
    return web.json_response(
        {
            "version": version,
            "project_transport": "tar-v1",
            "probe": identity("probe"),
            "models": {
                "v": 1,
                "type": "models",
                "runtime": "open-design",
                "models": [{"provider": "fleet", "provider_name": "Fleet", "id": cfg.models.ic, "name": cfg.models.ic}],
            },
        }
    )


async def _json_body(request: web.Request) -> dict[str, Any]:
    body = bytearray()
    async for chunk in request.content.iter_chunked(65536):
        body.extend(chunk)
        if len(body) > MAX_BYTES * 2:
            raise web.HTTPRequestEntityTooLarge(max_size=MAX_BYTES * 2, actual_size=len(body))
    try:
        value = json.loads(body)
        if not isinstance(value, dict):
            raise ValueError()
        return value
    except ValueError:
        raise web.HTTPBadRequest(text="invalid studio JSON") from None


async def submit(request: web.Request) -> web.Response:
    cfg = authorize(request)
    if request.content_type != ARCHIVE_TYPE:
        return await _submit(request, cfg, await _json_body(request))
    uploads = Path(cfg.open_design.home) / "uploads"
    uploads.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=uploads) as directory:
        archive = Path(directory) / "project.tar"
        with archive.open("wb") as handle:
            archive.chmod(0o600)
            async for chunk in request.content.iter_chunked(CHUNK_BYTES):
                handle.write(chunk)
        try:
            body = await asyncio.to_thread(unpack_archive, archive, Path(directory) / "validate")
        except (ValueError, tarfile.TarError, EOFError) as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None
        return await _submit(request, cfg, body, archive)


async def _submit(request: web.Request, cfg: Any, body: dict, archive: Path | None = None) -> web.Response:
    from fleet.api import RECONCILE_KEY, STORE_KEY

    try:
        command = body["command"]
        if (
            not isinstance(command, dict)
            or command.get("v") != 1
            or command.get("type") != "execute"
            or any(not isinstance(command.get(k), str) or not command[k] for k in ("request_id", "cwd", "prompt"))
            or len(command["prompt"]) > 2_000_000
            or len(command["request_id"]) > 200
        ):
            raise ValueError("invalid execute command")
        if command.get("mcp_servers", []):
            raise ValueError("remote MCP servers are not supported by this DSH profile")
        command["mcp_servers"] = []
        chosen = command.get("model")
        if chosen and chosen != {"provider": "fleet", "id": cfg.models.ic}:
            raise ValueError("select a model from Fleet's catalog")
        if archive is None:
            decode_files(body["files"])
        resume = command.get("resume_session_id")
        session = identifier(resume.removeprefix("fleet-")) if resume else uuid.uuid4().hex
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise web.HTTPBadRequest(text=str(exc)) from None
    loop, store = request.app[RECONCILE_KEY], request.app[STORE_KEY]
    if loop is None:
        raise web.HTTPServiceUnavailable(text="Fleet admission is unavailable")
    directory = Path(cfg.open_design.home) / "sessions" / session
    async with request.app[_LOCK]:
        previous = directory / "active.json"
        if resume and not (directory / "native.json").is_file():
            raise web.HTTPConflict(text="Fleet session is unavailable; start a new conversation")
        if previous.exists():
            active = json.loads(previous.read_text())
            attempt = await store.get_attempt(active["attempt"])
            if attempt is not None and attempt.state not in STOPPED:
                raise web.HTTPConflict(text="this Fleet session already has a running turn")
        source = uuid.uuid4().hex
        target = request_directory(cfg, source)
        target.mkdir(mode=0o700, parents=True, exist_ok=True)
        if archive is not None:
            archive.replace(target / "project.tar")
        write_json(
            target / "request.json",
            {
                "command": command,
                "session": session,
                "resume": bool(resume),
                **({"files_archive": "project.tar"} if archive is not None else {"files": body["files"]}),
            },
        )
        try:
            queued = await loop.queue_subjects(
                cfg.open_design.repo,
                [{"kind": "open-design", "ref": "open-design:" + source, "source": source}],
                workflow="open-design",
                model=cfg.models.ic,
                by="open-design",
            )
        except Exception:
            # No silent success: admission/queue failure remains a failed request.
            raise web.HTTPServiceUnavailable(text="Fleet could not queue the design request") from None
        run = queued["runs"][0]
        write_json(directory / "active.json", run)
    return web.json_response({"run": run["run"], "attempt": run["attempt"], "session": "fleet-" + session}, status=202)


async def locate(request: web.Request) -> tuple[Any, Any, Any, Path]:
    from fleet.api import STORE_KEY

    cfg = authorize(request)
    store = request.app[STORE_KEY]
    run = await store.get_run(request.match_info["run_id"])
    if run is None or run.workflow != "open-design" or not run.subject:
        raise web.HTTPNotFound(text="no such studio run")
    attempts = await store.list_attempts(run_id=run.id)
    if not attempts:
        raise web.HTTPNotFound(text="studio attempt is unavailable")
    attempt = max(attempts, key=lambda a: a.n)
    root = request_directory(cfg, run.subject["source"]) / "output" / attempt.id
    if not root.is_dir():
        root = Path(cfg.node.workdir) / attempt.id / ".fleet-artifacts"
    return cfg, run, attempt, root


async def status(request: web.Request) -> web.Response:
    _cfg, run, attempt, root = await locate(request)
    try:
        cursor = int(request.query.get("cursor", "0"))
        if cursor < 0:
            raise ValueError()
    except ValueError:
        raise web.HTTPBadRequest(text="invalid stream cursor") from None
    frames = []
    stream = root / "events.jsonl"
    if stream.is_file() and not stream.is_symlink():
        with stream.open("rb") as handle:
            if cursor > stream.stat().st_size:
                cursor = 0  # A same-attempt infrastructure retry replaced the stream.
            handle.seek(cursor)
            for _ in range(200):
                line = handle.readline(1024 * 1024)
                if not line.endswith(b"\n"):
                    break
                frames.append(json.loads(line))
                cursor = handle.tell()
    terminal = attempt.state in STOPPED
    result = None
    if terminal and (root / "result.json").is_file():
        result = json.loads((root / "result.json").read_text())
    return web.json_response(
        {
            "run": run.id,
            "state": str(attempt.state),
            "reason": attempt.reason,
            "events": frames,
            "cursor": cursor,
            "terminal": terminal,
            "result": result,
        }
    )


async def project(request: web.Request) -> web.Response:
    _cfg, _run, attempt, root = await locate(request)
    if attempt.state != State.DONE:
        raise web.HTTPConflict(text="design files have not been delivered")
    archive = root / "project.tar"
    if archive.is_file() and not archive.is_symlink():
        if ARCHIVE_TYPE in request.headers.get("Accept", ""):
            return web.FileResponse(archive, headers={"Content-Type": ARCHIVE_TYPE})
        # Existing clients can still collect small projects during a rolling upgrade.
        with tempfile.TemporaryDirectory() as directory:
            staging = Path(directory)
            try:
                await asyncio.to_thread(unpack_archive, archive, staging)
                result = await asyncio.to_thread(snapshot, staging)
            except ValueError:
                raise web.HTTPNotAcceptable(
                    text="update the studio transport to download this project as tar-v1"
                ) from None
            return web.json_response(result)
    path = root / "project.json"
    if not path.is_file() or path.is_symlink():
        raise web.HTTPGone(text="design artifact is no longer available")
    return web.json_response(json.loads(path.read_text()))


async def cancel(request: web.Request) -> web.Response:
    from fleet.api import RECONCILE_KEY

    _cfg, _run, attempt, _root = await locate(request)
    if attempt.state not in STOPPED:
        await request.app[RECONCILE_KEY].eject(attempt.id, "cancelled in OpenDesign", by="open-design")
    return web.json_response({"ok": True})


def install(app: web.Application) -> None:
    app[_LOCK] = asyncio.Lock()
    app.add_routes(
        [
            web.get("/api/open-design/capabilities", capabilities),
            web.post("/api/open-design/requests", submit),
            web.get("/api/open-design/requests/{run_id}", status),
            web.get("/api/open-design/requests/{run_id}/project", project),
            web.post("/api/open-design/requests/{run_id}/cancel", cancel),
        ]
    )
