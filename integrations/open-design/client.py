"""DSH stdio transport installed beside open_design_files.py in the studio image."""

from __future__ import annotations

import json
import os
import queue
import shutil
import signal
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from open_design_files import ARCHIVE_TYPE, CHUNK_BYTES, apply_archive, apply_files, snapshot, write_archive


def api(path: str, body: Any = None) -> Any:
    base = os.environ["FLEET_OPEN_DESIGN_URL"].rstrip("/")
    token = os.environ["FLEET_OPEN_DESIGN_TOKEN"]
    request = urllib.request.Request(
        base + "/api/open-design" + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Fleet returned {exc.code}: {exc.read(1000).decode(errors='replace')}") from None


def archive_api(path: str, target: Path, *, upload: bool = False) -> Any:
    """Stream file bodies in both directions; only small response metadata is JSON."""
    base = os.environ["FLEET_OPEN_DESIGN_URL"].rstrip("/")
    headers = {"Authorization": "Bearer " + os.environ["FLEET_OPEN_DESIGN_TOKEN"], "Accept": ARCHIVE_TYPE}
    with target.open("rb" if upload else "wb") as handle:
        if upload:
            headers.update({"Content-Type": ARCHIVE_TYPE, "Content-Length": str(target.stat().st_size)})
        request = urllib.request.Request(
            base + "/api/open-design" + path, data=handle if upload else None, headers=headers
        )
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                if upload:
                    return json.load(response)
                if response.headers.get_content_type() != ARCHIVE_TYPE:
                    raise ValueError("Fleet did not return a project archive")
                shutil.copyfileobj(response, handle, CHUNK_BYTES)
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"Fleet returned {exc.code}: {exc.read(1000).decode(errors='replace')}") from None


def emit(frame: Any) -> None:
    print(json.dumps(frame), flush=True)


def serve() -> None:
    capabilities = api("/capabilities")
    emit({**capabilities["probe"], "type": "ready"})
    commands: queue.Queue[Any] = queue.Queue()

    def read() -> None:
        try:
            for line in sys.stdin:
                if line.strip():
                    commands.put(json.loads(line))
        finally:
            commands.put(None)

    threading.Thread(target=read, daemon=True).start()
    command = commands.get()
    if not isinstance(command, dict) or command.get("type") != "execute":
        raise ValueError("expected an OpenDesign execute command")
    project = Path(command["cwd"]).resolve(strict=True)
    allowed = Path(os.environ.get("FLEET_OPEN_DESIGN_PROJECTS", "/app/.od/projects")).resolve(strict=True)
    if project == allowed or not project.is_relative_to(allowed):
        raise ValueError("request cwd is outside OpenDesign's project directory")
    streamed = capabilities.get("project_transport") == "tar-v1"
    if streamed:
        with tempfile.TemporaryDirectory(prefix="fleet-upload-") as directory:
            archive = Path(directory) / "project.tar"
            original = write_archive(project, archive, {"command": command})
            queued = archive_api("/requests", archive, upload=True)
    else:
        original = snapshot(project)
        queued = api("/requests", {"command": command, "files": original})
    run, session = queued["run"], queued["session"]
    cursor = 0
    done = False
    stopped = threading.Event()

    def stop(_signum: int, _frame: Any) -> None:
        stopped.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    emit(
        {
            "v": 1,
            "type": "session",
            "request_id": command["request_id"],
            "session_id": session,
            "resumed": bool(command.get("resume_session_id")),
        }
    )
    emit(
        {
            "v": 1,
            "type": "thinking",
            "request_id": command["request_id"],
            "content": f"Queued Fleet run {run}; waiting for admission.\n",
        }
    )
    try:
        while True:
            with_cancel = stopped.is_set()
            while not commands.empty():
                incoming = commands.get_nowait()
                if incoming is None or (
                    incoming.get("type") == "cancel" and incoming.get("request_id") == command["request_id"]
                ):
                    with_cancel = True
            if with_cancel:
                api(f"/requests/{run}/cancel", {})
                emit(
                    {
                        "v": 1,
                        "type": "result",
                        "request_id": command["request_id"],
                        "status": "cancelled",
                        "session_id": session,
                        "resume_rejected": False,
                    }
                )
                done = True
                return
            response = api(f"/requests/{run}?cursor={cursor}")
            for event in response["events"]:
                if event["type"] == "session":
                    if event["session_id"] != session:
                        raise ValueError("Fleet returned a different session")
                else:
                    emit(event)
            cursor = response["cursor"]
            if response["terminal"]:
                # Drain the rest of a terminal stream before the result.
                if len(response["events"]) == 200:
                    continue
                terminal = response.get("result")
                if response["state"] == "done" and terminal and terminal["status"] == "completed":
                    if streamed:
                        with tempfile.TemporaryDirectory(prefix="fleet-download-") as directory:
                            archive = Path(directory) / "project.tar"
                            archive_api(f"/requests/{run}/project", archive)
                            apply_archive(project, original, archive)
                    else:
                        generated = api(f"/requests/{run}/project")
                        apply_files(project, original, generated)
                else:
                    terminal = {
                        "v": 1,
                        "type": "result",
                        "request_id": command["request_id"],
                        "status": "failed",
                        "session_id": session,
                        "resume_rejected": bool(terminal and terminal.get("resume_rejected")),
                        "error": {
                            "code": "FLEET_RUN_FAILED",
                            "message": str(response.get("reason") or terminal or response["state"]),
                        },
                    }
                emit(terminal)
                done = True
                return
            stopped.wait(0.5)
    finally:
        if not done:
            try:
                api(f"/requests/{run}/cancel", {})
            except Exception as exc:
                print(f"Fleet cancellation failed for {run}: {exc}", file=sys.stderr)


def main() -> None:
    args = sys.argv[1:]
    if "--version" in args:
        print(api("/capabilities")["version"])
    elif "--probe" in args:
        emit(api("/capabilities")["probe"])
    elif "--models" in args:
        emit(api("/capabilities")["models"])
    elif "--stdio" in args:
        serve()
    else:
        raise ValueError("Fleet's DSH transport supports --version, --probe, --models, and --stdio")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Fleet transport: {error}", file=sys.stderr)
        sys.exit(1)
