"""OpenDesign's native DSH protocol, executed under Fleet's sentinel and lease."""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from fleet.harness.base import HarnessResult
from fleet.harness.dsh import ZSTD_MAGIC, DshHarness, read_capped, session_logs
from fleet.harness.runner import artifacts_dir
from fleet.model import Outcome
from fleet.open_design_files import apply_archive, apply_files, manifest, write_archive

PROJECT_PATH = Path("/workspace/open-design-project")
ID_RE = re.compile(r"^[a-f0-9]{32}$")

#: The pinned runtime (DSH 0.1.2-rc.1) logs the conversation as v0 JSONL:
#: a header line plus {type, seq, time, data} records; a user message's data
#: is {id, role, content, source} and its content blocks replay verbatim into
#: the model prompt. That is the only record type the image cap touches.
USER_MESSAGE_TYPES = ("user/message",)
IMAGE_BLOCK_TYPE = "image"


def identifier(value: Any) -> str:
    if not isinstance(value, str) or not ID_RE.fullmatch(value):
        raise ValueError("invalid studio request/session id")
    return value


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(value, handle)
    temporary.chmod(0o600)
    temporary.replace(path)


def request_directory(cfg: Any, source: str) -> Path:
    return Path(cfg.open_design.home) / "requests" / identifier(source)


def _is_image_block(block: Any) -> bool:
    return isinstance(block, dict) and block.get("type") == IMAGE_BLOCK_TYPE


def _image_identity(block: dict[str, Any]) -> tuple[str, str]:
    """Deterministic `(mime, sha256-prefix)` naming a dropped image block."""
    mime = block.get("mimeType")
    if not isinstance(mime, str) or not mime:
        for key in ("mime_type", "mediaType", "media_type"):
            candidate = block.get(key)
            if isinstance(candidate, str) and candidate:
                mime = candidate
                break
    mime = mime if isinstance(mime, str) and mime else "image"
    for key in ("data", "dataUrl", "url", "uri", "path"):
        value = block.get(key)
        if not isinstance(value, str) or not value:
            continue
        payload = value.split(",", 1)[1] if value.startswith("data:") and "," in value else value
        try:
            return mime, hashlib.sha256(base64.b64decode(payload, validate=True)).hexdigest()[:16]
        except (binascii.Error, ValueError):
            return mime, hashlib.sha256(value.encode("utf-8", "replace")).hexdigest()[:16]
    return mime, hashlib.sha256(json.dumps(block, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _placeholder(block: dict[str, Any], limit: int) -> dict[str, str]:
    mime, digest = _image_identity(block)
    return {
        "type": "text",
        "text": (
            f"[Fleet dropped this image ({mime}, sha256 {digest}): the served model accepts at most "
            f"{limit} image(s) per prompt, so only the {limit} newest are replayed.]"
        ),
    }


def _user_message_content(record: Any) -> list[Any] | None:
    if not isinstance(record, dict) or record.get("type") not in USER_MESSAGE_TYPES:
        return None
    data = record.get("data")
    if not isinstance(data, dict):
        return None
    content = data.get("content")
    return list(content) if isinstance(content, list) else None


def _log_lines(path: Path) -> Iterator[bytes]:
    """Decompressed JSONL lines (zstd or plain), each carrying its ending."""
    with path.open("rb") as source:
        compressed = source.read(len(ZSTD_MAGIC)) == ZSTD_MAGIC
        source.seek(0)
        stream: Any = source
        if compressed:
            import zstandard  # noqa: PLC0415 - a log without the wheel is just untouched

            stream = zstandard.ZstdDecompressor().stream_reader(source, read_across_frames=True)
        buffer = b""
        while chunk := stream.read(1024 * 1024):
            buffer += chunk
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                yield line + b"\n"
        if buffer:
            yield buffer


def _cap_session_log(path: Path, root: Path, limit: int) -> list[dict[str, Any]]:
    """Cap one session log in place; return one report entry per dropped image.

    Only image blocks inside user messages are replaced, and only by the named
    text placeholder: every other byte of every record passes through, and
    unparseable lines are kept verbatim. The log stays zstd when it began so.
    """
    total = 0
    for line in _log_lines(path):
        try:
            record = json.loads(line)
        except ValueError:
            continue
        content = _user_message_content(record)
        if content is not None:
            total += sum(1 for block in content if _is_image_block(block))
    excess = total - limit
    if excess <= 0:
        return []

    with path.open("rb") as head:
        compressed = head.read(len(ZSTD_MAGIC)) == ZSTD_MAGIC
    dropped: list[dict[str, Any]] = []
    rewritten: list[bytes] = []
    seen = 0
    for line in _log_lines(path):
        try:
            record = json.loads(line)
        except ValueError:
            rewritten.append(line)
            continue
        content = _user_message_content(record)
        if content is not None and any(_is_image_block(block) for block in content):
            new_content: list[Any] = []
            changed = False
            for index, block in enumerate(content):
                if not _is_image_block(block):
                    new_content.append(block)
                    continue
                if seen < excess:
                    mime, digest = _image_identity(block)
                    dropped.append(
                        {
                            "file": str(path.relative_to(root)),
                            "seq": record.get("seq") if isinstance(record.get("seq"), int) else None,
                            "time": record.get("time") if isinstance(record.get("time"), str) else None,
                            "message": record["data"].get("id")
                            if isinstance(record["data"].get("id"), str)
                            else None,
                            "block": index,
                            "mimeType": mime,
                            "sha256": digest,
                        }
                    )
                    new_content.append(_placeholder(block, limit))
                    changed = True
                else:
                    new_content.append(block)
                seen += 1
            if changed:
                record["data"]["content"] = new_content
                rewritten.append(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
                continue
        rewritten.append(line)

    mode = stat.S_IMODE(path.stat().st_mode)
    temporary = path.with_name(path.name + ".cap-tmp")
    with temporary.open("wb") as handle:
        if compressed:
            import zstandard

            with zstandard.ZstdCompressor().stream_writer(handle) as writer:
                for line in rewritten:
                    writer.write(line)
        else:
            for line in rewritten:
                handle.write(line)
    os.chmod(temporary, mode)
    os.replace(temporary, path)
    return dropped


def cap_session_images(sessions_root: Path, limit: int) -> list[dict[str, Any]]:
    """Cap the replayed conversation's images in every persisted session log.

    Each session log keeps its newest `limit` image blocks; older ones become
    a deterministic text placeholder that names the dropped image. `limit <= 0`
    disables the cap and passes every byte through. Returns the drop report the
    run log carries (`dropped-images` frame and artifact); empty when nothing
    was dropped or the cap is disabled.
    """
    if limit <= 0 or not sessions_root.is_dir():
        return []
    dropped: list[dict[str, Any]] = []
    for path in session_logs(sessions_root):
        dropped.extend(_cap_session_log(path, sessions_root, limit))
    return dropped


class OpenDesignHarness(DshHarness):
    name = "open-design"

    def __init__(self, cfg: Any, run: Any, attempt: Any) -> None:
        super().__init__(cfg, attempt_id=attempt.id, allow_subagents=False)
        self.fleet_config = cfg
        self.request_dir = request_directory(cfg, run.subject["source"])
        self.request = json.loads((self.request_dir / "request.json").read_text())
        self.session_dir = Path(cfg.open_design.home) / "sessions" / identifier(self.request["session"])
        self.project: Path | None = None

    @property
    def profile(self) -> str:
        return "open-design"

    @property
    def runtime_mounts(self) -> tuple[tuple[Path, Path, str], ...]:
        assert self.project is not None
        runtime = Path(self.fleet_config.open_design.runtime)
        if not runtime.is_absolute() or not (runtime / "node_modules/.bin/dsh").is_file():
            raise ValueError("OpenDesign's compatible DSH runtime is not installed")
        return ((runtime, runtime, "ro"), (self.project, PROJECT_PATH, "rw"))

    async def prepare_workspace(self, ws: Any) -> None:
        # Keep project writes outside the immutable source checkout. The stable
        # in-pod path is the same on later turns, including cold DSH resumes.
        self.project = ws.dsh_home / "open-design-project"
        self.project.mkdir(exist_ok=True)
        # A retry starts from the same submitted snapshot, never a half-finished output.
        archive = self.request_dir / "project.tar"
        if not self.request.get("files_archive"):
            # Convert legacy input once; retries may contain large generated assets.
            with tempfile.TemporaryDirectory(dir=self.request_dir) as directory:
                staging = Path(directory)
                apply_files(staging, [], self.request["files"])
                await asyncio.to_thread(write_archive, staging, archive)
        before = await asyncio.to_thread(manifest, self.project)
        await asyncio.to_thread(apply_archive, self.project, before, archive)

    async def run(
        self,
        *,
        workdir: Path,
        dsh_home: Path,
        model: Any,
        sandbox: Any,
        on_heartbeat: Any,
        on_usage: Any = None,
        **_kwargs: Any,
    ) -> HarnessResult:
        evidence = artifacts_dir(workdir)
        evidence.mkdir(exist_ok=True)
        output = self.request_dir / "output" / self.attempt_id
        output.mkdir(mode=0o700, parents=True, exist_ok=True)
        # A retry must never reuse a prior successful delivery marker.
        for name in ("project.tar", "result.json", "native-result.json", "dropped-images.json"):
            (output / name).unlink(missing_ok=True)
            (evidence / name).unlink(missing_ok=True)
        self.session_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        stored_sessions = self.session_dir / "sessions"
        session_archive = self.session_dir / "sessions.tar"
        if session_archive.is_file():
            destination = dsh_home / "sessions"
            destination.mkdir(exist_ok=True)
            before = await asyncio.to_thread(manifest, destination)
            await asyncio.to_thread(apply_archive, destination, before, session_archive)
        elif stored_sessions.exists():
            shutil.copytree(stored_sessions, dsh_home / "sessions", dirs_exist_ok=True)
        # Cap the replayed conversation at the served model's image limit
        # (vLLM `--limit-mm-per-prompt image=N`) before the runtime replays the
        # persisted session into the prompt. Only this per-pod working copy is
        # rewritten — the studio keeps its own uncapped conversation — and the
        # archived session converges to the newest N images.
        limit = self.fleet_config.open_design.max_request_images
        dropped: list[dict[str, Any]] = []
        if limit > 0:
            dropped = await asyncio.to_thread(cap_session_images, dsh_home / "sessions", limit)
        command = dict(self.request["command"])
        original_cwd = command["cwd"]
        command["cwd"] = str(PROJECT_PATH)
        command["prompt"] = command["prompt"].replace(original_cwd, str(PROJECT_PATH))
        # The leased endpoint/provider is the only model route available in this pod.
        command.pop("model", None)
        command.pop("resume_session_id", None)
        if self.request.get("resume"):
            command["resume_session_id"] = json.loads((self.session_dir / "native.json").read_text())["id"]
        if getattr(sandbox, "handover", None):
            await sandbox.handover()
        binary = Path(self.fleet_config.open_design.runtime) / "node_modules/.bin/dsh"
        argv = [self.cfg.node, str(binary), "--profile", self.profile, "--stdio"]
        argv, env, cwd = sandbox.wrap(
            argv, cwd=PROJECT_PATH if sandbox.id else self.project, env=self.env(dsh_home, model), stdin=True
        )
        process = await asyncio.create_subprocess_exec(
            *argv,
            cwd=None if sandbox.id else str(cwd),
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=1024 * 1024,
        )
        stderr_task = asyncio.create_task(read_capped(process.stderr))
        terminal: dict[str, Any] | None = None
        sent = False
        try:
            with (output / "events.jsonl").open("w") as events:
                if dropped:
                    # The run log says which images the prompt lost, so a
                    # "where did the screenshot go?" turn is debuggable.
                    events.write(
                        json.dumps(
                            {
                                "v": 1,
                                "type": "dropped-images",
                                "request_id": command["request_id"],
                                "max_images": limit,
                                "dropped": dropped,
                            }
                        )
                        + "\n"
                    )
                    events.flush()
                    write_json(output / "dropped-images.json", {"max_images": limit, "dropped": dropped})
                async for raw in process.stdout:
                    try:
                        frame = json.loads(raw)
                    except ValueError:
                        continue
                    if not isinstance(frame, dict) or frame.get("v") != 1:
                        continue
                    await on_heartbeat()
                    if frame.get("type") == "ready":
                        if not sent:
                            process.stdin.write((json.dumps(command) + "\n").encode())
                            await process.stdin.drain()
                            sent = True
                        continue
                    if frame.get("request_id") != command["request_id"]:
                        continue
                    if frame.get("type") == "usage" and on_usage:
                        cached = int(frame.get("cache_read_tokens", 0)) + int(frame.get("cache_write_tokens", 0))
                        await on_usage(
                            int(frame.get("input_tokens", 0)) + cached, int(frame.get("output_tokens", 0)), cached
                        )
                    if frame.get("type") in {"session", "result"}:
                        native = frame.get("session_id")
                        if native:
                            write_json(self.session_dir / "native.json", {"id": native})
                        frame["session_id"] = "fleet-" + self.request["session"]
                    # Do not signal success to the UI until its files are persisted and delivered.
                    if frame.get("type") == "result":
                        terminal = frame
                        write_json(output / "native-result.json", terminal)
                        if terminal.get("stop_reason") == "max-tokens":
                            terminal = {
                                **terminal,
                                "status": "failed",
                                "error": {
                                    "code": "MODEL_OUTPUT_LIMIT",
                                    "message": (
                                        "The model reached its output-token limit before finishing; "
                                        "resume this conversation to continue."
                                    ),
                                },
                            }
                    else:
                        events.write(json.dumps(frame) + "\n")
                        events.flush()
            await process.wait()
            stderr = (await stderr_task).decode(errors="replace")
            (output / "runtime.log").write_text(stderr)
            if process.returncode or terminal is None:
                raise RuntimeError(f"DSH exited {process.returncode} without a valid result: {stderr[-1000:]}")
            assert self.project is not None
            native_sessions = dsh_home / "sessions"
            if native_sessions.exists():
                # Persist resumable state independently of project delivery, without
                # applying the legacy JSON project-size cap to long conversations.
                await asyncio.to_thread(write_archive, native_sessions, session_archive)
            await asyncio.to_thread(write_archive, self.project, output / "project.tar")
            write_json(output / "result.json", terminal)
            artifact_names = ("project.tar", "result.json")
            if dropped:
                artifact_names = artifact_names + ("dropped-images.json",)
            for name in artifact_names:
                try:
                    os.link(output / name, evidence / name)
                except OSError:
                    await asyncio.to_thread(shutil.copyfile, output / name, evidence / name)
                    (evidence / name).chmod(0o600)
            outcome = Outcome.DONE if terminal.get("status") == "completed" else Outcome.ERROR
            return HarnessResult(
                outcome=outcome,
                summary=str(terminal.get("error") or terminal.get("output") or "")[:4000],
                exit_code=0 if outcome == Outcome.DONE else 1,
            )
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
            if not stderr_task.done():
                stderr_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stderr_task
