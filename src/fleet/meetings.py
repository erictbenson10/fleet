"""Fleet's durable recording → transcript → minutes service workflow.

One native worker, checkpointed after every stage. No shell or code-editing pod
gets meeting data or Nextcloud credentials. A model failure keeps the saved
transcript and schedules another attempt; it never acknowledges completion.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
from datetime import datetime
from pathlib import PurePosixPath
from typing import Literal
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator

from fleet.config import Config
from fleet.store import Store
from fleet.workflow import WorkflowSpec

log = logging.getLogger("fleet.meetings")
STAGES = [
    "transcribe",
    "save_transcript",
    "share_transcript",
    "minutes",
    "save_minutes",
    "share_minutes",
    "notify",
    "followups",
    "ntfy",
]


class MeetingRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    room_token: str = Field(pattern=r"^[a-zA-Z0-9]+$", max_length=64)
    room_name: str = Field(min_length=1, max_length=200)
    source_path: str = Field(min_length=1, max_length=1000)
    source_name: str = Field(min_length=1, max_length=255)
    source_kind: Literal["audio", "transcript"] = "audio"
    num_speakers: int = Field(default=0, ge=0, le=100)

    @field_validator("source_path")
    @classmethod
    def safe_path(cls, value: str) -> str:
        path = PurePosixPath(value.lstrip("/"))
        if ".." in path.parts or not path.parts or "\x00" in value:
            raise ValueError("source must be a relative Nextcloud file path")
        return str(path)

    def job_id(self) -> str:
        # Shared-folder discovery and chat attachment delivery name the same
        # secretary DAV file. Re-delivery or a lost enqueue response is a no-op.
        return hashlib.sha256(f"{self.room_token}\0{self.source_path}".encode()).hexdigest()


def public_job(job: dict) -> dict:
    """No transcript/minutes content in status responses."""
    return {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in job.items() if k != "data"}


class MeetingWorker:
    def __init__(self, store: Store, cfg: Config, workflow: WorkflowSpec, *, http: httpx.AsyncClient | None = None):
        if workflow.executor != "meeting" or workflow.stage_ids() != STAGES or workflow.trigger.labels:
            raise ValueError("meeting workflow must declare the supported ordered service stages and no issue labels")
        self.store, self.cfg, self.workflow = store, cfg, workflow
        self.options = cfg.meetings
        self.http = http or httpx.AsyncClient()
        self.owns_http = http is None
        self.draining = False
        path = workflow.resolve_prompt(workflow.stage("minutes"))
        if path is None:
            raise ValueError("meeting minutes prompt is required")
        self.prompt = path.read_text()

    async def close(self):
        if self.owns_http:
            await self.http.aclose()

    async def nc(self, method: str, path: str, **kwargs) -> httpx.Response:
        response = await self.http.request(
            method,
            self.options.nc_url.rstrip("/") + path,
            auth=(self.options.nc_user, os.environ[self.options.nc_password_env]),
            headers={"OCS-APIRequest": "true", "Accept": "application/json"},
            timeout=kwargs.pop("timeout", 60),
            **kwargs,
        )
        response.raise_for_status()
        return response

    async def ocs(self, method: str, path: str, **kwargs):
        response = await self.nc(method, "/ocs/v2.php/apps/" + path, **kwargs)
        body = response.json()["ocs"]
        if str(body["meta"].get("statuscode")) not in {"100", "200", "201"}:
            raise ValueError("Nextcloud rejected the operation")
        return body["data"]

    def dav(self, path: str) -> str:
        return "/remote.php/dav/files/" + quote(self.options.nc_user, safe="") + "/" + quote(path, safe="/")

    async def put(self, path: str, text: str):
        parts = path.split("/")
        for i in range(1, len(parts)):
            try:
                await self.nc("MKCOL", self.dav("/".join(parts[:i])))
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 405:  # already exists
                    raise
        await self.nc("PUT", self.dav(path), content=text.encode(), timeout=120)

    async def share(self, path: str, token: str):
        endpoint = "files_sharing/api/v1/shares"
        shares = await self.ocs("GET", endpoint, params={"path": "/" + path})
        if any(
            str(s.get("shareType", s.get("share_type"))) == "10" and s.get("share_with", s.get("shareWith")) == token
            for s in shares
        ):
            return
        await self.ocs("POST", endpoint, json={"path": "/" + path, "shareType": 10, "shareWith": token})

    async def notify(
        self,
        job: dict,
        request: MeetingRequest,
        data: dict,
        *,
        purpose: str = "minutes-ready",
        message: str | None = None,
    ):
        # referenceId is a lookup key, NOT a server-side idempotency guarantee.
        # After an ambiguous POST, walk history back to enqueue time before
        # posting again (including across restarts and >100 intervening messages).
        endpoint = f"spreed/api/v1/chat/{request.room_token}"
        reference = hashlib.sha256((job["id"] + ":" + purpose).encode()).hexdigest()
        cursor = None
        while True:
            params = {"lookIntoFuture": 0, "limit": 100}
            if cursor is not None:
                params["lastKnownMessageId"] = cursor
            messages = await self.ocs("GET", endpoint, params=params)
            if any(m.get("referenceId") == reference for m in messages):
                return
            if not messages or min(m["timestamp"] for m in messages) < job["created_at"].timestamp():
                break
            next_cursor = min(m["id"] for m in messages)
            if cursor is not None and next_cursor >= cursor:
                raise ValueError("chat history did not advance")
            cursor = next_cursor
        summary = data["minutes"].split("## Decisions")[0].replace("# ", "").strip()
        await self.ocs(
            "POST",
            endpoint,
            json={
                "message": (message or f"✅ Minutes ready:\n\n{summary}")[:4000],
                "referenceId": reference,
            },
        )

    def models(self):
        primary = self.workflow.stage("minutes").pod.model
        return list(dict.fromkeys([primary, *self.options.fallback_models]))

    async def completion(self, model: str, prompt: str, max_tokens: int = 8000) -> str:
        # A missing key must fail here naming the variable, not as a bare
        # "Bearer " header that the HTTP/1.1 stack rejects as LocalProtocolError
        # before any bytes are sent (#361).
        key = os.environ.get(self.options.llm_key_env, "")
        if not key:
            raise MinutesUnavailable(f"meetings LLM key {self.options.llm_key_env} is not set")
        response = await self.http.post(
            self.options.llm_url.rstrip("/") + "/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={
                "model": model,
                "messages": [{"role": "user", "content": prompt}],
                "max_tokens": max_tokens,
                "chat_template_kwargs": {"enable_thinking": False},
            },
            timeout=600,
        )
        response.raise_for_status()
        choice = response.json()["choices"][0]
        text = re.sub(r"<think>.*?</think>", "", choice["message"].get("content") or "", flags=re.S).strip()
        if choice.get("finish_reason") != "stop" or not text:
            raise ValueError("incomplete generation")
        return text

    async def generate(self, request: MeetingRequest, data: dict) -> tuple[str, str]:
        errors = []
        for model in self.models():
            try:
                text = await self.completion(
                    model,
                    self.prompt.format(
                        room=request.room_name,
                        date=data["date"],
                        transcript=data["transcript"],
                    ),
                )
                if not all(
                    re.search(r"^## " + section + r"\s*$", text, re.M)
                    for section in ("Summary", "Decisions", "Action items", "Open questions")
                ):
                    raise ValueError("incomplete minutes")
                return text, model
            except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError) as exc:
                errors.append(model + ": " + safe_error(exc))
        raise MinutesUnavailable("; ".join(errors))

    async def generate_json(self, prompt: str) -> dict:
        errors = []
        for model in self.models():
            try:
                text = await self.completion(model, prompt, max_tokens=4000)
                text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip(), flags=re.I)
                result = json.loads(text)
                if not isinstance(result, dict):
                    raise ValueError("expected a JSON object")
                return result
            except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError) as exc:
                errors.append(model + ": " + safe_error(exc))
        raise MinutesUnavailable("; ".join(errors))

    async def step(self, job: dict) -> dict:
        request = MeetingRequest.model_validate(job["request"])
        data = dict(job["data"])
        stage = job["stage"]
        if stage == "transcribe":
            date = job["created_at"].strftime("%Y-%m-%d %H%M UTC")
            safe_room = re.sub(r"[^\w\- ]", "_", request.room_name)[:60]
            base = f"Meetings/{safe_room}/{date} {job['id'][:8]}"
            source = await self.nc("GET", self.dav(request.source_path), timeout=600)
            # Content identity is resolved here, before transcription: a renamed
            # or re-uploaded recording has a different path-keyed job id, so the
            # durable (room, sha256) claim is what it must hit.
            digest = hashlib.sha256(source.content).hexdigest()
            owner = await self.store.claim_meeting_content(request.room_token, digest, job["id"])
            if owner != job["id"]:
                raise DuplicateMeeting(owner, digest)
            if request.source_kind == "transcript":
                transcript = source.text
            else:
                response = await self.http.post(
                    self.options.stt_url.rstrip("/") + "/transcribe",
                    files={"audio": (request.source_name, source.content)},
                    data={"num_speakers": str(request.num_speakers)},
                    timeout=3600,
                )
                response.raise_for_status()
                tr = response.json()
                transcript = (
                    f"# Transcript: {request.room_name} — {date}\n\n"
                    f"Source: `{request.source_name}` · {tr['duration']}s · speakers: "
                    + ", ".join(tr["speakers"])
                    + "\n\n"
                    + "\n".join(f"**[{s['speaker']}]** {s['text']}" for s in tr["segments"])
                )
                if not tr["segments"]:
                    raise ValueError("transcriber returned no speech segments")
            if not transcript.strip():
                raise ValueError("empty transcript")
            data.update(date=date, base=base, transcript=transcript)
        elif stage == "save_transcript":
            await self.put(data["base"] + " transcript.md", data["transcript"])
        elif stage == "share_transcript":
            await self.share(data["base"] + " transcript.md", request.room_token)
        elif stage == "minutes":
            data["minutes"], data["model"] = await self.generate(request, data)
        elif stage == "save_minutes":
            await self.put(data["base"] + " minutes.md", data["minutes"])
        elif stage == "share_minutes":
            await self.share(data["base"] + " minutes.md", request.room_token)
        elif stage == "notify":
            await self.notify(job, request, data)
        elif stage == "followups" and self.options.followups_repo:
            from fleet.meeting_followups import sync_followups

            await sync_followups(self, job, request, data)
        elif stage == "ntfy" and self.options.ntfy_url:
            response = await self.http.post(
                self.options.ntfy_url,
                content=data["minutes"].split("## Decisions")[0][:800].encode(),
                headers={"Title": "Meeting minutes ready"},
                timeout=10,
            )
            response.raise_for_status()
        return data

    async def tick(self) -> bool:
        if self.draining or await self.store.kv_get("paused", False) or await self.store.kv_get("draining", False):
            return False
        async with self.store.meeting_lock() as acquired:
            if not acquired:
                return False
            job = await self.store.next_meeting()
            if job is None or self.draining:
                return False
            stage = job["stage"]
            if stage not in STAGES:
                raise ValueError("unknown persisted meeting stage")
            await self.store.checkpoint_meeting(
                job["id"], stage, job["data"], status="running", failures=job["failures"]
            )
            try:
                data = await self.step(job)
            except DuplicateMeeting as duplicate:
                # Another meeting already owns this room's content, in any
                # status: in-flight, parked or done. This job is a terminal
                # alias and must never repeat transcription, minutes or Gitea
                # side effects; its status links the canonical result.
                await self.store.checkpoint_meeting(
                    job["id"], stage, job["data"], status="duplicate",
                    canonical_meeting_id=duplicate.canonical_id,
                )
                log.info(
                    "meeting=%s stage=%s status=duplicate canonical=%s", job["id"], stage, duplicate.canonical_id
                )
                return True
            except Exception as exc:
                failures = job["failures"] + 1
                status = "parked" if failures >= self.options.max_attempts else "retry"
                error = safe_error(exc)
                await self.store.checkpoint_meeting(
                    job["id"],
                    stage,
                    job["data"],
                    status=status,
                    failures=failures,
                    error=error,
                    delay=min(3600, self.options.retry_s * 2 ** min(failures - 1, 10)),
                )
                log.warning("meeting=%s stage=%s status=%s error=%s", job["id"], stage, status, error)
                return True
            next_stage = self.workflow.next_after(stage)
            await self.store.checkpoint_meeting(
                job["id"],
                next_stage.id if next_stage else "done",
                data,
                status="queued" if next_stage else "done",
            )
            return True

    async def run(self):
        while not self.draining:
            try:
                worked = await self.tick()
            except Exception:
                log.exception("meeting worker tick failed; durable jobs retained")
                worked = False
            if not self.draining:
                await asyncio.sleep(0 if worked else 5)


class DuplicateMeeting(Exception):
    """Terminal: this room's canonical meeting already owns the content hash."""

    def __init__(self, canonical_id: str, content_sha256: str):
        super().__init__(f"content {content_sha256[:12]}... is already owned by {canonical_id}")
        self.canonical_id, self.content_sha256 = canonical_id, content_sha256


class MinutesUnavailable(ValueError):
    """All configured models failed; contains only sanitized failure categories."""


def safe_error(exc: Exception) -> str:
    # Provider error bodies can contain prompts and proxy internals. Keep them
    # out of the shared event stream and chat; operators get a useful category.
    if isinstance(exc, MinutesUnavailable):
        return str(exc)[:500]
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    return type(exc).__name__
