"""One bounded model tool in fleetd; application data is never executable."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time

import httpx
from pydantic import ValidationError

from fleet.application_profiles import (
    MAX_OUTPUT_BYTES,
    MAX_OUTPUT_TOKENS,
    TOOL,
    output_model_for,
    response_format_for,
)
from fleet.application_store import ApplicationStore, ExecutionLost
from fleet.model import Limits, State
from fleet.probe import completions_url


class ApplicationError(RuntimeError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


async def stream_completion(model, messages, *, profile, client=None):
    """Call only the endpoint selected by Fleet's model lease, with no tools.

    The structured-completion schema is the one pinned to `profile`; the
    caller cannot substitute a schema, model, or endpoint.
    """
    owned = client is None
    http = client or httpx.AsyncClient(timeout=httpx.Timeout(120, connect=10))
    try:
        async with http.stream("POST", completions_url(model.endpoint), json={
            "model": model.served_name, "messages": messages, "temperature": 0,
            "max_tokens": MAX_OUTPUT_TOKENS, "stream": True, "stream_options": {"include_usage": True},
            "response_format": response_format_for(profile), "chat_template_kwargs": {"enable_thinking": False},
        }) as response:
            if response.status_code != 200:
                raise ApplicationError("model_http", f"model returned HTTP {response.status_code}")
            async for line in response.aiter_lines():
                if len(line) > MAX_OUTPUT_BYTES * 2:
                    raise ApplicationError("output_limit", "model stream frame exceeded the byte limit")
                if not line.startswith("data:"):
                    continue
                value = line[5:].strip()
                if value == "[DONE]":
                    return
                try:
                    item = json.loads(value)
                except ValueError as exc:
                    raise ApplicationError("invalid_stream", "model returned an unreadable stream frame") from exc
                if not isinstance(item, dict):
                    raise ApplicationError("invalid_stream", "model returned a non-object stream frame")
                yield item
    finally:
        if owned:
            await http.aclose()


async def drive_application(loop, run, attempt, model):
    """The existing scheduler owns admission; this driver owns the leased call."""
    app = ApplicationStore(loop.store)
    token = None
    task = None
    started = time.monotonic()
    raw = []
    usage = None
    meta = {}
    input_bytes = 0
    requested = False

    async def consume(request):
        nonlocal usage, requested
        requested = True
        text_bytes = 0
        async for chunk in loop.application_stream(
                model, [m.model_dump() for m in request.messages], profile=request.profile):
            served = chunk.get("model")
            if served:
                if served != model.served_name:
                    raise ApplicationError("wrong_model", "served model differs from the leased model")
                meta["served_model"] = served
            if isinstance(chunk.get("usage"), dict):
                usage = chunk["usage"]
            for choice in chunk.get("choices") or []:
                delta = choice.get("delta") or {}
                if delta.get("tool_calls") or delta.get("function_call"):
                    raise ApplicationError("tool_denied", "application profile permits no model-selected tools")
                if delta.get("reasoning_content"):
                    raise ApplicationError("unexpected_reasoning", "application profile requires non-thinking output")
                if choice.get("finish_reason"):
                    meta["finish_reason"] = choice["finish_reason"]
                text = delta.get("content") or ""
                if not isinstance(text, str):
                    raise ApplicationError("invalid_stream", "model content is not text")
                if text:
                    text_bytes += len(text.encode())
                    if text_bytes > MAX_OUTPUT_BYTES:
                        raise ApplicationError("output_limit", "model output exceeded the byte limit")
                    raw.append(text)
                    await app.append(attempt.id, token, "delta", {"text": text})
        if meta.get("served_model") != model.served_name:
            raise ApplicationError("unknown_model", "model stream did not identify the served model")
        if meta.get("finish_reason") != "stop":
            raise ApplicationError("incomplete_output", "model did not finish the structured response")
        try:
            output = output_model_for(request.profile).model_validate_json("".join(raw)).model_dump()
        except ValidationError as exc:
            raise ApplicationError("invalid_output", "model response did not match the application schema") from exc
        return {"output": output, "raw": "".join(raw), "meta": meta}

    def tokens():
        if usage is not None:
            incoming, outgoing = usage.get("prompt_tokens"), usage.get("completion_tokens")
            if type(incoming) is int and type(outgoing) is int and incoming >= 0 and outgoing >= 0:
                return (incoming, outgoing), "reported"
        # A broken stream still consumed capacity. Do not bill zero just
        # because its final usage chunk was lost; record a conservative bound.
        return ((input_bytes, MAX_OUTPUT_TOKENS) if requested else (0, 0)), "estimated_upper_bound"

    async def finish(result=None, error=None):
        counts, basis = tokens()
        details = {"duration_s": round(time.monotonic() - started, 3), "usage_basis": basis,
                   "tokens_in": counts[0], "tokens_out": counts[1], "model_deployment": model.name}
        if result is not None:
            result.update(details)
        if error is not None:
            error.update(details)
        await app.finish(attempt, token, result=result, error=error, tokens=counts,
                         input_weight=loop.cfg.budgets.input_weight)

    try:
        request = await app.request(run.id)
        if request is None:
            raise ExecutionLost("application input is missing")
        token = await app.begin(attempt)
        policy = await loop.store.get_policy(attempt.id)
        if TOOL not in policy.tools or TOOL not in loop.cfg.applications.tools:
            raise ApplicationError("tool_denied", "structured completion is not allowed by application policy")
        if not loop.cfg.applications.enabled:
            raise ApplicationError("disabled", "application execution is disabled")
        if model.served_name != loop.cfg.applications.model:
            raise ApplicationError("wrong_model", "application requires its configured Qwen model")
        input_bytes = request.reservation() - 8192
        limits = policy.limits(Limits(
            wall_s=loop.cfg.budgets.per_run.wall_s, tokens=loop.cfg.budgets.per_run.tokens
        ))
        if request.reservation() > min(limits.tokens, loop.cfg.budgets.per_run.tokens):
            raise ApplicationError("token_budget", "request exceeds the attempt token budget")
        if model.ctx_tokens and request.reservation() > model.ctx_tokens:
            raise ApplicationError("context_limit", "request exceeds the leased model context")
        timeout = min(loop.cfg.applications.wall_s, limits.wall_s, loop.cfg.budgets.per_run.wall_s)
        task = asyncio.create_task(consume(request))
        async with asyncio.timeout(timeout):
            while True:
                done, _ = await asyncio.wait({task}, timeout=min(1.0, loop.lease.heartbeat_interval_s))
                if done:
                    await finish(result=task.result())
                    return
                async with loop.store.transaction():
                    await app.guard(attempt.id, token)
                    policy = await loop.store.get_policy(attempt.id)
                    if policy.paused or TOOL not in policy.tools or TOOL not in loop.cfg.applications.tools:
                        raise ApplicationError("policy_changed", "application paused or tool access withdrawn")
                    if await loop.lease.heartbeat(attempt.id) is None:
                        raise ExecutionLost("application lease lost")
    except ExecutionLost:
        # A later owner/expiry/eject owns the state. Never publish a stale answer.
        pass
    except asyncio.CancelledError:
        if token:
            with contextlib.suppress(ExecutionLost):
                await finish(error={"code": "interrupted", "message": "application worker was interrupted"})
        raise
    except Exception as exc:
        code = (exc.code if isinstance(exc, ApplicationError)
                else "timeout" if isinstance(exc, TimeoutError) else "transport")
        message = str(exc) if isinstance(exc, ApplicationError) else f"application {code} ({type(exc).__name__})"
        if token:
            with contextlib.suppress(ExecutionLost):
                await finish(error={"code": code, "message": message})
    finally:
        if task is not None and not task.done():
            task.cancel()
        if task is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        # Terminal transitions clear leases transactionally. A stale driver
        # must never release a replacement driver's reservation.
        current = await loop.store.get_attempt(attempt.id)
        if current and current.state is State.RUNNING and token:
            with contextlib.suppress(ExecutionLost):
                async with loop.store.transaction():
                    await app.guard(attempt.id, token)
                    await finish(error={"code": "interrupted", "message": "application ended without a result"})
        loop._tasks.pop(attempt.id, None)
