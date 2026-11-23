"""Read-only advisor execution on the worker's pinned commit, never a PR writer."""

from __future__ import annotations

import math
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fleet.model import Outcome, State


def advice_context(run: Any) -> list[str]:
    if run.workflow != "__advisor__":
        return []
    return [
        "",
        "## Advice request (your entire task)",
        f"Requesting task: {run.parent_run_id}; pinned HEAD: {run.overrides['scope_sha']}",
        run.overrides["question"],
        run.overrides.get("context", ""),
        "Do not implement the issue. Answer this question only; advice is not approval.",
        "",
    ]


async def prepare_advice_workspace(sentinel: Any, run: Any, ws: Any) -> None:
    from fleet.sentinel import SentinelError, git  # noqa: PLC0415

    sha = run.overrides["scope_sha"]
    if not re.fullmatch(r"[0-9a-f]{40,64}", sha):
        raise SentinelError("advisor scope has no immutable SHA")
    source_id = run.overrides.get("source_attempt", "")
    if not re.fullmatch(r"[a-zA-Z0-9_-]+\.\d+", source_id):
        raise SentinelError("advisor has no valid source attempt")
    source = Path(sentinel.cfg.node.workdir) / source_id
    # Fetch from the parent worktree when it still exists: advice is useful
    # before publishing. Fall back to the remote after workspace retention.
    remote = str(source) if (source / ".git").exists() else "origin"
    await git("fetch", remote, sha, cwd=ws.path, token=sentinel._git_token())
    await git("checkout", "--detach", sha, cwd=ws.path)
    ws.start_sha = sha


async def expire_advice(loop: Any) -> None:
    for run in await loop.store.list_runs():
        if run.workflow != "__advisor__":
            continue
        attempt = await loop.store.latest_attempt(run.id)
        if attempt is None or attempt.state != State.QUEUED or run.created_at is None:
            continue
        from fleet.crew import crew_blocker  # noqa: PLC0415

        policy = await loop.store.get_policy(attempt.id)
        blocker = await crew_blocker(loop.store, run)
        if blocker and ("cancelled" in blocker or "finished" in blocker):
            await loop.store.update_attempt_state(
                attempt.id, State.PARKED, reason="advisor requester cancelled or finished"
            )
            await loop.store.add_event(
                attempt.id,
                "advice.result",
                {
                    "request_id": run.id,
                    "scope_sha": run.overrides["scope_sha"],
                    "error": "advisor requester cancelled or finished",
                    "advisory_only": True,
                },
            )
            await _notify_requester(loop.store, run, attempt, ok=False)
            continue
        paused = policy.paused or bool(blocker and "paused" in blocker)
        now = datetime.now(UTC).timestamp()
        key = f"advice.queue-clock:{run.id}"
        clock = await loop.store.kv_get(key)
        if clock is None:
            elapsed = 0.0 if paused else max(0.0, now - run.created_at.timestamp())
        else:
            elapsed = clock["elapsed"]
            if not paused and not clock["paused"]:
                elapsed += max(0.0, now - clock["at"])
        await loop.store.kv_set(key, {"elapsed": elapsed, "at": now, "paused": paused})
        if paused:
            continue
        timeout = int(run.overrides.get("queue_timeout_s", loop.cfg.advice.queue_timeout_s))
        if elapsed >= timeout:
            await loop.store.update_attempt_state(attempt.id, State.PARKED, reason="advisor queue deadline exceeded")
            await loop.store.add_event(
                attempt.id,
                "advice.result",
                {
                    "request_id": run.id,
                    "scope_sha": run.overrides["scope_sha"],
                    "error": "advisor queue deadline exceeded; continue independent work or escalate the blocker",
                },
            )
            await _notify_requester(loop.store, run, attempt, ok=False)


async def _notify_requester(store: Any, run: Any, attempt: Any, *, ok: bool) -> None:
    # Address the durable requesting task rather than its current pod: a
    # worker retry between the request and answer must not lose the notice.
    await store.send_crew_message(
        attempt.id,
        f"Advice {run.id} is {'ready' if ok else 'blocked'}; use advice.get.",
        recipient=run.parent_run_id,
        client_key=f"advice-result:{run.id}",
    )


async def finish_advice(loop: Any, run: Any, attempt: Any, result: Any, sentinel: Any) -> None:
    if getattr(result, "interrupted", False) and "paused" in result.reason:
        from fleet.crew import crew_blocker  # noqa: PLC0415

        blocker = await crew_blocker(loop.store, run)
        if not blocker or "paused" in blocker:
            # A deliberate pause retains the original request identity. Limits
            # count actual work across resumptions instead of resetting them.
            latest = await loop.store.get_attempt(attempt.id)
            policy = await loop.store.get_policy(attempt.id)
            tokens = int(run.overrides.get("advice_tokens", policy.tokens or 32000))
            remaining_tokens = tokens - latest.tokens_in - latest.tokens_out - latest.tokens_cache
            runtime_key = f"advice.runtime:{run.id}"
            runtime = float(await loop.store.kv_get(runtime_key, 0))
            started = getattr(sentinel, "_started", None)
            if started is not None:
                runtime += max(0.0, time.monotonic() - started)
            await loop.store.kv_set(runtime_key, runtime)
            wall = int(run.overrides.get("advice_wall_s", policy.wall_s or 180))
            remaining_wall = wall - math.ceil(runtime)
            if remaining_tokens > 0 and remaining_wall > 0:
                await loop.store.set_policy(
                    attempt.id,
                    policy.model_copy(
                        update={
                            "tokens": min(policy.tokens or tokens, remaining_tokens),
                            "wall_s": min(policy.wall_s or wall, remaining_wall),
                        }
                    ),
                    by="fleet:advice-pause",
                )
                await loop.store.update_attempt_state(
                    attempt.id,
                    State.QUEUED,
                    clear_failure=True,
                    reason="advisor paused; awaiting resume",
                )
                await loop.store.add_event(attempt.id, "advice.interrupted", {"reason": result.reason})
                await loop.store.kv_set(
                    f"advice.queue-clock:{run.id}",
                    {
                        "elapsed": 0,
                        "at": datetime.now(UTC).timestamp(),
                        "paused": True,
                    },
                )
                await loop._release(attempt, sentinel, pushed=False)
                return
    ok = result.failure_class is None and result.outcome == Outcome.DONE and bool(result.summary.strip())
    await loop.store.add_event(
        attempt.id,
        "advice.result",
        {
            "request_id": run.id,
            "scope_sha": run.overrides["scope_sha"],
            "answer": result.summary[:12000] if ok else None,
            "error": None if ok else (result.reason or "advisor did not produce an answer"),
            "provider": "local",
            "advisory_only": True,
        },
    )
    await loop.store.update_attempt_state(
        attempt.id,
        State.DONE if ok else State.PARKED,
        outcome=Outcome.DONE if ok else Outcome.ERROR,
        reason="advice ready" if ok else result.reason,
    )
    await _notify_requester(loop.store, run, attempt, ok=ok)
    await loop._release(attempt, sentinel, pushed=False)
