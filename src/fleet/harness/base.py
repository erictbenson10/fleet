"""The harness protocol (spec §5).

A harness is whatever actually drives a model through a task: `dsh`, a fake for
tests, claude-code later. It receives everything it needs in the call — most
importantly the `ModelRef` from the lease, so no harness ever holds a model name
from config.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Protocol, runtime_checkable

from pydantic import BaseModel

from fleet.model import Limits, ModelRef, Outcome
from fleet.sandbox import Sandbox


class HarnessResult(BaseModel):
    outcome: Outcome
    summary: str = ""
    #: Tokens the sentinel has *not* heard about yet. A harness that reports
    #: usage live through `on_usage` while it runs (dsh does, #179) returns only
    #: the tail its last sample missed; one that reports nothing until the end
    #: returns the whole turn. Either way the ledger's total is the whole turn.
    tokens_in: int = 0
    tokens_out: int = 0
    tokens_cache: int = 0
    exit_code: int | None = None
    session_log: str | None = None  # path
    #: The last lines the harness printed, kept whatever the outcome.
    #:
    #: `summary` is the model's *message*; when a pod dies during plugin or
    #: profile boot there is no message, and every failure event then reads
    #: `dsh rc=1` with nothing else in it. That is how an hour of one repeating
    #: crash stayed invisible from `fleet status` on 2026-09-04: 379 harness
    #: failures, one fingerprint, and no way to see what the process said.
    output_tail: str = ""

    @property
    def tokens_total(self) -> int:
        return self.tokens_in + self.tokens_out + self.tokens_cache


@runtime_checkable
class Harness(Protocol):
    name: str

    #: Environment variable names this adapter's pods need on top of the
    #: sandbox's global `ENV_ALLOW` (#222). Empty for every agent harness: the
    #: allowlist is deny-by-default and each addition is a security decision, so
    #: only a harness whose contract with its process *is* the environment — the
    #: non-agent `runner` — declares any. Never a credential: the sandbox's
    #: `ENV_DENY_SUBSTRINGS` still applies to whatever a harness names here.
    env_allow: tuple[str, ...]

    #: Whether this adapter's work belongs in a per-attempt sandbox (#51).
    #:
    #: True for anything that drives an untrusted model through real subprocesses
    #: on the node. False for a harness that runs no subprocesses at all, and for
    #: the critic — it is read-only and authenticates with a real Anthropic
    #: credential, so putting it in a pod would move the one secret worth
    #: protecting *into* the sandbox.
    sandboxed: bool

    async def run(
        self,
        *,
        workdir: Path,
        task_path: Path,
        dsh_home: Path | None,
        model: ModelRef,
        mcp_cmd: list[str],
        limits: Limits,
        on_heartbeat: Callable[[], Awaitable[None]],
        #: Where the harness's processes actually run (#51). `None` and
        #: `NullSandbox` both mean "on this node", which is what every harness
        #: did before sandboxing existed.
        sandbox: Sandbox | None = None,
        #: Live spend, `(tokens_in, tokens_out, tokens_cache)` grown since the
        #: last call (#179). Optional the same way `sandbox` is: the sentinel
        #: passes it only to a `run` that takes it, and a harness that never
        #: calls it simply bills everything on its result, as before.
        on_usage: Callable[[int, int, int], Awaitable[None]] | None = None,
        #: The per-attempt identity a harness that spawns its own stdio tool
        #: server must give it (`FLEET_ATTEMPT_ID`, `FLEET_WORKDIR`, …) — what
        #: a dsh pod gets from the cordis patch (#88). The sentinel passes it
        #: only to a `run` that takes it; a harness that wires its tool server
        #: some other way (dsh's patch, the host-side http server) never sees it.
        mcp_env: Mapping[str, str] | None = None,
    ) -> HarnessResult: ...


__all__ = ["Harness", "HarnessResult"]
