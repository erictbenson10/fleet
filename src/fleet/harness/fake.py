"""A scripted harness (spec §5).

`FakeHarness` is not a mock of the sentinel — it is a *driver* for it. Each
step calls the same hooks a real harness reaches through `fleet-mcp`, so the
sentinel's fences, closes-strip, evidence, questions and budgets are exercised
for real in tests, with no MCP server and no model in the loop.

Steps (a list of tuples, run in order):

    ("sleep", 2.0)                  # burn wall clock without reporting activity
    ("touch", "src/thing.py")       # write a file in the workspace
    ("commit", "fixes #12")         # commit through the sentinel (fence + closes-strip)
    ("push",)                       # push through the sentinel
    ("evidence", "tests-red-green") # record one piece of evidence
    ("tokens", 1000, 200)           # report token spend
    ("ask", {"summary": "...", "options": ["a", "b"]})
    ("eject", "not a real bug")
    ("raise", ConnectionError)      # or an instance
    ("exit", "done", "summary")     # end early with this outcome
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

from fleet.harness.base import HarnessResult
from fleet.model import Limits, ModelRef, Outcome
from fleet.sandbox import Sandbox

log = logging.getLogger("fleet.harness.fake")

Step = tuple[Any, ...]


class FakeHarness:
    """Runs a fixed script against the sentinel's hooks."""

    name = "fake"

    #: Scripted: there are no subprocesses to isolate.
    sandboxed = False

    def __init__(self, steps: Sequence[Step] | None = None, *, outcome: Outcome | str = Outcome.DONE) -> None:
        self.steps: list[Step] = [tuple(s) for s in (steps or [])]
        self.default_outcome = Outcome(str(outcome))
        self.hooks: Any | None = None
        self.sandbox: Any | None = None
        self.answers: list[str] = []
        self.calls: list[str] = []
        self.tokens_in = 0
        self.tokens_out = 0

    # The sentinel hands every harness that offers `attach` its hook surface.
    def attach(self, hooks: Any) -> None:
        self.hooks = hooks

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
        #: Accepted and ignored: a scripted harness runs no subprocesses, so
        #: there is nothing to put in a container. Recorded so tests can assert
        #: the sentinel built and passed one.
        sandbox: Sandbox | None = None,
        #: Accepted and ignored too (#179): a scripted harness reports spend
        #: through `hooks.add_tokens` in its script, not by sampling a log.
        on_usage: Callable[[int, int, int], Awaitable[None]] | None = None,
        #: Accepted and ignored as well (#88): a scripted harness spawns no tool
        #: server of its own, so the per-attempt mcp identity has no consumer.
        mcp_env: Any | None = None,
    ) -> HarnessResult:
        self.sandbox = sandbox
        self.on_usage = on_usage
        self.workdir = workdir
        self.model = model
        summary = ""
        outcome = self.default_outcome

        for step in self.steps:
            await on_heartbeat()
            op = str(step[0])
            self.calls.append(op)
            args = step[1:]
            if op == "sleep":
                await asyncio.sleep(float(args[0]))
            elif op == "touch":
                target = workdir / str(args[0])
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(str(args[1]) if len(args) > 1 else "fleet test\n", encoding="utf-8")
            elif op == "commit":
                await self._hooks().commit(str(args[0]), list(args[1]) if len(args) > 1 else None)
            elif op == "push":
                await self._hooks().push()
            elif op == "evidence":
                await self._hooks().record_evidence(
                    str(args[0]),
                    bool(args[1]) if len(args) > 1 else True,
                    str(args[2]) if len(args) > 2 else None,
                )
            elif op == "tokens":
                tin = int(args[0]) if args else 0
                tout = int(args[1]) if len(args) > 1 else 0
                self.tokens_in += tin
                self.tokens_out += tout
                await self._hooks().add_tokens(tin, tout, 0)
            elif op == "ask":
                payload = dict(args[0]) if args and isinstance(args[0], dict) else {"summary": str(args[0])}
                answer = await self._hooks().ask(
                    payload.get("summary", ""),
                    payload.get("options"),
                    payload.get("class", "clarify"),
                    payload.get("ttl_s"),
                    category=payload.get("category", "other"),
                )
                self.answers.append(answer)
            elif op == "eject":
                await self._hooks().eject(str(args[0]))
                return HarnessResult(outcome=Outcome.DECLINED, summary=str(args[0]), exit_code=0)
            elif op == "raise":
                exc = args[0]
                raise exc(*(args[1:] or ("scripted failure",))) if isinstance(exc, type) else exc
            elif op == "exit":
                outcome = Outcome(str(args[0]))
                summary = str(args[1]) if len(args) > 1 else ""
                break
            else:  # pragma: no cover - a typo in a test script should be loud
                raise ValueError(f"unknown fake harness step: {op}")

        await on_heartbeat()
        # Tokens reported through `hooks.add_tokens` are already on the ledger;
        # reporting them again in the result would double-count the spend.
        return HarnessResult(outcome=outcome, summary=summary, exit_code=0)

    def _hooks(self) -> Any:
        if self.hooks is None:
            raise RuntimeError("FakeHarness was not attached to a sentinel")
        return self.hooks


__all__ = ["FakeHarness", "Step"]
