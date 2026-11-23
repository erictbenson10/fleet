"""The `claude-code` harness adapter (spec §5).

Runs `claude` headless — `claude -p "<task>" --output-format stream-json` — with
the fleet tool server wired in through a generated `mcp.json`, or, for an
interactive pod, the same `claude` a human would start by hand inside a tmux
session they can attach to.

Two things this adapter knows that nothing else does:

* **The stream is the stall signal.** `--output-format stream-json` emits one
  JSON line per event, so silence on stdout — not a dead pipe — is what says
  the pod is wedged, and the line-by-line read below is also the heartbeat.
* **The last `result` line is the outcome.** It carries the final text (which
  the `DECLINED:` / `PARTIAL:` markers are read out of, exactly as for dsh) and
  the usage numbers, so token accounting here is exact rather than best-effort.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import shutil
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path

from fleet.config import ClaudeCodeConfig, Config
from fleet.harness import tmux
from fleet.harness.base import HarnessResult
from fleet.harness.dsh import TAIL_CHARS, HarnessStalled, parse_markers
from fleet.model import Limits, ModelRef, Outcome
from fleet.sandbox import Sandbox
from fleet.workflow import NATIVE_TOOLS_ALLOWED

log = logging.getLogger("fleet.harness.claude_code")

#: The name the fleet tool server is registered under; tools reach the model as
#: `mcp__fleet__<tool>`.
SERVER_NAME = "fleet"
#: Anthropic's own API host. An endpoint that is not this one is a gateway
#: (LiteLLM, a local vLLM) and has to be pointed at explicitly.
ANTHROPIC_HOST = "api.anthropic.com"


def mcp_config(mcp_cmd: list[str], env: dict[str, str] | None = None) -> dict[str, object]:
    """The `.mcp.json` document that gives Claude Code the fleet tools."""
    command, *args = list(mcp_cmd) or ["fleet-mcp"]
    server: dict[str, object] = {"command": command, "args": args}
    if env:
        server["env"] = dict(env)
    return {"mcpServers": {SERVER_NAME: server}}


def parse_stream(text: str) -> tuple[str, tuple[int, int, int], bool]:
    """`(final text, (in, out, cache), is_error)` from a stream-json transcript.

    Tolerant by design: a non-JSON line (a warning on stdout, a truncated tail
    from a killed process) is skipped rather than failing the attempt, and a
    transcript with no `result` line degrades to its raw text.
    """
    final, is_error = "", False
    tin = tout = tcache = 0
    final_usage = None
    for line in (text or "").splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            record = json.loads(line)
        except ValueError:
            continue
        usage = record.get("usage") or (record.get("message") or {}).get("usage") or {}
        if isinstance(usage, dict):
            values = (
                int(usage.get("input_tokens") or 0),
                int(usage.get("output_tokens") or 0),
                int(usage.get("cache_read_input_tokens") or 0) + int(usage.get("cache_creation_input_tokens") or 0),
            )
            if record.get("type") == "result" and usage:
                final_usage = values
            else:
                tin += values[0]
                tout += values[1]
                tcache += values[2]
        if record.get("type") == "result":
            result = record.get("result")
            final = result if isinstance(result, str) else final
            is_error = bool(record.get("is_error"))
    return (final or text or ""), (final_usage or (tin, tout, tcache)), is_error


class ClaudeCodeHarness:
    """Runs one Claude Code session for one attempt."""

    name = "claude-code"

    #: The critic: read-only, and it holds the Anthropic credential that must
    #: stay host-side. Sandboxing it would put the secret in the sandbox.
    sandboxed = False

    def __init__(
        self,
        cfg: Config | ClaudeCodeConfig | None = None,
        *,
        stall_s: int | None = None,
        interactive: bool = False,
        attempt_id: str | None = None,
        read_only: bool = False,
        native_tools: Sequence[str] = (),
    ) -> None:
        self.cfg = cfg.harness.claude_code if isinstance(cfg, Config) else (cfg or ClaudeCodeConfig())
        self.stall_s = stall_s
        self.interactive = interactive
        self.attempt_id = attempt_id
        #: A review pod (#197): a different task prompt, and the CLI's own edit
        #: tools denied. The workflow's `read_only: true` is a claim about the
        #: pod, and the fleet tool allowlist can only keep it for fleet's tools.
        self.read_only = read_only
        for tool in native_tools:
            if tool not in NATIVE_TOOLS_ALLOWED:
                raise ValueError(f"native_tools: {tool!r} is not an allowed native tool")
        self.native_tools = tuple(dict.fromkeys(native_tools))

    # ------------------------------------------------------------- composition

    def task_prompt(self, task_path: Path) -> str:
        """The single prompt argv. The context pack is a file, not an argument.

        A critic gets a different sentence, not a different file: telling a
        read-only reviewer to "do the work … commit, push" is an instruction it
        cannot follow, and the one thing its answer must end with is the verdict
        line the loop parses.
        """
        if self.read_only:
            return (
                f"Read {task_path} in full first — it is the change under review, the issue, its comments "
                "and the review contract you must follow. Review the branch you are already on: read the "
                "diff and the files it touches, run the tests if you need to, and change nothing. "
                "Answer in the format the contract asks for, ending with its single verdict line."
            )
        return (
            f"Read {task_path} in full first — it is the task, the issue, its comments and the rules. "
            "Then do the work on the branch you are already on, using the fleet MCP tools for every "
            "commit, push, comment and question."
        )

    _preflight_cache: dict[tuple[str, int, int], tuple[bool, str]] = {}

    def _checked_args(self) -> list[str]:
        extras = list(self.cfg.args)
        safe_values = {"--effort", "--max-budget-usd", "--max-turns", "--debug-file",
                       "--append-system-prompt", "--system-prompt"}
        index = 0
        while index < len(extras):
            flag, equals, value = extras[index].partition("=")
            if flag == "--verbose" and not equals:
                index += 1
                continue
            if flag not in safe_values:
                raise ValueError(f"unsupported read-only Claude argument: {flag}")
            if equals:
                if not value:
                    raise ValueError(f"missing value for Claude argument: {flag}")
                index += 1
            else:
                if index + 1 >= len(extras) or extras[index + 1].startswith("-"):
                    raise ValueError(f"missing value for Claude argument: {flag}")
                index += 2
        return extras

    async def preflight(self) -> tuple[bool, str]:
        """Verify the local CLI and required role controls without buying a model call."""
        try:
            self._checked_args()
        except ValueError as exc:
            return False, str(exc)
        executable = shutil.which(self.cfg.bin)
        if executable is None:
            return False, f"Claude executable is unavailable: {self.cfg.bin}"
        try:
            resolved = Path(executable).resolve()
            stamp = resolved.stat()
        except OSError as exc:
            return False, f"Claude executable cannot be inspected: {exc}"
        cache_key = (str(resolved), stamp.st_mtime_ns, stamp.st_size)
        if cache_key in self._preflight_cache:
            return self._preflight_cache[cache_key]
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                str(resolved), "--help", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            )
            output, _ = await asyncio.wait_for(proc.communicate(), timeout=10)
        except asyncio.CancelledError:
            if proc is not None and proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                await proc.wait()
            raise
        except (OSError, TimeoutError) as exc:
            if proc is not None and proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                await proc.wait()
            return False, f"Claude CLI preflight failed: {type(exc).__name__}: {exc}"
        if proc.returncode != 0:
            return False, f"Claude CLI --help failed with exit {proc.returncode}"
        help_text = output.decode(errors="replace")
        required = ("--restricted", "--tools", "--allowedTools", "--strict-mcp-config",
                    "--permission-mode", "--setting-sources", "--disable-slash-commands")
        missing = [flag for flag in required if flag not in help_text]
        result = (
            (False, "Claude CLI lacks required read-only controls: " + ", ".join(missing))
            if missing else (True, "")
        )
        self._preflight_cache[cache_key] = result
        return result

    def command(self, task_path: Path, model: ModelRef, mcp_path: Path) -> list[str]:
        """Read-only native tools plus the policy-enforced Fleet MCP surface.

        Verified against installed Claude CLI help: --tools selects built-ins,
        independently of MCP. --restricted confines file reads to the workdir
        and ignores project/user customizations; --strict-mcp-config prevents
        another MCP server from reopening command execution.
        """
        extras = self._checked_args()
        native = ",".join(["Read", "Glob", "Grep", *self.native_tools])
        cmd = [self.cfg.bin]
        if not self.interactive:
            cmd += ["-p", "--output-format", "stream-json", "--verbose"]
        cmd += [
            "--restricted", "--permission-mode", "dontAsk",
            "--tools", native, "--allowedTools", f"{native},mcp__fleet__*",
            "--strict-mcp-config", "--mcp-config", str(mcp_path),
            "--setting-sources", "", "--disable-slash-commands",
        ]
        if model.served_name:
            cmd += ["--model", model.served_name]
        cmd += extras
        cmd.append(self.task_prompt(task_path))
        return cmd

    def env(self, home: Path | None, model: ModelRef, *, base: dict[str, str] | None = None) -> dict[str, str]:
        """Environment for the child: its own config dir, and a gateway if there is one."""
        # Native meeting credentials never belong to a code-editing or review
        # subprocess, including the host-side critic that does not use Docker.
        env = {
            k: v
            for k, v in (base if base is not None else os.environ).items()
            if not k.startswith(("MEETINGS_", "FLEET_MEETINGS_"))
        }
        if home is not None:
            env["CLAUDE_CONFIG_DIR"] = str(home)
        endpoint = (model.endpoint or "").strip()
        if endpoint and ANTHROPIC_HOST not in endpoint:
            # A non-Anthropic endpoint is a gateway in front of the model; without
            # this the CLI would quietly call Anthropic instead of the deployment
            # the lease pinned, which is the one thing a lease exists to prevent.
            env["ANTHROPIC_BASE_URL"] = endpoint
        env["FLEET_MODEL"] = model.served_name
        env["FLEET_MODEL_ENDPOINT"] = model.endpoint
        return env

    def write_mcp_config(self, home: Path, mcp_cmd: list[str], env: dict[str, str]) -> Path:
        """Write `mcp.json` into the pod's config dir and return its path."""
        home.mkdir(parents=True, exist_ok=True)
        path = home / "mcp.json"
        passthrough = {k: v for k, v in env.items() if k.startswith("FLEET_") or k == "GITEA_TOKEN"}
        path.write_text(json.dumps(mcp_config(mcp_cmd, passthrough), indent=2), encoding="utf-8")
        return path

    @staticmethod
    def _add_exec_pod_to_mcp_env(env: dict[str, str], sandbox: Sandbox | None) -> None:
        """Tell the stdio tool server where command execution must go (#88).

        Only the container's *identity* crosses — the name, the docker CLI and
        the image tag. The exec-only pod is created without any host
        environment, and `run_cmd`'s `docker exec` passes no `--env` at all,
        so the Anthropic credential that sits in `env` (where claude needs it)
        cannot reach the container. The credential boundary is the same as for
        an author's pod: `sandbox.ENV_ALLOW` plus the deny-by-default rule.
        """
        if sandbox is None or not getattr(sandbox, "id", ""):
            return
        from fleet.mcp_tools.context import (  # noqa: PLC0415 - mcp_tools imports the sentinel lazily
            ENV_SANDBOX_CONTAINER,
            ENV_SANDBOX_DOCKER,
            ENV_SANDBOX_IMAGE,
        )

        cfg = getattr(sandbox, "cfg", None)
        env[ENV_SANDBOX_CONTAINER] = sandbox.container
        env[ENV_SANDBOX_DOCKER] = str(getattr(cfg, "docker_bin", "docker"))
        image = getattr(cfg, "evidence_image", None)
        if callable(image):
            env[ENV_SANDBOX_IMAGE] = str(image())
        if getattr(sandbox, "read_only", False):
            # The workspace mount is read-only, so the tool surface gives a
            # command a writable copy in the pod's /tmp instead of failing on
            # the first write — the same contract as a read-only local reviewer.
            env["FLEET_READ_ONLY_WORKSPACE"] = "1"

    # -------------------------------------------------------------------- run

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
        #: This adapter is the independent critic: it is read-only, it produces
        #: no commits, and it authenticates with a real Anthropic credential
        #: that must stay on the node rather than crossing into a pod — so its
        #: own process never runs in a container. What crosses is only the
        #: container *identity* of the exec-only pod the sentinel may have
        #: built (#88): the stdio tool server it spawns needs the name to
        #: `docker exec` `tests.run` / `build.run` into it instead of onto the
        #: node.
        sandbox: Sandbox | None = None,
        on_usage: Callable[[int, int, int], Awaitable[None]] | None = None,
        #: The per-attempt identity for the stdio tool server this harness
        #: spawns (#88): without it the server serves an empty attempt and
        #: every tool call — `tests.run` included — fails. Goes into the mcp
        #: config only, never into claude's own environment.
        mcp_env: Mapping[str, str] | None = None,
    ) -> HarnessResult:
        home = Path(dsh_home) if dsh_home is not None else workdir
        env = self.env(home, model)
        # The tool server's env is the host env plus the per-attempt identity
        # (the sentinel's `pod_env` — what a dsh pod gets from the cordis
        # patch) plus the exec-only pod's container identity. The per-attempt
        # values win on any overlap; the credential stays in `env`, where
        # claude needs it, and out of the container (see `_add_exec_pod_to_mcp_env`).
        mcp_env_all = {**env, **(dict(mcp_env) if mcp_env else {})}
        self._add_exec_pod_to_mcp_env(mcp_env_all, sandbox)
        mcp_path = self.write_mcp_config(home, mcp_cmd, mcp_env_all)
        cmd = self.command(task_path, model, mcp_path)
        stall_s = self.stall_s if self.stall_s is not None else limits.stall_s

        if self.interactive:
            return await self._run_interactive(
                cmd, env, workdir=workdir, home=home, stall_s=stall_s, on_heartbeat=on_heartbeat
            )

        log.info("claude-code start workdir=%s model=%s", workdir, model.served_name)
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(workdir),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        metered = [0, 0, 0]

        async def report(text: str) -> None:
            _, totals, _ = parse_stream(text)
            delta = tuple(max(0, total - old) for total, old in zip(totals, metered, strict=True))
            if on_usage and any(delta):
                await on_usage(*delta)
                metered[:] = [max(old, total) for old, total in zip(metered, totals, strict=True)]

        text, stalled = await self._pump(proc, stall_s, on_heartbeat, report_usage=report)
        if stalled:
            raise HarnessStalled(f"claude-code emitted nothing for {stall_s}s (killed)")

        final, (tin, tout, tcache), is_error = parse_stream(text)
        outcome, marker_summary = parse_markers(final)
        if (proc.returncode != 0 or is_error) and outcome is Outcome.DONE:
            outcome = Outcome.ERROR
        return HarnessResult(
            outcome=outcome,
            summary=marker_summary or final[-TAIL_CHARS:].strip(),
            tokens_in=max(0, tin - metered[0]),
            tokens_out=max(0, tout - metered[1]),
            tokens_cache=max(0, tcache - metered[2]),
            exit_code=proc.returncode,
        )

    async def _pump(
        self,
        proc: asyncio.subprocess.Process,
        stall_s: int,
        on_heartbeat: Callable[[], Awaitable[None]],
        report_usage: Callable[[str], Awaitable[None]] | None = None,
    ) -> tuple[str, bool]:
        """Meter while running; cancellation always stops the paid subprocess."""
        chunks: list[str] = []
        stalled = False
        completed = False
        assert proc.stdout is not None
        try:
            while True:
                try:
                    line = await asyncio.wait_for(proc.stdout.readline(), timeout=stall_s or None)
                except TimeoutError:
                    stalled = True
                    break
                if not line:
                    # EOF can precede asyncio delivering the exit status. Wait
                    # for a normal exit before deciding cleanup must kill it.
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=stall_s or None)
                        completed = True
                    except TimeoutError:
                        stalled = True
                    break
                chunks.append(line.decode("utf-8", errors="replace"))
                if report_usage:
                    await report_usage("".join(chunks))
                await on_heartbeat()
        finally:
            if not completed and proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            with contextlib.suppress(Exception):
                await proc.wait()
        return "".join(chunks), stalled

    async def _run_interactive(
        self,
        cmd: list[str],
        env: dict[str, str],
        *,
        workdir: Path,
        home: Path,
        stall_s: int,
        on_heartbeat: Callable[[], Awaitable[None]],
    ) -> HarnessResult:
        """Host the session in tmux; the pane log is the transcript and the heartbeat."""
        if self.attempt_id is None:
            raise RuntimeError("an interactive pod needs an attempt id for its tmux session")
        log.info("claude-code start (interactive) session=%s", tmux.session_name(self.attempt_id))
        rc, text, pane = await tmux.run_session(
            self.attempt_id, cmd, cwd=workdir, env=env, home=home, stall_s=stall_s, on_heartbeat=on_heartbeat
        )
        if rc == 124:
            raise HarnessStalled(f"interactive claude-code pane did not change for {stall_s}s (killed)")
        outcome, marker_summary = parse_markers(text)
        if rc == 130 and outcome is Outcome.DONE:
            outcome = Outcome.INTERRUPTED
        elif rc not in (0, 130) and outcome is Outcome.DONE:
            outcome = Outcome.ERROR
        return HarnessResult(
            outcome=outcome,
            summary=marker_summary or text[-TAIL_CHARS:].strip(),
            exit_code=rc,
            session_log=str(pane),
        )


__all__ = ["ANTHROPIC_HOST", "SERVER_NAME", "ClaudeCodeHarness", "mcp_config", "parse_stream"]
