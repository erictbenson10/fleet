"""Shared plumbing for the fleet-mcp tool surface (spec §6).

Everything a tool handler needs lives on `ToolContext`: the store, the attempt's
identity, the workspace, the fence list, and an injected Gitea client. The
context also owns the *dispatcher* — the four things spec §4.4-§4.7 say happen
around every single tool call:

1. re-read `attempts.policy` (never trust a cached copy: a human may pause or
   re-cap an attempt between two calls),
2. enforce the allowlist and the pause switch,
3. write a `tool.call` event,
4. turn a fence trip into a tool error, and the second trip into `declined`.

Handlers are plain `async (ctx, args) -> dict` functions registered in
`fleet.mcp_tools.HANDLERS`; they never touch the store's event log directly for
their own call, so the payload shape stays in one place.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import os
import shlex
import subprocess
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Protocol, runtime_checkable

from mcp.server.mcpserver.exceptions import ToolError

from fleet import config as fleet_config
from fleet.acceptance import PLAN_TOOL
from fleet.fences import fence_hit
from fleet.model import EventKind, Outcome, State
from fleet.store import AlreadyAnswered, QuestionArchived, Store

log = logging.getLogger("fleet.mcp.context")

#: How often `ask`/`request_approval` re-read the event log while blocked (spec §6).
ANSWER_POLL_S = 2.0
#: Default wall clock for `tests.run` / `build.run` when the caller gives none.
DEFAULT_CMD_TIMEOUT_S = 900
#: `gitea.issue.create` calls one attempt may make (spec §6).
MAX_CHILD_ISSUES = 5
#: Longest argument string echoed into a `tool.call` event payload.
ARG_ECHO_CHARS = 200
#: Reported as the `fence` of a path that escapes the workspace (see `escape_hit`).
ESCAPE_PATTERN = "outside-workspace"

#: Env var names (spec §6). Only the first three are required.
ENV_ATTEMPT = "FLEET_ATTEMPT_ID"
ENV_WORKDIR = "FLEET_WORKDIR"
ENV_PG_URL = "FLEET_PG_URL"
ENV_REPO = "FLEET_REPO"
ENV_BRANCH = "FLEET_BRANCH"
ENV_BASE = "FLEET_BASE"
ENV_ISSUE = "FLEET_ISSUE"
ENV_GITEA_URL = "FLEET_GITEA_URL"
ENV_GITEA_TOKEN = "GITEA_TOKEN"
ENV_FENCES = "FLEET_FENCES"
#: Container this attempt's pod runs in, when it is sandboxed (#51). Set by the
#: sentinel on the *host-side* fleet-mcp process, never inside the pod.
ENV_SANDBOX_CONTAINER = "FLEET_SANDBOX_CONTAINER"
#: Docker CLI to reach that container with.
ENV_SANDBOX_DOCKER = "FLEET_SANDBOX_DOCKER"
#: The configured pod image tag, so evidence records a stable environment (#258).
ENV_SANDBOX_IMAGE = "FLEET_SANDBOX_IMAGE"
#: The uid/gid the container runs as (the image's `agent` user). The sentinel
#: already knows it — it is the uid it chowns the workspace to at start (#51)
#: and the reason every host-side git call carries `safe.directory`. It is
#: passed on because a host-made tree inside the workspace (the
#: `tests.run against=base` worktree) must be handed to that uid before the
#: pod can write it (#270).
ENV_SANDBOX_UID = "FLEET_SANDBOX_UID"
ENV_SANDBOX_GID = "FLEET_SANDBOX_GID"
#: `1` when a command must not run unless it can be put in a pod. This is the
#: single key that closes the root-shell edge: with fleet-mcp host-side,
#: `tests.run` and `build.run` execute wherever the *server* is, so an
#: unsandboxed attempt would run the agent's arbitrary command on the node.
ENV_SANDBOX_REQUIRE = "FLEET_SANDBOX_REQUIRE"
#: Comma-separated environment variable **names** this workflow's `pod.env`
#: granted (`workflow.PodSpec.env`, docs/AUTOMATIONS.md §5.4). The values are in
#: this process's own environment — the server is host-side — and `browser.type`
#: is the only thing that reads them, expanding `$NAME` so a UI suite can sign
#: in without the model ever being handed a password.
ENV_POD_ENV = "FLEET_POD_ENV"

#: Extra `tool.call` payload keys a handler contributed during the current call.
_extra: contextvars.ContextVar[dict[str, Any]] = contextvars.ContextVar("fleet_tool_extra")


class FenceError(ToolError):
    """A write under `config.fences` (spec §4.5). Carries which pattern caught it."""

    def __init__(self, path: str, pattern: str) -> None:
        # The pod sees *this string* — name the pattern here, not just in the
        # event payload: `forbidden_path: <path>` alone is what made the #234
        # incident (and #102) undiagnosable from the pod's point of view.
        super().__init__(f"forbidden_path: {path} (fence: {pattern})")
        self.path = path
        self.pattern = pattern


@runtime_checkable
class GiteaLike(Protocol):
    """The slice of `fleet.gitea.GiteaClient` the tool surface uses.

    Declared structurally so fleet-mcp never imports the concrete client: the
    daemon injects one, and tests inject a stub.
    """

    async def comment(self, repo: str, number: int, body: str, *, marker: str | None = None) -> Any: ...

    async def set_labels(
        self, repo: str, number: int, *, add: Sequence[str] = (), remove: Sequence[str] = ()
    ) -> list[str]: ...

    async def open_or_update_pr(self, repo: str, *, head: str, base: str, title: str, body: str) -> Any: ...

    async def create_issue(self, repo: str, *, title: str, body: str, labels: Sequence[str] = ()) -> Any: ...

    async def list_issues(
        self, repo: str, *, labels: list[str] | None = None, state: str = "open", since: str | None = None
    ) -> Any: ...

    async def combined_status(self, repo: str, sha: str) -> Any: ...

    async def get_issue(self, repo: str, number: int) -> Any: ...

    async def get_pr(self, repo: str, number: int) -> Any: ...

    async def close_issue(self, repo: str, number: int) -> None: ...

    async def branch_sha(self, repo: str, branch: str) -> str: ...



#: Signatures that can only come from docker itself, never from a command.
#:
#: Two levels, and both are anchored on a phrase the *runtime* owns:
#:
#: * exec-level — the container is fine, the exec could not be launched. Docker
#:   prefixes every one of these with `OCI runtime exec failed`, for both the
#:   missing-workdir and missing-binary cases, so that prefix is the whole test.
#: * daemon-level — there is no container to exec into.
#:
#: An earlier version also listed the bare strings "no such file or directory"
#: and "executable file not found". Those were **redundant** (docker's own
#: messages already carry the OCI prefix) and **unsafe** (a test suite emits
#: that English too). Measured in a live pod:
#:
#:   missing workdir : OCI runtime exec failed: ... chdir to cwd (...) failed:
#:                     no such file or directory
#:   missing binary  : OCI runtime exec failed: ... exec: "x": executable file
#:                     not found in $PATH
#:   dead container  : Error response from daemon: No such container: x
#:   a real suite 127: cat: /nope: No such file or directory   <-- NOT ours
#:
#: The last line is a genuine command failure that must stay a result. Only
#: capitalisation separated it from the generic pattern, so the guard was one
#: `.lower()` away from converting real failures into infrastructure errors.
_OCI_EXEC_PREFIX = "OCI runtime exec failed"
_DAEMON_FAILURES = ("No such container", "is not running")


def _exec_never_started(result: CmdResult) -> bool:
    """Whether docker failed to launch the command at all.

    Deliberately narrow, in both directions: only exit 126/127, and only with a
    signature the runtime owns. A command that ran and failed — however it
    failed — is a result, and reporting it as anything else is how an
    infrastructure error becomes a test verdict (fleet#115).
    """
    if result.code not in (126, 127):
        return False
    err = result.err or ""
    if _OCI_EXEC_PREFIX in err:
        return True
    return "Error response from daemon" in err and any(sig in err for sig in _DAEMON_FAILURES)


@dataclass(slots=True)
class CmdResult:
    """One subprocess run. `timed_out` is separate from `code` because a killed
    process still reports an exit code, and the two mean different things."""

    code: int
    out: str
    err: str
    timed_out: bool = False

    @property
    def ok(self) -> bool:
        return self.code == 0 and not self.timed_out

    @property
    def text(self) -> str:
        return (self.out + ("\n" + self.err if self.err else "")).strip()


def escape_hit(path: str) -> str | None:
    """`ESCAPE_PATTERN` when `path` leaves the workspace by construction, else None.

    An absolute path or one with a `..` segment cannot be fence-checked as
    written — `Path(workdir) / "/etc/passwd"` is `/etc/passwd`, and `fence_hit`
    never sees the directory the write actually lands in. Both are refused
    before anything is staged or written.
    """
    raw = str(path).replace(os.sep, "/").strip()
    if not raw:
        return None
    if raw.startswith("/") or PurePosixPath(raw).is_absolute():
        return ESCAPE_PATTERN
    if ".." in raw.split("/"):
        return ESCAPE_PATTERN
    return None


def _parse_uid(raw: str) -> int | None:
    """A pod uid from the environment: digits or None, never a crash."""
    raw = raw.strip()
    return int(raw) if raw.isdigit() else None


def _echo(value: Any) -> Any:
    """Argument value as it goes into an event payload: strings are clipped."""
    if isinstance(value, str) and len(value) > ARG_ECHO_CHARS:
        return value[:ARG_ECHO_CHARS] + "…"
    if isinstance(value, list):
        return [_echo(v) for v in value]
    return value


Handler = Callable[["ToolContext", Mapping[str, Any]], Awaitable[dict[str, Any]]]


@dataclass
class ToolContext:
    """Everything one attempt's tool calls need, plus the dispatcher."""

    store: Store
    attempt_id: str
    workdir: Path
    repo: str = ""
    branch: str = ""
    base: str = "master"
    issue: int = 0
    fences: list[str] = field(default_factory=list)
    #: The bot token, for the two git commands that talk to the remote. Held
    #: host-side on purpose (#64): it is never in the clone's config and never
    #: in the pod's environment.
    gitea_token: str = ""
    gitea: GiteaLike | None = None
    handlers: Mapping[str, Handler] = field(default_factory=dict)
    question_ttl_s: int = 14_400
    #: Floor under a pod-supplied `ttl_s` (`questions.min_ttl_s`, spec §6).
    question_min_ttl_s: int = 600
    question_fallback: str = "park"
    answer_poll_s: float = ANSWER_POLL_S
    cmd_timeout_s: int = DEFAULT_CMD_TIMEOUT_S
    max_child_issues: int = MAX_CHILD_ISSUES
    advice_enabled: bool = True
    advice_tokens: int = 32000
    advice_wall_s: int = 180
    advice_max_requests: int = 3
    advice_queue_timeout_s: int = 600
    #: The pod's container, when this attempt is sandboxed (#51). Empty means the
    #: attempt runs on the node, and `run_cmd` then executes there too.
    sandbox_container: str = ""
    sandbox_docker: str = "docker"
    sandbox_image: str = ""
    #: The uid/gid the pod runs as, when this attempt is sandboxed. The
    #: host-made base worktree is chowned to it before the pod runs in it
    #: (#270); unknown (`None`) means a sandboxed base run must refuse.
    sandbox_uid: int | None = None
    sandbox_gid: int | None = None
    #: Refuse to run a command at all rather than run it on the node.
    sandbox_required: bool = False
    readonly_workspace: bool = False

    #: Where `loki.query` reads corner's prod logs from (`telemetry.loki_url`).
    #: Held on the context, not read from the args, so a pod cannot aim the
    #: tool at an arbitrary host on the LAN.
    loki_url: str = ""
    loki_timeout_s: float = 30.0
    #: Injected only by tests (`FakeLoki`); the real path builds a client per call.
    loki: Any | None = None

    #: Names the stage's `pod.env` granted. The *only* names a tool will expand
    #: out of this process's environment — an empty tuple, which is every
    #: workflow but `uitest`, means `$FOO` is left exactly as it was typed.
    pod_env: tuple[str, ...] = ()

    # ------------------------------------------------------------------ wiring

    @classmethod
    def from_env(
        cls,
        store: Store,
        *,
        gitea: GiteaLike | None = None,
        cfg: fleet_config.Config | None = None,
        handlers: Mapping[str, Handler] | None = None,
        env: Mapping[str, str] | None = None,
    ) -> ToolContext:
        """Build a context from the per-attempt environment (spec §6).

        Config supplies fences and the question TTL. When no config file is
        present the packaged defaults are used, and `FLEET_FENCES` (comma
        separated) still overrides the fence list, so a pod is never fenceless
        merely because its config file moved.

        The config fallback is resolved *for this attempt's repo* (`FLEET_REPO`),
        so a pod reading its own fences from disk sees the same per-repo list the
        sentinel handed it in `FLEET_FENCES` (#102).
        """
        environ = os.environ if env is None else env
        conf = cfg if cfg is not None else _load_config_or_default()
        repo = environ.get(ENV_REPO, "")
        fences = conf.fences_for(repo)
        if environ.get(ENV_FENCES):
            fences = [p.strip() for p in environ[ENV_FENCES].split(",") if p.strip()]
        return cls(
            store=store,
            sandbox_container=environ.get(ENV_SANDBOX_CONTAINER, ""),
            sandbox_docker=environ.get(ENV_SANDBOX_DOCKER, "") or "docker",
            sandbox_image=environ.get(ENV_SANDBOX_IMAGE, ""),
            sandbox_uid=_parse_uid(environ.get(ENV_SANDBOX_UID, "")),
            sandbox_gid=_parse_uid(environ.get(ENV_SANDBOX_GID, "")),
            sandbox_required=environ.get(ENV_SANDBOX_REQUIRE, "") in ("1", "true", "yes"),
            readonly_workspace=environ.get("FLEET_READ_ONLY_WORKSPACE", "") in ("1", "true", "yes"),

            pod_env=tuple(n.strip() for n in environ.get(ENV_POD_ENV, "").split(",") if n.strip()),
            attempt_id=environ.get(ENV_ATTEMPT, ""),
            workdir=Path(environ.get(ENV_WORKDIR, ".")).expanduser(),
            repo=repo,
            branch=environ.get(ENV_BRANCH, ""),
            base=environ.get(ENV_BASE, "master") or "master",
            issue=int(environ.get(ENV_ISSUE) or 0),
            fences=fences,
            gitea_token=environ.get(ENV_GITEA_TOKEN, ""),
            gitea=gitea,
            handlers=dict(handlers or {}),
            question_ttl_s=conf.questions.human_ttl_s,
            question_min_ttl_s=conf.questions.min_ttl_s,
            question_fallback=conf.questions.fallback,
            advice_enabled=conf.advice.enabled,
            advice_tokens=conf.advice.tokens,
            advice_wall_s=conf.advice.wall_s,
            advice_max_requests=conf.advice.max_requests_per_run,
            advice_queue_timeout_s=conf.advice.queue_timeout_s,

            loki_url=conf.telemetry.loki_url,
            loki_timeout_s=conf.telemetry.timeout_s,
        )

    @property
    def run_id(self) -> str:
        """The run this attempt belongs to (`7f3a` from `7f3a.2`)."""
        return self.attempt_id.split(".", 1)[0]

    @property
    def marker(self) -> str:
        """Comment marker so a re-run edits its own comment rather than piling up."""
        return f"fleet:run={self.run_id}"

    def require_gitea(self) -> GiteaLike:
        if self.gitea is None:
            raise ToolError("unavailable: no gitea client configured")
        return self.gitea

    # -------------------------------------------------------------- dispatcher

    async def call(self, tool: str, args: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Run one tool under policy, fence and event discipline (spec §6)."""
        clean = {k: v for k, v in dict(args or {}).items() if v is not None}
        token = _extra.set({})
        started = time.monotonic()
        try:
            # REVIEW: `get_policy` raises a bare `StoreError` from *outside* the
            # guarded block below, so a DB blip is neither converted into a
            # `ToolError` the harness can read nor logged as a `tool.call` — the
            # call simply vanishes from the ledger. Left as-is here: moving it
            # changes what a store outage does to every tool at once.
            policy = await self.store.get_policy(self.attempt_id)
            if self.readonly_workspace and tool in {
                "git.commit", "git.push", "gitea.pr.open", "gitea.issue.create", "gitea.issue.resolve"
            }:
                message = f"denied: {tool} cannot mutate a read-only review/advice workspace"
                await self._event(tool, clean, ok=False, started=started, error=message)
                raise ToolError(message)
            if policy.tools and tool not in policy.tools:
                # Denied calls never reach the handler: no side effect, by definition.
                message = f"denied: {tool} not in policy"
                await self._event(tool, clean, ok=False, started=started, error=message)
                raise ToolError(message)

            if policy.paused:
                await self._event(tool, clean, ok=False, started=started, error="paused", ran=False)
                raise ToolError("paused")

            from fleet.crew import crew_blocker  # noqa: PLC0415 - graph depends on workflow/model

            run = await self.store.get_run(self.run_id)
            blocker = await crew_blocker(self.store, run) if run is not None else None
            if blocker:
                await self._event(tool, clean, ok=False, started=started, error=blocker, ran=False)
                raise ToolError(blocker)

            handler = self.handlers.get(tool)
            if handler is None:
                raise ToolError(f"unknown tool: {tool}")

            try:
                if (PLAN_TOOL in policy.tools and tool in {"git.commit", "git.push", "gitea.pr.open"}
                        and await self.store.acceptance_plan(self.run_id) is None):
                    raise ToolError(
                        "Record task.plan before committing, pushing, or opening a PR. If "
                        "`task.plan` is not in your exposed tool list, the pod's MCP sync "
                        "dropped it — the server is still serving it. Call `task.plan` "
                        "directly over this attempt's own fleet-mcp streamable-http "
                        "endpoint: the URL and the per-attempt bearer token are in the "
                        "mcp-fleet entry of the profile's cordis.patch.yml under "
                        "$DSH_HOME. The server-side dispatcher applies as usual, and "
                        "this gate then clears."
                    )
                if tool.startswith("browser.") and tool != "browser.close":
                    from fleet.mcp_tools.uitest_ops import run_browser_tool

                    result = await run_browser_tool(self, tool, clean, handler)
                else:
                    result = await handler(self, clean)
            except FenceError as exc:
                await self._event(
                    tool, clean, ok=False, started=started, error=str(exc), fence=exc.pattern, path=exc.path
                )
                await self._decline_on_second_fence(exc)
                raise
            except ToolError as exc:
                await self._event(tool, clean, ok=False, started=started, error=str(exc))
                raise
            except Exception as exc:  # a crash is still a tool result, not a dead server
                await self._event(tool, clean, ok=False, started=started, error=f"{type(exc).__name__}: {exc}")
                raise ToolError(f"{tool} failed: {exc}") from exc

            if (await self.store.get_policy(self.attempt_id)).paused:
                # An operator may pause while the handler is running. Finish
                # that call, then tell the harness to stop at this boundary.
                await self._event(tool, clean, ok=False, started=started, error="paused", ran=True)
                raise ToolError("paused")

            await self._event(tool, clean, ok=True, started=started)
            return await self._with_messages(result, crew_allowed=not policy.tools or "crew.inbox" in policy.tools)
        finally:
            _extra.reset(token)

    async def take_messages(self) -> list[dict[str, Any]]:
        """Undelivered `fleet say` messages, marked delivered as they are handed over.

        A human cannot type at a headless pod, so a message rides out on the
        next tool result instead: the dispatcher already re-reads state before
        every call, and this is the same trip. Delivery is at-most-once, by
        cursor — a message the pod misses once is better than one it re-reads
        on every call for the rest of the attempt.
        """
        try:
            pending = await self.store.pending_messages(self.attempt_id)
        except Exception as exc:  # noqa: BLE001 - a store blip must not fail the tool call
            log.warning("could not read messages for %s: %s", self.attempt_id, exc)
            return []
        if not pending:
            return []
        await self.store.ack_messages(self.attempt_id, pending[-1].id)
        return [
            {"ts": e.ts.isoformat(), "by": e.payload.get("by") or "human", "text": e.payload.get("text") or ""}
            for e in pending
        ]

    async def _with_messages(self, result: Any, *, crew_allowed: bool = False) -> Any:
        """Deliver human and crew messages between completed tool calls.

        Crew delivery never acknowledges a message. On a replacement attempt,
        still-pending messages are delivered again with the same IDs, allowing
        explicit acknowledgment and idempotent processing by the recipient.
        """
        if not isinstance(result, dict):
            return result
        messages = await self.take_messages()
        if messages:
            result = {**result, "messages": [*result.get("messages", []), *messages]}
        if crew_allowed and "crew_messages" not in result:
            try:
                page = await self.store.crew_inbox(self.attempt_id, undelivered_only=True)
                if page["messages"]:
                    result = {**result, "crew_messages": page["messages"], "crew_has_more": page["has_more"]}
            except Exception as exc:  # delivery failure must not obscure a completed tool
                log.warning("could not deliver crew messages for %s: %s", self.attempt_id, exc)
        return result

    def note(self, **payload: Any) -> None:
        """Add keys to the `tool.call` event the dispatcher is about to write."""
        try:
            _extra.get().update(payload)
        except LookupError:  # called outside a dispatch (a direct handler test)
            pass

    async def _event(self, tool: str, args: Mapping[str, Any], *, ok: bool, started: float, **rest: Any) -> None:
        payload: dict[str, Any] = {
            "tool": tool,
            "ok": ok,
            "ms": int((time.monotonic() - started) * 1000),
            "args": {k: _echo(v) for k, v in args.items()},
        }
        try:
            payload.update(_extra.get())
        except LookupError:
            pass
        payload.update({k: v for k, v in rest.items() if v is not None})
        await self.store.add_event(self.attempt_id, EventKind.TOOL_CALL, payload)

    async def _decline_on_second_fence(self, exc: FenceError) -> None:
        """Second fence trip in one attempt → `declined` (spec §4.5)."""
        trips = 0
        for event in await self.store.list_events(self.attempt_id, kind=EventKind.TOOL_CALL, limit=500):
            if str(event.payload.get("error", "")).startswith("forbidden_path"):
                trips += 1
        if trips >= 2:
            await self.store.update_attempt_state(
                self.attempt_id,
                State.DECLINED,
                outcome=Outcome.DECLINED,
                reason=f"forbidden_path: {exc.path}",
            )
            # A declined attempt is over; its claims must not keep other pods
            # off those paths (DECISIONS: released by eject *and* by this).
            await self.store.release_claims(self.attempt_id)

    # ------------------------------------------------------------ fence + exec

    def check_fence(self, paths: Sequence[str]) -> None:
        """Raise on the first fenced path. Callers pass repo-relative paths."""
        for path in paths:
            pattern = fence_hit(path, self.fences)
            if pattern is not None:
                raise FenceError(str(path).replace(os.sep, "/"), pattern)

    def check_escape(self, paths: Sequence[str]) -> None:
        """Raise on the first path that leaves the workspace (see `escape_hit`).

        Separate from `check_fence` because it is a precondition *of* fencing:
        an absolute path or a `..` segment makes the fence check meaningless, so
        it is refused first — as a `FenceError`, so it counts toward the §4.5
        second-trip decline like any other write the agent was told not to make.
        """
        for path in paths:
            pattern = escape_hit(path)
            if pattern is not None:
                raise FenceError(str(path).replace(os.sep, "/"), pattern)

    def inside_workdir(self, target: Path) -> bool:
        """Whether `target` resolves inside the workspace (symlinks included)."""
        try:
            return target.resolve().is_relative_to(self.workdir.resolve())
        except OSError:  # an unresolvable path is not one we are willing to write
            return False

    async def run_cmd(
        self,
        cmd: str | Sequence[str],
        *,
        cwd: Path | None = None,
        timeout_s: float | None = None,
        on_host: bool = False,
    ) -> CmdResult:
        """Run a command in the workspace — **inside the pod when there is one**.

        This is the choke point for `tests.run` and `build.run`, which are an
        agent-chosen command line. Once fleet-mcp moved host-side (#51) the
        server no longer lives in the pod, so an unrouted `run_cmd` executes the
        agent's arbitrary command *on the node*, as the daemon's uid — a root
        shell handed to every attempt, and a sharper edge than any environment
        variable, because it needs no one to go looking for anything.

        So: with a container, the command goes through `docker exec`. Without
        one, `sandbox_required` decides whether running on the node is
        acceptable or an error. Bind mounts use identical host and container
        paths, so `cwd` needs no translation either way.

        `on_host` is the deliberate exception, and `git` is the only caller.
        Git is the *governed* verb surface: the fence is evaluated on the index,
        `closes #N` is rewritten before a push, and the Gitea credential is held
        host-side on purpose (#64). Running those in the pod would either move
        the credential into it or simply fail. An agent never reaches this flag —
        it is not a tool argument.
        """
        where = str(cwd or self.workdir)
        limit = self.cmd_timeout_s if timeout_s is None else timeout_s
        if on_host:
            return await self._run_on_host(cmd, where=where, limit=limit)
        if not self.sandbox_container and (self.sandbox_required or self.readonly_workspace):
            shown = cmd if isinstance(cmd, str) else shlex.join(str(c) for c in cmd)
            return CmdResult(
                code=126,
                out="",
                err=(
                    "refused: sandbox.require is on and this attempt has no pod, so running "
                    f"this would execute on the fleet node rather than in a container: {shown}"
                ),
            )
        if not self.sandbox_container:
            return await self._run_on_host(cmd, where=where, limit=limit)
        argv = [self.sandbox_docker, "exec", "--workdir", where, self.sandbox_container]
        # A non-login shell preserves the image's PATH. pipefail also preserves
        # a failed test/build exit when its output is piped through tail or tee.
        # A *login* shell sources /etc/profile, which
        # overwrites the image's `ENV PATH` with the distro default and drops
        # /usr/local/node-22/bin, /usr/sbin and /sbin:
        #
        #   $ docker run --rm fleet-pod:1 sh -lc 'echo $PATH'
        #   /usr/local/bin:/usr/bin:/bin:/usr/local/games:/usr/games
        #
        # so anything the image put on PATH is invisible to `tests.run` and
        # `build.run`, and the pod reports `command not found` for a binary that
        # is right there. The image is the authority on PATH — same rule as
        # `sandbox.ENV_ALLOW` omitting it.
        argv += ["bash", "-o", "pipefail", "-c", cmd] if isinstance(cmd, str) else [str(c) for c in cmd]
        proc = await asyncio.create_subprocess_exec(
            *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        result = await self._collect(proc, cmd, limit)
        # A container that could not *start* the command has not told us
        # anything about the command. Docker reports that as exit 127 with an
        # OCI message on stderr, and returning it as a result meant a missing
        # working directory read as "the tests failed" — which is exactly how
        # `tests.run against=base` manufactured the red half of a
        # `tests-red-green` pair without running a single test.
        if _exec_never_started(result):
            raise ToolError(
                f"the pod could not start this command (docker exec exit {result.code}): {result.err.strip()[:300]}"
            )
        return result

    async def _run_on_host(
        self, cmd: str | Sequence[str], *, where: str, limit: float, env: Mapping[str, str] | None = None
    ) -> CmdResult:
        """The pre-#51 path: run it on this node, in the workspace."""
        environ = None if env is None else {**os.environ, **env}
        if isinstance(cmd, str):
            proc = await asyncio.create_subprocess_exec(
                "bash",
                "-o",
                "pipefail",
                "-c",
                cmd,
                cwd=where,
                env=environ,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        else:
            proc = await asyncio.create_subprocess_exec(
                *[str(c) for c in cmd],
                cwd=where,
                env=environ,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        return await self._collect(proc, cmd, limit)

    @staticmethod
    async def _collect(proc: Any, cmd: str | Sequence[str], limit: float) -> CmdResult:
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=limit)
        except TimeoutError:
            proc.kill()
            await proc.wait()
            shown = cmd if isinstance(cmd, str) else shlex.join(str(c) for c in cmd)
            return CmdResult(code=124, out="", err=f"timeout after {limit}s: {shown}", timed_out=True)
        return CmdResult(code=proc.returncode or 0, out=out.decode(errors="replace"), err=err.decode(errors="replace"))

    async def git(
        self, *args: str, cwd: Path | None = None, timeout_s: float | None = 120, authenticated: bool = False
    ) -> CmdResult:
        """Always on the host — git is the governed surface, see `run_cmd`.

        `safe.directory` because a sandboxed workspace is owned by the pod's uid
        and this runs as root: without it every git tool fails with `fatal:
        detected dubious ownership`.

        `authenticated` is for the commands that talk to the remote. The clone
        URL deliberately carries no credential (#64) — it used to, and git wrote
        it verbatim into `.git/config` in the one directory that gets mounted
        into a pod — so a push has to be given one out of band or git asks for a
        username on a non-tty and fails with `could not read Username`. The
        sentinel's own git already does this; the tool surface did not, which is
        why a pod could commit and never push.
        """
        from fleet.sentinel import (  # noqa: PLC0415 - avoids an import cycle
            GIT_TOKEN_ENV,
            SAFE_DIRECTORY_ARGS,
            credential_args,
        )

        token = self.gitea_token if authenticated else None
        argv = ["git", *SAFE_DIRECTORY_ARGS, *credential_args(token), *args]
        env = {GIT_TOKEN_ENV: token} if token else None
        where = str(cwd or self.workdir)
        limit = self.cmd_timeout_s if timeout_s is None else timeout_s
        return await self._run_on_host(argv, where=where, limit=limit, env=env)

    async def git_ok(self, *args: str, cwd: Path | None = None) -> str:
        result = await self.git(*args, cwd=cwd)
        if not result.ok:
            raise ToolError(f"git {' '.join(args)} failed: {result.text[:400]}")
        return result.out.strip()

    def artifact_path(self, name: str) -> Path:
        """Where evidence artifacts land: `<workdir>/.fleet/artifacts/<name>`.

        The directory sits inside the workspace so evidence travels with it, so
        it is added to `.git/info/exclude` on first use — a local ignore, which
        keeps `git add -A` from committing fleet's own logs into the repo
        without editing the repo's `.gitignore`.
        """
        directory = self.workdir / ".fleet" / "artifacts"
        directory.mkdir(parents=True, exist_ok=True)
        self._local_ignore(".fleet/")
        return directory / name

    def scratch_path(self, *parts: str) -> Path:
        """A working directory under `<workdir>/.fleet/` — **visible to the pod**.

        Anything a tool needs to *run in* has to live inside the workspace,
        because that is what the sandbox bind-mounts, at the same absolute path
        on both sides. A host `mkdtemp` does not exist inside the container, and
        `docker exec --workdir <missing>` does not fail politely — it exits 127,
        which `tests.run` read as "the tests failed" (see `run_cmd`).

        Ignored via `.git/info/exclude` like the artifacts directory, so it
        never reaches a commit.
        """
        directory = self.workdir.joinpath(".fleet", *parts)
        directory.mkdir(parents=True, exist_ok=True)
        self._local_ignore(".fleet/")
        return directory

    def _local_ignore(self, entry: str) -> None:
        """Add `entry` to this clone's `info/exclude` (best effort).

        The path comes from `git rev-parse --git-path`, never from assuming a
        `.git` *directory`: a pod's workspace is usually a linked `git worktree`,
        where `.git` is a file and the old directory test bailed out — leaving
        `.fleet/artifacts/*` un-ignored for `git add -A` to sweep into a commit.

        The lookup carries `safe.directory` like every other host-side git call
        (see `sentinel.SAFE_DIRECTORY_ARGS`): fleetd runs as root while a
        sandboxed workspace is chowned to the pod's uid (#51), and without the
        flag git refuses the repo with `detected dubious ownership`. That is the
        f136.2 measurement — the refusal hit a silent `return`, `.fleet/` never
        reached `info/exclude`, and nothing said why.
        """
        from fleet.sentinel import SAFE_DIRECTORY_ARGS  # noqa: PLC0415 - avoids an import cycle

        try:
            found = subprocess.run(  # fixed argv, no shell
                ["git", *SAFE_DIRECTORY_ARGS, "rev-parse", "--git-path", "info/exclude"],
                cwd=str(self.workdir),
                capture_output=True,
                text=True,
                timeout=30,
            )
            if found.returncode != 0 or not found.stdout.strip():
                if "not a git repository" in found.stderr:
                    log.debug("info/exclude skipped, %s is not a repo", self.workdir)
                    return  # not a repo: nothing to ignore into
                detail = found.stderr.strip() or f"git exit {found.returncode}"
                log.warning("info/exclude lookup failed in %s: %s", self.workdir, detail)
                return
            exclude = Path(found.stdout.strip())
            if not exclude.is_absolute():
                exclude = self.workdir / exclude
            exclude.parent.mkdir(parents=True, exist_ok=True)
            current = exclude.read_text(encoding="utf-8") if exclude.exists() else ""
            if entry not in current.split():
                exclude.write_text(f"{current.rstrip()}\n{entry}\n".lstrip(), encoding="utf-8")
        except (OSError, subprocess.SubprocessError) as exc:
            log.warning("info/exclude write failed in %s: %s", self.workdir, exc)  # still best effort

    async def record_evidence(self, kind: str, ok: bool, artifact_path: str | None = None, **rest: Any) -> None:
        from fleet.evidence import provenance

        binding = await asyncio.to_thread(
            provenance, self.workdir, self.base, self.sandbox_container, self.sandbox_docker, self.sandbox_image
        )
        if artifact_path:
            import hashlib
            import shutil

            source = Path(artifact_path)
            if source.is_file():
                digest = hashlib.sha256(source.read_bytes()).hexdigest()
                target = self.workdir.parent / "logs" / "evidence" / self.attempt_id / f"{digest}{source.suffix}"
                target.parent.mkdir(parents=True, exist_ok=True)
                if source.resolve() != target.resolve():
                    shutil.copy2(source, target)
                artifact_path = str(target)
        payload = {"type": kind, "ok": ok, "artifact_path": artifact_path, **rest, "provenance": binding}
        await self.store.add_event(self.attempt_id, EventKind.EVIDENCE, payload)

    # -------------------------------------------------------------- questions

    async def answer(self, qid: str, answer: str, by: str = "sentinel") -> bool:
        """Answer an open question. The sentinel, the CLI and tests all use this.

        A question that already has an answer returns `False` here rather than
        raising: this is the in-process path, and its one caller wants to know
        whether *this* answer landed, not to handle a conflict.
        """
        try:
            return await self.store.answer_question(qid, answer, by=by)
        except (AlreadyAnswered, QuestionArchived):
            return False

    async def await_answer(self, qid: str, ttl_s: int | None = None) -> dict[str, Any]:
        """Block until the question is answered or its TTL runs out (spec §6).

        The attempt sits in `needs_answer` while we wait and returns to `running`
        the moment an answer lands. On a TTL expiry the state is *left* at
        `needs_answer`: parking or declining a timed-out question is the
        reconcile loop's call (§9.4), not ours.
        """
        deadline = time.monotonic() + float(ttl_s if ttl_s is not None else self.question_ttl_s)
        await self.store.update_attempt_state(self.attempt_id, State.NEEDS_ANSWER)
        # REVIEW: two known gaps in this loop, both left alone here because the
        # fix belongs on the sentinel/reconcile side of the boundary.
        # 1. No heartbeat: the loop writes nothing while it waits, so the
        #    sentinel's stall watchdog kills the attempt at `stall_s` (~900s)
        #    long before the 4h question TTL this deadline implements.
        # 2. A transient `asyncpg` error escapes as a `ToolError` with the
        #    attempt still in `needs_answer`; the agent's natural retry then
        #    opens a *second* question for the same decision, and a human
        #    answering one of them releases nothing.
        while True:
            for event in await self.store.list_events(self.attempt_id, kind=EventKind.ANSWER, limit=200):
                if str(event.payload.get("qid")) == qid:
                    await self.store.update_attempt_state(self.attempt_id, State.RUNNING)
                    return {
                        "answered": True,
                        "qid": qid,
                        "answer": event.payload.get("answer"),
                        "by": event.payload.get("by"),
                    }
            if time.monotonic() >= deadline:
                return {"answered": False, "qid": qid, "fallback": self.question_fallback}
            await asyncio.sleep(self.answer_poll_s)


def _load_config_or_default() -> fleet_config.Config:
    """The config file when there is one, packaged defaults otherwise."""
    try:
        return fleet_config.load()
    except (FileNotFoundError, ValueError, json.JSONDecodeError):
        return fleet_config.Config()


__all__ = [
    "ANSWER_POLL_S",
    "ARG_ECHO_CHARS",
    "DEFAULT_CMD_TIMEOUT_S",
    "ENV_ATTEMPT",
    "ENV_BASE",
    "ENV_BRANCH",
    "ENV_FENCES",
    "ENV_GITEA_TOKEN",
    "ENV_GITEA_URL",
    "ENV_ISSUE",
    "ENV_PG_URL",
    "ENV_REPO",
    "ENV_WORKDIR",
    "ESCAPE_PATTERN",
    "MAX_CHILD_ISSUES",
    "CmdResult",
    "FenceError",
    "GiteaLike",
    "Handler",
    "ToolContext",
    "ToolError",
    "escape_hit",
    "fence_hit",
]
