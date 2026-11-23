"""The `dsh` harness adapter (spec §5).

Runs `node <dsh> --profile headless "<task>"` inside a per-attempt `DSH_HOME`
the sentinel generated, with permissions wide open (the sentinel's fences and
`fleet-mcp`'s allowlist are the real guard, not dsh's prompt gate) and the
stream idle window agent-dispatch already learned it needs, because LiteLLM
drops a quiet stream.

Two things this adapter knows that nothing else does:

* **The stall signal is the session log.** A wedged model call keeps the
  process alive and the pipe open; only the session log stopping its growth
  says nothing is happening. That is watched here and reported as activity to
  the sentinel.
* **Markers are the outcome.** dsh's last message is prose; `**DECLINED:**` /
  `DECLINED:` and `PARTIAL:` are the contract that turns prose into one of the
  closed `Outcome` values.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import os
import re
import threading
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from fleet.config import Config, DshConfig
from fleet.harness import tmux
from fleet.harness.base import HarnessResult
from fleet.model import Limits, ModelRef, Outcome
from fleet.sandbox import NullSandbox, Sandbox

log = logging.getLogger("fleet.harness.dsh")

#: `(tokens_in, tokens_out, tokens_cache)` grown since the last report — what a
#: harness hands the sentinel while the pod is still working.
UsageCallback = Callable[[int, int, int], Awaitable[None]]

#: The profile fleetd runs headless pods under (`dsh --profile headless`):
#: answer one task, print the result, exit.
DSH_PROFILE = "headless"

#: `**DECLINED:** why` or `DECLINED: why`, anywhere in the final output.
DECLINED_RE = re.compile(r"^\s*(?:\*\*)?DECLINED:?(?:\*\*)?:?\s*(.*)$", re.IGNORECASE | re.MULTILINE)
#: `**REJECT:** why` or `REJECT: why` — the task is real, this pod is not the
#: one for it (docs/AUTOMATIONS.md §4). Same shape as `DECLINED_RE` on purpose:
#: a model that has been told to start its final message with the marker still
#: bolds it, indents it, or double-colons it, and none of that changes what it
#: said. `REJECTED:` is accepted too — it is the word the ledger uses, so a pod
#: reading its own history will write it back.
REJECT_RE = re.compile(r"^\s*(?:\*\*)?REJECT(?:ED)?:?(?:\*\*)?:?\s*(.*)$", re.IGNORECASE | re.MULTILINE)
#: `PARTIAL: what is left`.
PARTIAL_RE = re.compile(r"^\s*(?:\*\*)?PARTIAL:?(?:\*\*)?:?\s*(.*)$", re.IGNORECASE | re.MULTILINE)

#: How often the stall watchdog looks at the session log.
POLL_S = 1.0
#: How often the watchdog turns the log's growth into a live `budget` event
#: (cornerstone/fleet#179). The log is re-read whole (appended zstd frames), so
#: this is minutes, not the 1 s stall poll — and tokens/min is per minute anyway.
USAGE_SAMPLE_S = 60.0

#: zstd frame header; a session log is only sometimes compressed.
ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"

#: Tail of the process output kept for the summary / failure fingerprint.
TAIL_CHARS = 4000

#: Final reports carry findings tables; diagnostic transcript tails stay smaller.
FINAL_MESSAGE_CHARS = 16000

#: Lines of harness output carried on every result, for the failure event.
TAIL_LINES = 40

#: Most of a pod's stdout `fleetd` will ever hold at once (1 MiB).
#:
#: Everything downstream reads the *end* of the stream — `parse_markers` wants
#: dsh's final prose, `summary` is the last `TAIL_CHARS`, `output_tail` the last
#: `TAIL_LINES` — but the pipe used to be drained with `proc.communicate()`,
#: which buffers the entire thing. A pod that streams (12 of them were pushing
#: ~1.79M tokens a minute) therefore charged its whole transcript to the
#: daemon's heap to have 4,000 characters read off the end of it. 1 MiB is three
#: orders of magnitude more than any consumer looks at and still bounded.
OUTPUT_CAP_BYTES = 1 << 20


def tail_lines(text: str, lines: int = TAIL_LINES, max_chars: int = TAIL_CHARS) -> str:
    """The last `lines` lines of `text`, bounded by `max_chars`.

    Lines rather than characters because what is wanted is a stack trace's end,
    and a byte window cuts one mid-token.
    """
    kept = "\n".join((text or "").splitlines()[-lines:]).strip()
    return kept[-max_chars:]


async def read_capped(stream: asyncio.StreamReader | None, cap: int = OUTPUT_CAP_BYTES) -> bytes:
    """Drain `stream` to EOF, retaining at most its last `cap` bytes.

    The stream is still read to the end — a pod whose pipe is not drained blocks
    on its next write — but the daemon's memory is flat in the size of what the
    pod printed rather than linear in it.
    """
    if stream is None:
        return b""
    buf = bytearray()
    while True:
        chunk = await stream.read(65536)
        if not chunk:
            return bytes(buf)
        buf += chunk
        if len(buf) > cap:
            del buf[: len(buf) - cap]


class HarnessStalled(RuntimeError):
    """The session log stopped growing for `stall_s` — the runner is wedged."""


def parse_markers(text: str) -> tuple[Outcome, str]:
    """Map dsh's final prose onto an `Outcome` (spec §5, docs/AUTOMATIONS.md §4).

    Precedence is `DECLINED` > `REJECT` > `PARTIAL`, from the strongest
    statement to the weakest. `DECLINED` first because it is a claim about the
    *issue* ("this is wrong or unsafe") and outranks a claim about the *pod*
    ("this is right but not mine"); both outrank having done some of the work.
    """
    declined = DECLINED_RE.search(text or "")
    if declined:
        return Outcome.DECLINED, declined.group(1).strip()
    rejected = REJECT_RE.search(text or "")
    if rejected:
        return Outcome.REJECTED, rejected.group(1).strip()
    partial = PARTIAL_RE.search(text or "")
    if partial:
        return Outcome.PARTIAL, partial.group(1).strip()
    return Outcome.DONE, ""


#: The token fields dsh actually writes.  `@deepseek-ai/dsh-llm-pi-ai`'s
#: `mapUsage` builds `{inputTokens, outputTokens, totalTokens, cacheReadTokens?,
#: cacheWriteTokens?}` and `dsh-token-meter` reads exactly those — camelCase, on
#: a real install (checked against /opt/fleet/dsh on CT 100).  The snake_case
#: spellings are what an OpenAI- or Anthropic-shaped adapter would emit, and
#: cost nothing to keep accepting.
USAGE_IN_KEYS = ("inputTokens", "input_tokens", "prompt_tokens", "promptTokens", "uncachedInputTokens")
USAGE_OUT_KEYS = ("outputTokens", "output_tokens", "completion_tokens", "completionTokens")
USAGE_CACHE_READ_KEYS = ("cacheReadTokens", "cache_read_input_tokens", "cached_tokens", "cachedTokens")
USAGE_CACHE_WRITE_KEYS = ("cacheWriteTokens", "cache_creation_input_tokens")
USAGE_KEYS = USAGE_IN_KEYS + USAGE_OUT_KEYS + USAGE_CACHE_READ_KEYS + USAGE_CACHE_WRITE_KEYS


def _first_int(source: Mapping[str, Any], keys: Sequence[str]) -> int:
    for key in keys:
        value = source.get(key)
        if isinstance(value, bool) or value is None:
            continue
        try:
            return int(value)
        except (TypeError, ValueError):
            continue
    return 0


def _usages(node: Any) -> Iterator[tuple[int, int, int, int]]:
    """Every `(in, out, cache_read, cache_write)` a record carries, at any depth.

    dsh hangs usage off different nodes depending on the plugin that emitted the
    event, so this looks for the *field names* rather than for a path.
    """
    if isinstance(node, Mapping):
        if any(key in node for key in USAGE_KEYS):
            yield (
                _first_int(node, USAGE_IN_KEYS),
                _first_int(node, USAGE_OUT_KEYS),
                _first_int(node, USAGE_CACHE_READ_KEYS),
                _first_int(node, USAGE_CACHE_WRITE_KEYS),
            )
        for value in node.values():
            yield from _usages(value)
    elif isinstance(node, list):
        for value in node:
            yield from _usages(value)


def decode_session_log(session_log: Path) -> str:
    """The JSONL text of a dsh session log, whether or not it is zstd, and across frames."""
    raw = Path(session_log).read_bytes()
    if not raw.startswith(ZSTD_MAGIC):
        return raw.decode("utf-8", errors="replace")
    import zstandard  # noqa: PLC0415 - kept local so a missing wheel degrades instead of failing import

    decompressor = zstandard.ZstdDecompressor()
    try:
        # dsh appends a frame as the session grows; without this the reader
        # stops at the first one and the whole tail of the session is invisible.
        data = decompressor.stream_reader(io.BytesIO(raw), read_across_frames=True).read()
    except TypeError:  # pragma: no cover - zstandard < 0.20
        data = decompressor.stream_reader(io.BytesIO(raw)).read()
    return data.decode("utf-8", errors="replace")


def session_records(session_log: Path) -> Iterator[dict[str, Any]]:
    """Stream parsed records without retaining the whole decompressed transcript."""
    with contextlib.ExitStack() as stack:
        source = stack.enter_context(Path(session_log).open("rb"))
        compressed = source.read(len(ZSTD_MAGIC)) == ZSTD_MAGIC
        source.seek(0)
        if compressed:
            import zstandard

            decompressor = zstandard.ZstdDecompressor()
            try:
                reader = decompressor.stream_reader(source, read_across_frames=True)
            except TypeError:  # pragma: no cover - zstandard < 0.20
                reader = decompressor.stream_reader(source)
            source = stack.enter_context(reader)
        stream = stack.enter_context(io.TextIOWrapper(source, encoding="utf-8", errors="replace"))
        for line in stream:
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if isinstance(record, dict):
                yield record


#: The record dsh writes once per model request, carrying that request's final
#: usage. Every one is preceded by an `assistant/chunk` with identical numbers
#: (21 of 21 and 14 of 14 on the first two real pod logs), so counting both
#: doubles the bill.
REQUEST_RECORD_KINDS = ("assistant/message",)


def usage_rows(session_log: Path) -> list[tuple[str, tuple[int, int, int, int]]]:
    """`(record type, (in, out, cache_read, cache_write))` for every usage-bearing record."""
    rows: list[tuple[str, tuple[int, int, int, int]]] = []
    version = 0
    for record in session_records(Path(session_log)):
        kind = str(record.get("type") or record.get("kind") or "?")
        if kind == "session":
            version = _first_int(record, ("version",))
        # V3 embeds the stream (including its final usage) inside the final
        # message. The canonical usage wins, even when it is zero. Older logs
        # put it under data.message; retain the fallback for other producers.
        data = record.get("data")
        source: Any = record
        if isinstance(data, Mapping):
            message = data.get("message")
            if isinstance(data.get("usage"), Mapping):
                source = data["usage"]
            elif isinstance(message, Mapping) and isinstance(message.get("usage"), Mapping):
                source = message["usage"]
        for usage in _usages(source):
            if version == 3 and isinstance(source, Mapping) and "inputTokens" in source:
                # pi-ai V3 input excludes cache reads/writes. Fleet's ledger
                # expects inclusive input, then subtracts cache once when
                # charging budgets. Do not reinterpret historical log formats.
                tin, tout, cached, written = usage
                usage = (tin + cached + written, tout, cached, written)
            if any(usage):
                rows.append((kind, usage))
    return rows


def sum_usage(rows: Sequence[tuple[str, tuple[int, int, int, int]]]) -> tuple[int, int, int, int]:
    """One model request is one charge: sum the per-request records, count each once.

    Measured on the first two real pod logs from CT 100 (6de5.2, 5543.1): each
    `assistant/message` is one request, its `inputTokens` is that request's own
    prompt (monotonically rising as the conversation grows — the whole history is
    re-sent every time, and re-billed every time) and its `outputTokens` is that
    request's completion (52, 308, 154, … — not monotonic, so not a running
    total). A 21-request turn therefore cost 346,645 input tokens, not the
    20,465 of its largest request.

    `assistant/chunk` duplicates the message it precedes, so requests are
    counted from the message records; a log that carries only chunks falls back
    to those with consecutive duplicates collapsed.
    """
    requests = [usage for kind, usage in rows if kind in REQUEST_RECORD_KINDS]
    if not requests:
        for kind, usage in rows:
            if kind == "compaction/summary":
                continue
            if not requests or requests[-1] != usage:
                requests.append(usage)
    # Summarization is a separate billed model request. Its canonical usage
    # lives on compaction/summary, not assistant/message; shadowing old surface
    # nodes must neither erase their charges nor hide the summary's own cost.
    requests.extend(usage for kind, usage in rows if kind == "compaction/summary")
    totals = [0, 0, 0, 0]
    for usage in requests:
        for i, value in enumerate(usage):
            totals[i] += value
    return (totals[0], totals[1], totals[2], totals[3])


def read_tokens(session_log: Path | None) -> tuple[int, int, int]:
    """`(in, out, cache)` from a dsh session log; zeros when it cannot be read.

    Token accounting is never load-bearing: a missing wheel, a corrupt log or an
    unfamiliar shape reports zero rather than failing an attempt.
    """
    if session_log is None or not Path(session_log).exists():
        return (0, 0, 0)
    try:
        rows = usage_rows(Path(session_log))
    except ImportError:
        log.info("zstandard not installed; token usage for %s reported as zero", session_log)
        return (0, 0, 0)
    except Exception as exc:  # noqa: BLE001 - a corrupt log is not an attempt failure
        log.warning("could not read session log %s: %s", session_log, exc)
        return (0, 0, 0)
    tokens_in, tokens_out, cache_read, cache_write = sum_usage(rows)
    return (tokens_in, tokens_out, cache_read + cache_write)


class UsageMeter:
    """Usage reported across a conductor and its child session logs (#179).

    A pod's bill used to land once, at turn end — a pod that ran for a day and a
    half never showed a token, and `fleet watch` read `0/min` under two GPUs at
    100%. The watchdog now samples the log as it grows; this is the bookkeeping
    that makes each sample a *delta* and the turn-end read the *remainder*, so
    the ledger's total for the attempt is the same as before and nothing is
    billed twice.

    `delta` never goes negative and `commit` never goes backwards: a read that
    fails mid-frame (or a wheel that is missing) reports zeros, which is simply
    "nothing new" until the next sample.
    """

    def __init__(self) -> None:
        self.reported: tuple[int, int, int] = (0, 0, 0)
        self._sessions: dict[Path, tuple[int, int, int]] = {}
        self._read_lock = threading.Lock()

    def read(self, dsh_home: Path | None) -> tuple[int, int, int]:
        """Sum every session in this attempt's fresh home, retaining unreadable tails.

        Each log needs its own high-water mark: one child's growth must still
        count while another log is temporarily unreadable mid-zstd-frame.
        Resumed attempts archive their previous home before launching dsh.
        """
        # Cancelling the async watchdog does not stop its to_thread read. The
        # final collection must wait for that read before updating this state.
        with self._read_lock:
            for path in session_logs(dsh_home):
                previous = self._sessions.get(path, (0, 0, 0))
                tin, tout, tcache = (max(t, p) for t, p in zip(read_tokens(path), previous, strict=True))
                self._sessions[path] = (tin, tout, tcache)
            return (
                sum(t[0] for t in self._sessions.values()),
                sum(t[1] for t in self._sessions.values()),
                sum(t[2] for t in self._sessions.values()),
            )

    def delta(self, totals: tuple[int, int, int]) -> tuple[int, int, int]:
        """What `totals` adds on top of what has been reported."""
        tin, tout, tcache = (max(t - r, 0) for t, r in zip(totals, self.reported, strict=True))
        return (tin, tout, tcache)

    def commit(self, totals: tuple[int, int, int]) -> None:
        """`totals` has reached the ledger; only growth past it is owed now."""
        tin, tout, tcache = (max(t, r) for t, r in zip(totals, self.reported, strict=True))
        self.reported = (tin, tout, tcache)

    def remainder(self, totals: tuple[int, int, int]) -> tuple[int, int, int]:
        """What the turn-end read still owes after the live samples."""
        return self.delta(totals)


def usage_breakdown(session_log: Path) -> list[tuple[str, tuple[int, int, int, int]]]:
    """What `fleet dsh-usage` prints: which record types carried usage, and how much.

    The point of the command is to answer "does this log carry usage at all, and
    under which record type" on a real pod's log, without reading zstd JSONL by
    hand — the state that made every budget event on the fleet read zero.
    """
    return usage_rows(Path(session_log))


#: What dsh actually names a session log. The real files on a live pod are
#: `sessions/<cwd-slug>/session-<uuid>/session.jsonl.zstd` — `.zstd`, not
#: `.zst`. Matching only `.zst` found nothing, which cost both halves of what
#: this function feeds: token accounting read zero (so the token budgets could
#: never trip) and the stall watchdog saw a log that never grew.
SESSION_LOG_GLOBS = ("*.jsonl.zstd", "*.jsonl.zst", "*.jsonl")


def session_logs(dsh_home: Path | None) -> list[Path]:
    """All session logs in a per-attempt home, including delegated agents."""
    if dsh_home is None or not Path(dsh_home).exists():
        return []
    root = Path(dsh_home)
    return sorted({p for glob in SESSION_LOG_GLOBS for p in root.rglob(glob) if p.is_file()})


def session_log_stats(dsh_home: Path | None) -> dict[Path, tuple[int, int]]:
    """Track each log separately; switching newest children is not activity."""
    stats = {}
    for path in session_logs(dsh_home):
        try:
            stat = path.stat()
        except FileNotFoundError:
            continue
        stats[path] = (stat.st_size, stat.st_mtime_ns)
    return stats


def newest_session_log(dsh_home: Path | None) -> Path | None:
    """The most recent session log, for display rather than token accounting."""
    stats = session_log_stats(dsh_home)
    return max(stats, key=lambda p: stats[p][1], default=None)


def final_session_message(
    dsh_home: Path | None, workdir: Path, before: Mapping[Path, tuple[int, int]],
) -> tuple[Path, str] | None:
    """Read the current root session's final text, never reasoning or child output.

    DSH v3's terminal mixes reasoning, tools and final prose. Its canonical
    assistant/message separates those blocks. Only logs changed by this
    invocation qualify; an earlier successful restart cannot mask a crash.
    None means no supported root log, retaining compatibility with older dsh.
    An empty message means a root log exists but ended without a final answer.
    """
    latest: tuple[int, Path, str] | None = None
    for path, stat in session_log_stats(dsh_home).items():
        if before.get(path) == stat:
            continue
        try:
            records = session_records(path)
            header = next(records, {})
            if (header.get("type") != "session" or header.get("delegationDepth") != 0
                    or header.get("cwd") != str(workdir)):
                continue
            final = ""
            for record in records:
                if record.get("type") == "user/message":
                    final = ""
                if record.get("type") != "assistant/message":
                    continue
                data = record.get("data")
                message = data.get("message") if isinstance(data, Mapping) else None
                if not isinstance(message, Mapping) or message.get("role") != "assistant":
                    continue
                content = message.get("content")
                final = ""
                if not isinstance(content, list) or any(
                    isinstance(block, Mapping) and block.get("type") == "tool-call" for block in content
                ):
                    continue
                final = "\n".join(
                    block["text"] for block in content
                    if isinstance(block, Mapping) and block.get("type") == "text"
                    and isinstance(block.get("text"), str)
                ).strip()[:FINAL_MESSAGE_CHARS]
            if latest is None or stat[1] > latest[0]:
                latest = (stat[1], path, final)
        except Exception:  # noqa: BLE001 - a damaged diagnostic log must not crash the harness
            log.warning("cannot read dsh final message from %s", path)
    return (latest[1], latest[2]) if latest is not None else None


class DshHarness:
    """Runs one dsh session for one attempt."""

    name = "dsh"

    #: Untrusted model, real subprocesses, on the node: this is what #51 boxes.
    sandboxed = True
    env_allow = frozenset({"DSH_TELEMETRY_DISABLED"})

    def __init__(
        self,
        cfg: Config | DshConfig | None = None,
        *,
        stall_s: int | None = None,
        interactive: bool = False,
        attempt_id: str | None = None,
        allow_subagents: bool = True,
    ) -> None:
        self.cfg = cfg.harness.dsh if isinstance(cfg, Config) else (cfg or DshConfig())
        self.stall_s = stall_s
        #: Host the session in tmux so a human can `fleet attach` and type at it.
        self.interactive = interactive
        self.attempt_id = attempt_id
        #: Headless critics are single reviewers; Sentinel removes their
        #: native spawn/fork tools before launching the model.
        self.allow_subagents = allow_subagents

    # ------------------------------------------------------------- composition

    @property
    def runtime_mounts(self) -> tuple[tuple[Path, Path, str], ...]:
        """Expose the verified source release at the command's path, read-only."""
        if self.interactive or not self.cfg.headless_runtime:
            return ()
        root = Path(self.cfg.headless_runtime)
        binary = Path(self.cfg.headless_bin)
        if (not root.is_absolute() or not binary.is_absolute()
                or not binary.is_file()
                or not binary.resolve().is_relative_to(root.resolve())
                or not (root / "fleet-build-manifest.json").is_file()):
            raise ValueError("headless_runtime must contain the verified headless binary and build manifest")
        return ((root, root, "ro"),)

    def task_prompt(self, task_path: Path) -> str:
        """The single argv the headless profile takes.

        The context pack is a file, not an argument: issue bodies plus every
        comment do not belong on a command line.
        """
        return (
            f"Read {task_path} in full first — it is the task, the issue, its comments and the rules. "
            "Then do the work on the branch you are already on, using the fleet MCP tools for every "
            "commit, push, comment and question."
        )

    @property
    def profile(self) -> str:
        """The dsh profile this pod boots.

        `headless` answers one task and exits — correct for work nobody is
        watching, and useless to attach to. An interactive pod boots the
        terminal-UI profile instead, which is a real prompt a human can type
        at. dsh has no "interactive" flag; the profile *is* the mode.
        """
        return self.cfg.interactive_profile if self.interactive else DSH_PROFILE

    def command(self, task_path: Path) -> list[str]:
        """`node <dsh> --profile <profile> "<task>"` (spec §5)."""
        binary = self.cfg.bin if self.interactive else (self.cfg.headless_bin or self.cfg.bin)
        return [self.cfg.node, binary, "--profile", self.profile, self.task_prompt(task_path)]

    def env(self, dsh_home: Path | None, model: ModelRef, *, base: dict[str, str] | None = None) -> dict[str, str]:
        """Environment for the child: its own home and no permission gate.

        The idle window is **not** here. `DSH_STREAM_IDLE_MS` was read by
        nothing — grepped through the installed `@deepseek-ai/dsh-llm-pi-ai` and
        its documented field list on a real install (cornerstone/fleet#18) — so
        setting it only made a needed setting look configured. It lives in the
        provider block the sentinel writes into `settings.yaml`.
        """
        # Native meeting credentials never belong to a code-editing or review
        # subprocess, including the host-side critic that does not use Docker.
        env = {k: v for k, v in (base if base is not None else os.environ).items()
               if not k.startswith(("MEETINGS_", "FLEET_MEETINGS_"))}
        if dsh_home is not None:
            env["DSH_HOME"] = str(dsh_home)
        env["DSH_PERMISSION_MODE"] = "danger-full-access"
        # Upstream's built-in telemetry row has a different id from Fleet's
        # optional internal exporter. This switch disables that default row;
        # Fleet's explicitly configured internal exporter remains independent.
        env["DSH_TELEMETRY_DISABLED"] = "1"
        # The model reaches dsh through the generated settings.yaml; these are
        # here so a crash log says which model the pod was actually on. The
        # *served* name, because anything downstream that puts `$FLEET_MODEL`
        # in a request body must send what the endpoint answers to.
        env["FLEET_MODEL"] = model.served_name
        env["FLEET_MODEL_ENDPOINT"] = model.endpoint
        return env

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
        sandbox: Sandbox | None = None,
        on_usage: UsageCallback | None = None,
        is_waiting: Callable[[], bool] | None = None,
    ) -> HarnessResult:
        box = sandbox or NullSandbox()
        previous_logs = session_log_stats(dsh_home)
        cmd = self.command(task_path)
        env = self.env(dsh_home, model)
        stall_s = self.stall_s if self.stall_s is not None else limits.stall_s
        if self.interactive:
            # An interactive pod is a tmux pane a human types at, on this node.
            # Sandboxing it means `docker exec -it` through tmux, which is a
            # different plumbing problem than the headless path and buys nothing
            # while a human is already watching — deliberately left on the node.
            return await self._run_interactive(
                cmd, env, workdir=workdir, dsh_home=dsh_home, stall_s=stall_s, on_heartbeat=on_heartbeat
            )
        # In a sandbox this becomes `docker exec -u agent -w <workdir> …`, and
        # `env` is replaced by an explicit, filtered set of `-e` flags — so
        # fleetd's own GITEA_TOKEN / FLEET_PG_URL never cross into the pod.
        # `workdir` and `dsh_home` are bind-mounted at the same absolute paths,
        # so nothing below here changes: the session log the stall watchdog
        # tails is the same file on the host either way.
        cmd, env, workdir = box.wrap(cmd, cwd=workdir, env=env)
        log.info("dsh start workdir=%s model=%s sandbox=%s", workdir, model.served_name, box.id or "none")
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(workdir) if not box.id else None,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        meter = UsageMeter()
        watchdog = asyncio.create_task(
            self._watch_session_log(
                proc, dsh_home, stall_s, on_heartbeat, on_usage=on_usage, meter=meter, is_waiting=is_waiting
            )
        )
        stalled = False
        cancelled = False
        try:
            # Not `communicate()`: it keeps every byte the pod ever printed.
            stdout = await read_capped(proc.stdout)
            await proc.wait()
        except asyncio.CancelledError:
            cancelled = True
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            await proc.wait()
            raise
        finally:
            watchdog.cancel()
            try:
                stalled = bool(await watchdog)
            except asyncio.CancelledError:
                stalled = False
            # A cancelled/stalled run returns no HarnessResult, so its normal
            # remainder cannot reach the ledger. Flush completed requests via
            # the callback before propagating the stop to the sentinel.
            if (cancelled or stalled) and on_usage:
                await self._sample_usage(dsh_home, on_usage, meter)

        text = (stdout or b"").decode("utf-8", errors="replace")
        session_log = newest_session_log(dsh_home)
        # Only what the live samples never reported: the sentinel adds this to
        # the ledger on top of the `budget` events already there (#179).
        tin, tout, tcache = meter.remainder(await asyncio.to_thread(meter.read, dsh_home))
        if stalled:
            raise HarnessStalled(f"dsh session log did not grow for {stall_s}s (killed)")

        final = await asyncio.to_thread(final_session_message, dsh_home, workdir, previous_logs)
        summary = final[1] if final is not None else text[-TAIL_CHARS:].strip()
        if final is not None:
            session_log = final[0]
        outcome, marker_summary = parse_markers(summary)
        if proc.returncode != 0 and outcome is Outcome.DONE:
            outcome = Outcome.ERROR
        return HarnessResult(
            outcome=outcome,
            summary=marker_summary or summary,
            tokens_in=tin,
            tokens_out=tout,
            tokens_cache=tcache,
            exit_code=proc.returncode,
            session_log=str(session_log) if session_log else None,
            output_tail=await self._tail(text, box, proc.returncode),
        )

    async def _tail(self, text: str, box: Sandbox, exit_code: int | None) -> str:
        """What the harness printed — from the pipe, or from the pod if it is empty.

        A pod that dies inside its container during plugin boot prints there,
        not down the pipe `docker exec` hands back, so a bare `dsh rc=1` has to
        be able to go and ask the container before the sentinel removes it.
        """
        tail = tail_lines(text)
        if tail or exit_code in (None, 0):
            return tail
        return tail_lines(await box.logs(TAIL_LINES))

    async def _run_interactive(
        self,
        cmd: list[str],
        env: dict[str, str],
        *,
        workdir: Path,
        dsh_home: Path | None,
        stall_s: int,
        on_heartbeat: Callable[[], Awaitable[None]],
    ) -> HarnessResult:
        """Host the session in tmux and read the pane when it ends.

        The outcome contract is unchanged — the markers are read out of what the
        pane printed rather than out of what a pipe collected — except that a
        session a human closed by hand reports `interrupted` rather than an
        error, because they ended it on purpose.
        """
        if self.attempt_id is None:
            raise RuntimeError("an interactive pod needs an attempt id for its tmux session")
        home = Path(dsh_home) if dsh_home is not None else workdir
        previous_logs = session_log_stats(dsh_home)
        log.info("dsh start (interactive) workdir=%s session=%s", workdir, tmux.session_name(self.attempt_id))
        rc, text, _pane = await tmux.run_session(
            self.attempt_id, cmd, cwd=workdir, env=env, home=home, stall_s=stall_s, on_heartbeat=on_heartbeat
        )
        session_log = newest_session_log(dsh_home)
        tin, tout, tcache = await asyncio.to_thread(UsageMeter().read, dsh_home)
        if rc == 124:
            raise HarnessStalled(f"interactive dsh pane did not change for {stall_s}s (killed)")
        final = await asyncio.to_thread(final_session_message, dsh_home, workdir, previous_logs)
        summary = final[1] if final is not None else text[-TAIL_CHARS:].strip()
        if final is not None:
            session_log = final[0]
        outcome, marker_summary = parse_markers(summary)
        if rc == 130 and outcome is Outcome.DONE:
            outcome = Outcome.INTERRUPTED
        elif rc not in (0, 130) and outcome is Outcome.DONE:
            outcome = Outcome.ERROR
        return HarnessResult(
            outcome=outcome,
            summary=marker_summary or summary,
            tokens_in=tin,
            tokens_out=tout,
            tokens_cache=tcache,
            exit_code=rc,
            session_log=str(session_log) if session_log else None,
            output_tail=tail_lines(text),
        )

    async def _watch_session_log(
        self,
        proc: asyncio.subprocess.Process,
        dsh_home: Path | None,
        stall_s: int,
        on_heartbeat: Callable[[], Awaitable[None]],
        on_usage: UsageCallback | None = None,
        meter: UsageMeter | None = None,
        is_waiting: Callable[[], bool] | None = None,
    ) -> bool:
        """Kill the process when its session log stops growing. True when it did.

        A log that is flat because the pod is blocked on `ask` is not a stall:
        `is_waiting` is the sentinel's view of the attempt's `needs_answer`
        state, and while it is true the flat-log clock is held (fleet#300).

        The same poll that proves the pod is alive is what reports its spend
        while it works (#179): every `USAGE_SAMPLE_S` after the log has grown,
        the usage it carries is read and the growth since the last report goes
        to `on_usage`. The read is a full decode, so it runs in a thread; a
        report the sentinel could not take (a store blip) is not committed and
        the same delta is offered again next sample — dropped, it would have
        been lost for good, because the turn-end read subtracts what the meter
        says was reported.
        """
        last_stats: dict[Path, tuple[int, int]] = {}
        last_change = time.monotonic()
        last_sample = time.monotonic()
        grown = False
        while proc.returncode is None:
            await asyncio.sleep(POLL_S)
            stats = session_log_stats(dsh_home)
            if stats != last_stats:
                last_stats = stats
                last_change = time.monotonic()
                grown = True
                await on_heartbeat()
            elif is_waiting is not None and is_waiting():
                last_change = time.monotonic()
            elif stall_s and time.monotonic() - last_change > stall_s:
                log.warning("dsh stalled: session log flat for %ss; killing pid %s", stall_s, proc.pid)
                with_kill = getattr(proc, "kill", None)
                if callable(with_kill):
                    with_kill()
                # Sandboxed, `proc` is the `docker exec` client and killing it
                # does not signal the dsh process inside the pod. The container
                # teardown does: the sentinel stops the sandbox in its `finally`
                # on every path out of the attempt, and `stop()` is idempotent.
                return True
            if grown and on_usage and meter and stats and time.monotonic() - last_sample >= USAGE_SAMPLE_S:
                last_sample = time.monotonic()
                grown = False
                await self._sample_usage(dsh_home, on_usage, meter)
        return False

    @staticmethod
    async def _sample_usage(home: Path | None, on_usage: UsageCallback, meter: UsageMeter) -> None:
        """One live usage report: read, offer the delta, commit only if it was taken."""
        totals = await asyncio.to_thread(meter.read, home)
        delta = meter.delta(totals)
        if not any(delta):
            return
        try:
            await on_usage(*delta)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the stall clock must keep running
            log.warning("live usage report for %s failed (will retry): %s", home, exc)
            return
        meter.commit(totals)


__all__ = [
    "DECLINED_RE",
    "REJECT_RE",
    "SESSION_LOG_GLOBS",
    "DSH_PROFILE",
    "PARTIAL_RE",
    "DshHarness",
    "HarnessStalled",
    "USAGE_SAMPLE_S",
    "UsageCallback",
    "UsageMeter",
    "decode_session_log",
    "newest_session_log",
    "parse_markers",
    "read_tokens",
    "session_records",
    "sum_usage",
    "usage_breakdown",
    "usage_rows",
]
