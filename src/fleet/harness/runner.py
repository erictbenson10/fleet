"""The `runner` harness: a pod with no agent in it (#222).

Every other harness drives a *model* through a task and cannot say in advance
what it will do. This one executes declared entrypoints — `python -m <entry>
--subject <ref> --out <dir>` — in the attempt's checkout, one per `entry`
stage, and treats their exit codes as the answer. There is no tool loop, no
prompt, no MCP surface: the extraction code lives in the consumer's repo
(corner's `ingest.lib.plan_extract`), and fleet is the executor and the ledger.

What fleet is providing, and what the entrypoint would otherwise have to
arrange for itself:

* a checkout of the configured repo at the deployment the lease pinned, made
  by the sentinel exactly as it is for an agent pod;
* a model endpoint chosen by admission, under the GPU lease — which is the
  whole reason a Sunday batch of 200 documents belongs here and not in a
  Dagster asset calling vLLM directly;
* heartbeats, wall/stall budgets, cancellation and the attempt ledger.

The entrypoint learns all of that through the environment (`MODEL_ENDPOINT`,
`MODEL_NAME`, `EFFORT`, `FLEET_RUN_ID`, `FLEET_STAGE`), never through a config
file it would have to find from inside a sandbox.

**The unit of model work inside a stage is a page, not the subject** (the operator,
corner #1702). A plan set runs to 248 pages and fits in no context window, so
an `extract` entrypoint loops its own pages and makes many short calls; fleet
reserves KV for `FLEET_PAGE_CONCURRENCY` of them at `FLEET_PAGE_CTX` tokens
each and tells the entrypoint both numbers. Fleet running each page as its own
leased unit — fan-out *inside* a stage — is slice 2; nothing here assumes one
model call per subject, which is what that will need.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fleet.gates import FACTS_NAME
from fleet.harness.base import HarnessResult
from fleet.model import Limits, ModelRef, Outcome
from fleet.sandbox import ENV_DENY_SUBSTRINGS, NullSandbox, Sandbox

log = logging.getLogger("fleet.harness.runner")

#: How much of a failed entrypoint's stderr becomes the attempt's reason. Short
#: enough to read in `fleet status`; the whole stream is in the attempt log.
REASON_TAIL_CHARS = 400
#: How much of the combined output the result carries back for the failure
#: event. Same job as dsh's `output_tail`: when a process dies before it says
#: anything useful, this is the only account of it there is.
OUTPUT_TAIL_CHARS = 4000
#: The directory, inside the attempt's workspace, that the entrypoints write
#: into and the `deliver` stage records on the run.
#:
#: Inside the workspace on purpose, and this is the one place the choice
#: matters: a sandboxed pod sees exactly two bind mounts, the workspace and the
#: dsh home, so an artifact directory anywhere else does not exist from where
#: the entrypoint runs. Living in the checkout also means the artifact is
#: retained and pruned by the workspace rules already in `prune_workspaces` —
#: nothing new to sweep. It is never committed (an extract attempt is read-only
#: and opens no PR), and the dotted name keeps it clear of any `artifacts/` a
#: consumer repo builds into.
ARTIFACTS_DIRNAME = ".fleet-artifacts"
#: Interval between heartbeats while an entrypoint runs. The sentinel's stall
#: watchdog measures silence, and a render of a 200-page plan set legitimately
#: says nothing for minutes.
HEARTBEAT_S = 5.0


#: Where a host-side fetched subject lands inside the artifact directory.
SUBJECT_DIRNAME = "subject"

#: The file the entrypoint writes the model usage it actually spent (#305). fleet
#: cannot see the vLLM calls the entrypoint makes, so this is the one channel
#: from the pod back to the ledger: the entrypoint sums its own spend and writes
#: it here, and the runner reads it out and bills it to the attempt.
USAGE_NAME = "usage.json"


class SubjectFetchError(RuntimeError):
    """The subject's `uri` could not be fetched, or its bytes are not the subject."""


def artifacts_dir(workdir: Path) -> Path:
    """`<workspace>/.fleet-artifacts` — one artifact directory per attempt."""
    return Path(workdir) / ARTIFACTS_DIRNAME


#: The token fields an entrypoint's `usage.json` may carry. fleet does not
#: re-derive the numbers — it only reads them back — so it accepts the flat total
#: fleet names and the raw vLLM/OpenAI usage object an entrypoint accumulated
#: (corner writes whichever; the reader must not be the thing that breaks).
_USAGE_IN_KEYS = ("tokens_in", "input_tokens", "prompt_tokens", "inputTokens")
_USAGE_OUT_KEYS = ("tokens_out", "output_tokens", "completion_tokens", "outputTokens")
_USAGE_CACHE_KEYS = (
    "tokens_cache",
    "cached_tokens",
    "cache_read_tokens",
    "cache_read_input_tokens",
    "cacheReadTokens",
)
_USAGE_KEYS = _USAGE_IN_KEYS + _USAGE_OUT_KEYS + _USAGE_CACHE_KEYS


def _usage_int(source: Mapping[str, Any], keys: Sequence[str]) -> int:
    for key in keys:
        value = source.get(key)
        if isinstance(value, bool) or value is None:
            continue
        try:
            return int(value)
        except (TypeError, ValueError):
            continue
    return 0


def _usages(node: Any) -> Iterator[tuple[int, int, int]]:
    """Every `(in, out, cache)` a usage-bearing node carries, at any depth.

    Field names, not a path: an entrypoint may write the flat total, a raw vLLM
    usage object, or usage nested under a `usage` key, and the reader finds each
    by its token field rather than by where the writer put it.
    """
    if isinstance(node, Mapping):
        if any(key in node for key in _USAGE_KEYS):
            yield (
                _usage_int(node, _USAGE_IN_KEYS),
                _usage_int(node, _USAGE_OUT_KEYS),
                _usage_int(node, _USAGE_CACHE_KEYS),
            )
        for value in node.values():
            yield from _usages(value)
    elif isinstance(node, list):
        for value in node:
            yield from _usages(value)


def read_usage(artifact_dir: Path) -> tuple[int, int, int]:
    """`(tokens_in, tokens_out, tokens_cache)` the entrypoint wrote to `usage.json`.

    The runner pod makes the vLLM calls fleet cannot see, so the entrypoint sums
    its own spend into `<artifact>/usage.json` and this reads it back to bill to
    the attempt (#305). It is lenient on shape — a flat total, a raw vLLM/OpenAI
    usage object, one object per page, or usage nested under `usage` — because
    the writer is corner's code, not fleet's. Missing, empty or corrupt reads as
    zero: token accounting is telemetry, never an attempt failure.
    """
    path = Path(artifact_dir) / USAGE_NAME
    if not path.is_file():
        return (0, 0, 0)
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return (0, 0, 0)
    tin = tout = tcache = 0
    for usage in _usages(parsed):
        tin += usage[0]
        tout += usage[1]
        tcache += usage[2]
    return (tin, tout, tcache)


#: Environment names whose values never appear in a log, on top of the
#: sandbox's own credential rule: `FLEET_MODEL_API_KEY` is on the pod
#: allowlist by name and still a secret.
_REDACT_NAME_MARKERS = (*ENV_DENY_SUBSTRINGS, "KEY")


def redact_argv(cmd: Sequence[str]) -> list[str]:
    """The command line with every credential-shaped `--env K=V` value blanked.

    `docker exec --env K=V …` puts the pod's whole environment on the argv,
    and the argv is the first line of `runner.log` — which the submitter can
    read. Values of names matching the credential markers become `***`;
    everything else is left exactly as it was, so the line stays reproducible.
    """
    out: list[str] = []
    previous = ""
    for arg in cmd:
        name, sep, _value = arg.partition("=")
        if previous == "--env" and sep and any(marker in name.upper() for marker in _REDACT_NAME_MARKERS):
            out.append(f"{name}=***")
        else:
            out.append(arg)
        previous = arg
    return out


@dataclass
class EntryStage:
    """One `entry` stage, resolved: what to run and how to run it."""

    id: str
    entry: str
    #: How many times this entry may be re-run inside one attempt before the
    #: attempt fails. From the stage's `attempts:`; 1 means "run it once".
    attempts: int = 1
    effort: str | None = None


@dataclass
class StageOutcome:
    stage: str
    exit_code: int
    tries: int
    detail: str = ""


class RunnerHarness:
    """Executes a workflow's `entry` stages in one attempt, in order.

    **One attempt runs the whole chain.** `render` and `extract` are separate
    stages in the workflow file because they are separate *steps* — different
    entrypoints, different costs, and only one of them wants a model — but they
    share one lease and one checkout here. Giving each stage its own leased
    attempt would need a `stage` column on `fleet.attempts` and a re-admission
    between steps; it buys per-stage retry accounting we do not yet have a use
    for, and it is written up as such in `docs/DECISIONS.md` (2026-09-09).
    A stage's own `attempts:` is honoured as a retry of that entry, in place.
    """

    name = "runner"

    #: Every variable this harness passes to an entrypoint, and the reason this
    #: tuple exists: a runner pod's *entire* contract with fleet is its
    #: environment, and the sandbox drops everything not on an allowlist. Until
    #: this was declared, ten of these eleven were silently removed on the way
    #: into the pod and the entrypoint saw no model endpoint, no subject URI and
    #: no page budget — with `sandbox.mode: none` (dev, tests) working perfectly
    #: and only the deployed node failing. `env_for` builds exactly these names,
    #: and a test asserts the two lists agree.
    env_allow = (
        "MODEL_ENDPOINT",
        "MODEL_NAME",
        "EFFORT",
        "FLEET_RUN_ID",
        "FLEET_STAGE",
        "FLEET_SUBJECT_REF",
        "FLEET_SUBJECT_URI",
        "FLEET_SUBJECT_FILE",
        "FLEET_SUBJECT_SOURCE",
        "FLEET_ATTEMPT_ID",
        "FLEET_PAGE_CONCURRENCY",
        # `FLEET_PAGE_CTX`, not `..._CTX_TOKENS`: the sandbox refuses any name
        # containing TOKEN, SECRET, PASSWORD, PG_URL, API_KEY or CREDENTIAL
        # *after* the allowlist, as a second lock on the same door. A token
        # **count** is not a credential, but the right answer is not to exempt a
        # non-secret from the credential rule — it is not to name it like one.
        # The value is still a number of tokens; the variable just does not say
        # the word. Caught by a test, not by the deployed node.
        "FLEET_PAGE_CTX",
    )

    #: The entrypoint is arbitrary code from the consumer's repo running against
    #: a model endpoint. It belongs in a pod for exactly the reason an agent
    #: harness does.
    sandboxed = True

    def __init__(
        self,
        stages: Sequence[EntryStage],
        *,
        subject: dict[str, Any] | None = None,
        run_id: str = "",
        attempt_id: str = "",
        python: str = "python3",
        bin: str = "",
        env: dict[str, str] | None = None,
        default_effort: str | None = None,
        page_concurrency: int = 1,
        page_ctx_tokens: int = 0,
    ) -> None:
        self.stages = list(stages)
        self.subject = dict(subject or {})
        self.run_id = run_id
        self.attempt_id = attempt_id
        self.python = python
        self.bin = bin
        self.extra_env = dict(env or {})
        self.default_effort = default_effort
        #: How many model calls the entrypoint may have in flight at once, and
        #: how big fleet assumed each one is. An extract stage's unit of model
        #: work is a page, never the document (the operator, corner #1702): a 248-page
        #: plan set fits in no window and is sent as many short calls. Admission
        #: reserved KV for exactly `page_concurrency x page_ctx_tokens`, so
        #: these are the entrypoint's budget, not a hint.
        self.page_concurrency = max(1, int(page_concurrency))
        self.page_ctx_tokens = int(page_ctx_tokens)
        #: Set by `run`, read by the loop's `deliver` stage.
        self.artifacts: Path | None = None
        self.outcomes: list[StageOutcome] = []
        #: Set by `fetch_subject` when the subject's `uri` was fetched host-side
        #: (corner #1745): the pod reads the document from here, and never
        #: talks to the object store itself.
        self.subject_file: Path | None = None

    # ------------------------------------------------------------------ public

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
        #: Accepted, not streamed: the runner has no live polling point (it waits
        #: on subprocesses), so it reads the entrypoint's `usage.json` once, at
        #: the end of the attempt, and bills it on the result (#305). Per-page
        #: live sampling is slice 2 (the `score` stage), not this path.
        on_usage: Callable[[int, int, int], Awaitable[None]] | None = None,
    ) -> HarnessResult:
        box = sandbox or NullSandbox()
        out_dir = artifacts_dir(workdir)
        out_dir.mkdir(parents=True, exist_ok=True)
        self.artifacts = out_dir
        log_path = out_dir / "runner.log"
        tail_parts: list[str] = []

        try:
            await self.fetch_subject(out_dir)
            # fleetd made `out_dir` (and the fetched subject) as root; the pod
            # writes into it as `agent`. `handover` re-chowns the mounts —
            # without it the first `mkdir pages/` inside the pod is EACCES,
            # which reads as an entrypoint failure and consumes an attempt for
            # a provisioning bug (run 00a2, 2026-09-10).
            handover = getattr(box, "handover", None)  # not on the Sandbox protocol; both real ones have it
            if handover is not None:
                await handover()
        except SubjectFetchError as exc:
            # The pod never sees the object store, so this is fleet's failure
            # to state, not the entrypoint's: a wrong digest or an unreachable
            # URL parks the run with the reason in plain sight.
            log_path.write_text(f"subject fetch failed: {exc}\n", encoding="utf-8")
            return HarnessResult(
                outcome=Outcome.ERROR,
                summary=f"subject fetch failed: {exc}"[:500],
                exit_code=1,
                session_log=str(log_path),
                output_tail=f"subject fetch failed: {exc}"[-OUTPUT_TAIL_CHARS:],
            )

        for stage in self.stages:
            await on_heartbeat()
            outcome = await self._run_stage(stage, workdir, out_dir, model, log_path, on_heartbeat, box)
            self.outcomes.append(outcome)
            tail_parts.append(f"[{stage.id}] rc={outcome.exit_code}\n{outcome.detail}")
            if outcome.exit_code != 0:
                return HarnessResult(
                    outcome=Outcome.ERROR,
                    summary=f"{stage.id} ({stage.entry}) exited {outcome.exit_code}",
                    exit_code=outcome.exit_code,
                    session_log=str(log_path),
                    **self._usage(out_dir),
                    output_tail="\n".join(tail_parts)[-OUTPUT_TAIL_CHARS:],
                )

        await on_heartbeat()
        # The pod has had a chance to report its model spend by now, whatever the
        # verdict: even a run that fails its gate or writes no facts already made
        # the vLLM calls that cost the attempt its tokens (#305).
        usage = self._usage(out_dir)
        # Exit 0 from every stage is necessary and not sufficient: the artifact
        # is the deliverable, and an entrypoint that returns 0 having written
        # nothing has produced a run the submitter would poll forever.
        if not (out_dir / FACTS_NAME).exists():
            return HarnessResult(
                outcome=Outcome.ERROR,
                summary=f"every stage exited 0 but no {FACTS_NAME} was written to {out_dir}",
                exit_code=0,
                session_log=str(log_path),
                **usage,
                output_tail="\n".join(tail_parts)[-OUTPUT_TAIL_CHARS:],
            )
        return HarnessResult(
            outcome=Outcome.DONE,
            summary=f"{len(self.stages)} stages, artifact at {out_dir}",
            exit_code=0,
            session_log=str(log_path),
            **usage,
            output_tail="\n".join(tail_parts)[-OUTPUT_TAIL_CHARS:],
        )

    def _usage(self, out_dir: Path) -> dict[str, int]:
        """The entrypoint's reported spend, ready to spread into a `HarnessResult`."""
        tokens_in, tokens_out, tokens_cache = read_usage(out_dir)
        return {"tokens_in": tokens_in, "tokens_out": tokens_out, "tokens_cache": tokens_cache}

    # --------------------------------------------------------------- internals

    async def fetch_subject(self, out_dir: Path, *, timeout_s: float = 600.0) -> Path | None:
        """Bring the subject's bytes into the workspace, host-side (corner #1745).

        A pod cannot reach the object store — `sandbox.egress.private_cidrs`
        drops the lab, and that rule is the point of the sandbox, not an
        oversight. So when the submitter names the document by an `http(s)`
        `uri` (a presigned URL, no credential in the pod), fleetd fetches it
        from the node, verifies the bytes against the subject's `sha256:` ref,
        and drops the file at `<artifacts>/subject/<digest>` where the pod's
        bind mount already reaches. The entrypoint learns the path through
        `FLEET_SUBJECT_FILE`. A subject with no `http(s)` uri is left to the
        entrypoint (dev, `--file`, or a caller with its own credentials).
        """
        uri = str(self.subject.get("uri") or "")
        if not uri.startswith(("http://", "https://")):
            return None
        ref = str(self.subject.get("ref") or "")
        digest = ref.split(":", 1)[1] if ref.startswith("sha256:") else ""
        target_dir = out_dir / SUBJECT_DIRNAME
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / (digest or "subject")
        if digest and target.is_file() and not target.is_symlink():
            # A retry may outlive its presigned URL. Keep and verify the fetched
            # input when shelving its runtime; never overwrite valid input first.
            def cached_digest() -> str:
                with target.open("rb") as fh:
                    return hashlib.file_digest(fh, "sha256").hexdigest()

            if await asyncio.to_thread(cached_digest) == digest:
                self.subject_file = target
                return target
        try:
            import httpx

            async with httpx.AsyncClient(follow_redirects=True, timeout=timeout_s) as client:
                async with client.stream("GET", uri) as response:
                    response.raise_for_status()
                    hasher = hashlib.sha256()
                    with target.open("wb") as fh:
                        async for chunk in response.aiter_bytes():
                            hasher.update(chunk)
                            fh.write(chunk)
        except Exception as exc:  # noqa: BLE001 — every failure here is one reason, stated
            with contextlib.suppress(OSError):
                target.unlink()
            raise SubjectFetchError(f"{type(exc).__name__}: {exc}"[:300]) from exc
        actual = hasher.hexdigest()
        if digest and actual != digest:
            with contextlib.suppress(OSError):
                target.unlink()
            raise SubjectFetchError(f"{uri.split('?', 1)[0]} resolved to sha256:{actual}, not {ref}")
        self.subject_file = target
        log.info("runner: subject %s fetched host-side to %s (%d bytes)", ref[:20], target, target.stat().st_size)
        return target

    def argv(self, stage: EntryStage, out_dir: Path) -> list[str]:
        """`python -m <entry> --subject <ref> --out <dir>`.

        `bin`, when configured, replaces the interpreter entirely — that is the
        hook for `uv run` or a repo's own wrapper script, which is how a real
        consumer's dependencies get onto the path.
        """
        head = [*self.bin.split(), "-m"] if self.bin else [self.python, "-m"]
        return [*head, stage.entry, "--subject", str(self.subject.get("ref") or ""), "--out", str(out_dir)]

    def env_for(self, stage: EntryStage, model: ModelRef) -> dict[str, str]:
        """What the entrypoint is told, and the only channel it is told through."""
        env = {
            **os.environ,
            **self.extra_env,
            # `served_name`, not `name`: `Qwen3.8-27B-FP8@a` is a fleet ledger
            # key and vLLM answers 404 to it. The same trap the probe and every
            # harness sit behind.
            "MODEL_ENDPOINT": model.endpoint or "",
            "MODEL_NAME": model.served_name or "",
            "EFFORT": str(stage.effort or self.default_effort or ""),
            "FLEET_RUN_ID": self.run_id,
            "FLEET_STAGE": stage.id,
            # Not in the #222 list, and needed anyway: an entrypoint that is
            # handed only `--subject sha256:…` has no way to find the object it
            # names. The URI is the submitter's own, from its own subject.
            "FLEET_SUBJECT_REF": str(self.subject.get("ref") or ""),
            "FLEET_SUBJECT_URI": str(self.subject.get("uri") or ""),
            "FLEET_SUBJECT_FILE": str(self.subject_file or ""),
            "FLEET_SUBJECT_SOURCE": str(self.subject.get("source") or ""),
            "FLEET_ATTEMPT_ID": self.attempt_id,
            "FLEET_PAGE_CONCURRENCY": str(self.page_concurrency),
            # A token count, deliberately not named `..._TOKENS` — see `env_allow`.
            "FLEET_PAGE_CTX": str(self.page_ctx_tokens),
        }
        return {k: v for k, v in env.items() if v is not None}

    async def _run_stage(
        self,
        stage: EntryStage,
        workdir: Path,
        out_dir: Path,
        model: ModelRef,
        log_path: Path,
        on_heartbeat: Callable[[], Awaitable[None]],
        box: Sandbox,
    ) -> StageOutcome:
        argv = self.argv(stage, out_dir)
        env = self.env_for(stage, model)
        last = StageOutcome(stage=stage.id, exit_code=1, tries=0, detail="never ran")
        for attempt_n in range(1, max(1, stage.attempts) + 1):
            log.info("runner: %s attempt %s/%s: %s", stage.id, attempt_n, stage.attempts, " ".join(argv))
            code, output = await self._exec(argv, workdir, env, log_path, stage, attempt_n, on_heartbeat, box)
            last = StageOutcome(stage=stage.id, exit_code=code, tries=attempt_n, detail=output[-REASON_TAIL_CHARS:])
            if code == 0:
                return last
        return last

    async def _exec(
        self,
        argv: list[str],
        workdir: Path,
        env: dict[str, str],
        log_path: Path,
        stage: EntryStage,
        attempt_n: int,
        on_heartbeat: Callable[[], Awaitable[None]],
        box: Sandbox,
    ) -> tuple[int, str]:
        """Run one entrypoint, streaming its output into the attempt log.

        stdout and stderr are merged deliberately. They interleave in the log in
        the order the process actually produced them, which is the only order
        that makes a traceback readable next to the progress line that preceded
        it — and there is no second consumer that needs them apart, because the
        stage's *result* is its exit code, not its stdout.
        """
        # In a pod this becomes `docker exec -u agent -w <workdir> …` with an
        # explicitly filtered environment, so fleetd's own GITEA_TOKEN and
        # FLEET_PG_URL never cross into it. The workspace is bind-mounted at the
        # same absolute path, which is what lets `--out` name a host path.
        cmd, env, workdir = box.wrap(argv, cwd=workdir, env=env)
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(workdir) if not box.id else None,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        collected: list[str] = []
        # The command line carries the pod's whole environment as `--env K=V`,
        # and this file is served to the submitter (`GET …/artifact/runner.log`):
        # a model API key must not ride along in it.
        header = f"\n=== {stage.id} try {attempt_n}: {' '.join(redact_argv(cmd))}\n"
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(header)

            async def pump() -> None:
                assert proc.stdout is not None
                async for raw in proc.stdout:
                    line = raw.decode("utf-8", errors="replace")
                    collected.append(line)
                    fh.write(line)
                    fh.flush()

            reader = asyncio.create_task(pump())
            try:
                while True:
                    # Heartbeat while we wait. Without this the sentinel's stall
                    # watchdog kills a legitimate 20-minute render, and the
                    # failure reads as a stalled pod rather than as a slow one.
                    try:
                        await asyncio.wait_for(asyncio.shield(reader), timeout=HEARTBEAT_S)
                        break
                    except TimeoutError:
                        await on_heartbeat()
            except asyncio.CancelledError:
                # The attempt was cancelled (drain, eject, lease loss). Take the
                # child with us: an orphaned entrypoint keeps a GPU sequence and
                # a checkout alive with nobody supervising either.
                reader.cancel()
                with contextlib.suppress(ProcessLookupError, OSError):
                    proc.kill()
                raise
            finally:
                code = await proc.wait()
                fh.write(f"=== {stage.id} rc={code}\n")
        return code, "".join(collected)


__all__ = [
    "ARTIFACTS_DIRNAME",
    "OUTPUT_TAIL_CHARS",
    "REASON_TAIL_CHARS",
    "USAGE_NAME",
    "EntryStage",
    "RunnerHarness",
    "StageOutcome",
    "artifacts_dir",
    "read_usage",
]
