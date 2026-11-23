"""The sentinel: the guard that wraps one attempt (spec §4).

The harness is disposable; the sentinel is what makes an attempt *accountable*.
It provisions the ground the harness stands on (workspace, context pack, a
per-attempt `DSH_HOME` built from the **lease's** model, never from a name in
config), holds the lease alive while the harness works, enforces the wall /
token / stall budgets, keeps writes out of the fenced paths, strips `closes #N`
before anything reaches the remote, and turns whatever happened into one
`SentinelResult` the reconcile loop can act on.

Two rules shape everything here:

* **The DB is the truth.** Every interesting moment is an event written before
  the sentinel moves on, so a `SIGKILL` at any line leaves a readable history.
* **Never consume an attempt on our own failure.** A clone that could not
  happen, a runner that crashed, a stall — those classify as `infra`/`harness`
  and retry the same `n`.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import inspect
import json
import logging
import os
import re
import shlex
import shutil
import socket
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from fleet.acceptance import PLAN_TOOL, render_plan
from fleet.config import Config
from fleet.failure import classify, fingerprint, looks_like_transport_failure, toolchain_failure_in
from fleet.fences import fence_hit, is_fenced
from fleet.findings import SOURCE_REVIEW as HOLD_SOURCE_REVIEW
from fleet.findings import render_section as render_findings
from fleet.harness.base import Harness, HarnessResult
from fleet.harness.dsh import DSH_PROFILE, newest_session_log
from fleet.lease import Lease
from fleet.model import (
    NON_CONSUMING_FAILURES,
    WORKSPACE_OWNING_STATES,
    Attempt,
    EventKind,
    FailureClass,
    Limits,
    ModelRef,
    Outcome,
    Route,
    Run,
    State,
)
from fleet.sandbox import NullSandbox, Sandbox, SandboxError
from fleet.sandbox import build as build_sandbox
from fleet.store import TTL_ANSWER_BY, Store
from fleet.uitest_report import (
    already_published,
    ensure_report,
    load_report,
    publish_report,
    report_path,
    suite_from_body,
)
from fleet.workflow import PodSpec, WorkflowBudget

log = logging.getLogger("fleet.sentinel")

#: §4.6, canonical. `fleet/mcp_tools/git_ops.py` imports this, so the tool surface
#: and the sentinel's pre-push rewrite cannot drift apart — they had, and the
#: weaker of the two was the one guarding the remote.
#:
#: Every form Gitea's own close keywords honour has to be here, because a form we
#: miss is an issue Gitea closes on merge behind fleet's back: the `-ing` verbs,
#: an optional colon (`Fixes: #12`), the cross-repo reference
#: (`closes owner/repo#12`), and the full issue URL.
#: Group 2 is the separator and group 3 the reference; both are preserved verbatim.
CLOSES_RE = re.compile(
    r"\b(clos(?:e[sd]?|ing)|fix(?:e[sd]|ing)?|resolv(?:e[sd]?|ing))\b"
    r"(\s*:?\s*)"
    r"((?:[\w.-]+/[\w.-]+)?#\d+|https?://\S+?/issues/\d+)",
    re.IGNORECASE,
)

#: Workspaces older than this are removed even when they are among the newest few.
WORKSPACE_MAX_AGE_S = 2 * 3600

#: Where a finished pod's dsh session log is kept, under `node.workdir`. A
#: session log is the only record of what a pod actually spent and how its turns
#: were shaped, and `cleanup` deletes the home that holds it — so it is copied
#: here first. Never pruned as a workspace: it is a file store, not an attempt.
SESSION_LOG_DIRNAME = "logs"

#: Prefix for the directory a clone lands in *before* it is a workspace. It must
#: be recognisable to anything that prunes `node.workdir` (cornerstone/fleet#82):
#: deleting one of these deletes a clone that is still being written.
STAGING_PREFIX = ".provisioning-"

#: No workspace younger than this is *ever* pruned, whatever `keep` says.
#:
#: `protect` cannot solve this: it only holds the calling sentinel's own paths,
#: so with a dozen concurrent pods each sentinel happily pruned the other
#: eleven. Age is the only guard that works without a cross-attempt registry —
#: a live attempt is younger than its own wall budget by definition, so the
#: caller passes `budgets.per_run.wall_s` and the default is that budget's.
WORKSPACE_MIN_AGE_S = 1800

#: `<run>.<n>` with an optional role suffix, plus the matching `.dsh` home.
#: Anything else under `node.workdir` is not fleet's and is never pruned. A
#: role may carry a hyphen (`single-review`): 1.7 GB of those sat on 100
#: matched by nothing, so neither pruned nor protected (cornerstone/fleet#419).
WORKSPACE_NAME_RE = re.compile(r"^[0-9a-zA-Z]+\.\d+(?:\.[a-z0-9-]+)*?(?:\.dsh)?$")

#: Role suffixes fleet provisions beside an attempt's own clone: the critic's
#: frozen checkouts and the host-side evidence/verify/smoke trees. Enumerated
#: so `protected_workspaces` covers a tree that is not on disk yet.
WORKSPACE_ROLE_SUFFIXES = (".review", ".adversary", ".verify", ".evidence", ".landing", ".smoke")

#: How often the budget watchdog looks at the clock.
WATCHDOG_INTERVAL_S = 0.2

#: How often `ask` polls for its answer.
ASK_POLL_S = 0.25

#: How often the watchdog re-reads `attempts.policy` for the pause flag. The
#: clocks tick at `WATCHDOG_INTERVAL_S`; this is a database round trip, and at
#: the clock's rate it was five queries a second per pod for the whole run.
POLICY_POLL_S = 2.0

#: Base for local clone URLs in tests / dev (`<base>/<repo>.git`). The primary
#: source is `cfg.origin_base`; the env var still overrides when set.
ORIGIN_BASE_ENV = "FLEET_ORIGIN_BASE"

#: `fleet.events.kind` for a "what was learned" note an attempt leaves for the
#: next attempt in the same area (spec §13b).
LESSON_KIND = EventKind.LESSON

#: How many characters of a harness summary a `lesson` event keeps. One line,
#: not a transcript — the context pack is the memory, not the run log.
LESSON_TEXT_CHARS = 200


# ------------------------------------------------------------------ dsh home
#
# Everything below is the shape a *real* dsh (0.1.x) reads, verified end to end
# on the fleet CT against a live vLLM endpoint (cornerstone/fleet#18). The
# Claude-Code-shaped file this used to write — `model` / `provider.base_url` /
# `permission_mode` / `mcpServers.fleet` — matched no plugin id, so dsh ignored
# every key, fell through to its shipped default route and died on
# `MISSING_CREDENTIAL` before the pod did any work at all. Nothing here is
# cosmetic: each key is owned by an installed plugin.


#: Plugin id that owns the model-route section of `settings.yaml`.
DSH_LLM_PLUGIN = "llm-pi-ai"

#: Plugin id that owns "which route/model does an agent start on".
DSH_DEFAULT_MODEL_PLUGIN = "agent-default-model"

#: The MCP bridge. dsh has no `mcpServers` key: an MCP server is an *instance*
#: of this plugin, declared through a cordis patch.
MCP_CLIENT_PACKAGE = "@deepseek-ai/dsh-mcp-client"

#: Instance id of fleet-mcp inside the profile's plugin graph.
MCP_INSTANCE_ID = "mcp-fleet"
#: dsh-base plugin ids the per-stage `pod.dsh` knobs patch. These are the
#: Cordis instance ids `write_headless_delegation_patch` already uses for
#: subagents, plus the compaction and bash tools shipped in `@deepseek-ai/dsh-base`.
DSH_COMPACTION_ID = "compaction-basic"
DSH_SUBAGENT_IDS = ("tool-subagent", "tool-subagent-fork")
DSH_BASH_ID = "tool-bash"
DSH_INSTRUCTIONS_ID = "agent-instructions"
#: `serverName` dsh-mcp-client registers the tools under (required by its config
#: schema). Tools reach the model as `mcp__fleet__<name>`.
MCP_SERVER_NAME = "fleet"

#: The transport discriminator in dsh-mcp-client's config union (`stdio` |
#: `streamable-http`). **Load-bearing**: without it the plugin selects no
#: transport, registers no tools, and says nothing — the pod boots clean with
#: dsh's 26 built-ins and none of fleet's 21, and spends its whole budget
#: writing prose because it has no way to commit, push, comment or ask.
#: Verified against a live pod on the CT (2026-09-04).
MCP_TRANSPORT = "stdio"

#: The transport a *sandboxed* pod reaches fleet-mcp over. stdio makes the tool
#: server a child of the pod, which means the pod's process tree holds
#: `FLEET_PG_URL` and the Gitea token — and it cannot exist at all inside a
#: container, because the pod image deliberately carries no fleet source (#51).
#: Over http the server stays on the host with every credential, and the pod is
#: handed a URL and a bearer good for exactly one attempt.
MCP_HTTP_TRANSPORT = "streamable-http"

#: Ports the per-attempt servers are allocated from. Bound to the pod bridge's
#: gateway (or loopback when unsandboxed), never `0.0.0.0`.
MCP_PORT_BASE = 8400
MCP_PORT_SPAN = 400

#: How long to wait for a freshly spawned server to accept a connection before
#: calling it a `harness` failure. A pod whose bridge never comes up must not
#: burn its wall budget discovering it has no tools.
MCP_READY_TIMEOUT_S = 20.0

#: Per-tool-call ceiling. `tests.run`/`build.run` carry their own timeout
#: (`DEFAULT_CMD_TIMEOUT_S`, 900s); this is the transport's outer bound and has
#: to be larger, or the bridge gives up on a call that is still running.
MCP_TOOL_TIMEOUT_MS = 1_200_000

#: Where the per-attempt patch goes, relative to `DSH_HOME`.
CORDIS_PATCH_NAME = "cordis.patch.yml"

#: The env var the provider block names for the endpoint's API key.
MODEL_API_KEY_ENV = "FLEET_MODEL_API_KEY"

#: vLLM/LiteLLM behind an OpenAI-compatible surface: no `developer` role, and
#: `max_tokens` rather than `max_completion_tokens`. Without this dsh sends the
#: newer shape and the endpoint 400s.
DSH_COMPAT = {"supportsDeveloperRole": False, "maxTokensField": "max_tokens"}

# Capping reasoning effort takes **two** keys, and only one of them is the one
# that decides anything. Both are verified against a real dsh on the fleet CT.

#: What the model entry *offers*: a mapping of level id -> the value sent
#: upstream, next to `id` inside `providers.<route>.models[]` — per model, never
#: at provider level (cornerstone/fleet#18's verified file emitted
#: `{off: null, high: high}`). On its own it changes nothing about what a pod
#: actually runs at.
DSH_REASONING_EFFORTS_KEY = "reasoningEfforts"

#: The map is emitted from `harness.effort_levels`, not just the selected level:
#: the selected one has to appear in it or dsh hard-fails at boot in under a
#: second with `UNSUPPORTED_REASONING_EFFORT: pi-ai provider "<route>" model
#: "<id>" does not support reasoning effort "<level>"`, which `--dump-config`
#: does not catch either.
#:
#: It is **not** all of `THINKING_LEVELS`. dsh validates the declaration; the
#: served endpoint decides what it honours, and vLLM/Qwen3.8 answers a level
#: outside `low|medium|xhigh` with `400 "Unexpected reasoning effort …"` on the
#: first call — so declaring all seven would arm a 400 for four of them.
#: Verified live on CT 100.

#: What the provider *selects*: `reasoning: <level>` at provider level, which
#: becomes dsh's `defaultEffort` (schema `z.union(THINKING_LEVELS)`). Omit it and
#: the surface offers only the provider's own default — `xhigh`, the runaway this
#: exists to stop. This is the key that was missing; `reasoningEfforts` alone
#: composes and runs and caps nothing.
DSH_REASONING_KEY = "reasoning"

_ROUTE_SLUG_RE = re.compile(r"[^a-z0-9]+")


def provider_route(model: ModelRef) -> str:
    """Name of the dsh provider route for a leased model (`fleet-<served name>`).

    Named from the model group rather than hard-coded so the generated file says
    which model the pod is actually on, and prefixed so it can never collide
    with a route dsh ships (`deepseek-official`).
    """
    slug = _ROUTE_SLUG_RE.sub("-", model.served_name.lower()).strip("-")
    return f"fleet-{slug}" if slug else "fleet-local"


def _inserts_instance(op: Any, instance_id: str) -> bool:
    """Whether a cordis patch operation is an `insert:` of `instance_id`."""
    if not isinstance(op, dict):
        return False
    entries = op.get("insert")
    if not isinstance(entries, list):
        return False
    return any(isinstance(e, dict) and e.get("id") == instance_id for e in entries)


def profile_dir(dsh_home: Path | str, profile: str = DSH_PROFILE) -> Path:
    """`<DSH_HOME>/profiles/<profile>` — where a profile's plugins and patch live."""
    return Path(dsh_home) / "profiles" / profile


def has_mcp_client_plugin(dsh_home: Path | str, profile: str = DSH_PROFILE) -> bool:
    """Whether `dsh plugin add @deepseek-ai/dsh-mcp-client` has been run for a profile.

    The package ships no `dsh.bundle`, so `dsh plugin add` installs it as a
    plain npm dependency of the profile: it lands in the profile's
    `package.json` dependencies and `node_modules/`, and **never** appears in
    `cordis.yml`. Looking for it in `cordis.yml` would report every install as
    missing, so both real landing sites are what is checked here.
    """
    root = profile_dir(dsh_home, profile)
    if (root / "node_modules" / MCP_CLIENT_PACKAGE).is_dir():
        return True
    manifest = root / "package.json"
    if not manifest.is_file():
        return False
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(data, dict):
        return False
    for key in ("dependencies", "devDependencies", "optionalDependencies"):
        section = data.get(key)
        if isinstance(section, dict) and MCP_CLIENT_PACKAGE in section:
            return True
    return False


def strip_closes(text: str) -> str:
    """`fixes #12` → `refs #12` (spec §4.6). Idempotent, case-insensitive.

    Only the verb changes; the separator and the reference survive, so
    `Fixes: cornerstone/corner#12` becomes `refs: cornerstone/corner#12` and the
    sentence still reads like the one the agent wrote.
    """
    return CLOSES_RE.sub(lambda m: f"refs{m.group(2)}{m.group(3)}", text or "")


def has_closes(text: str) -> bool:
    """Whether `text` still carries something Gitea would close an issue on."""
    return bool(CLOSES_RE.search(text or ""))


def _escapes_workdir(path: str) -> bool:
    """An absolute pathspec, or one that walks out of the repo with `..`.

    Either would let `git add` reach a file the fence was never asked about.
    """
    p = str(path).replace("\\", "/")
    if p.startswith("/") or (len(p) > 1 and p[1] == ":"):
        return True
    return ".." in p.split("/")


#: A `<think>` block, terminated or left open by a truncated stream.
_THINK_BLOCK_RE = re.compile(r"<(think|thinking|reasoning)\b[^>]*>.*?(?:</\1\s*>|\Z)", re.IGNORECASE | re.DOTALL)
#: dsh streams its chain of thought into stdout one prefixed line at a time.
_REASONING_LINE_RE = re.compile(
    r"^[ \t]*(?:dsh:[ \t]*)?(?:reasoning|thinking|thought)[ \t]*:.*$", re.IGNORECASE | re.MULTILINE
)

#: A line that introduces a list of options: "Options:", "Two options -",
#: "## Options", "**Options**". At most one word may precede it, so a sentence
#: that merely contains "options" somewhere is not a header.
_OPTIONS_HEADER_RE = re.compile(
    r"^[ \t]*(?:#{1,6}[ \t]*)?(?:[-*\u2022][ \t]*)?(?:\w+[ \t]+)?"
    r"[*_]{0,2}[ \t]*options?\b[*_]{0,2}[ \t]*(?:[:\-\u2014]|$)",
    re.IGNORECASE | re.MULTILINE,
)
#: A list item that names itself an option: "1. Option A", "- **Option B**: …".
_OPTION_ITEM_RE = re.compile(
    r"^[ \t]*(?:[-*\u2022]|\(?\d+[.)])[ \t]+(?:[*_]{0,2})[ \t]*option\b", re.IGNORECASE | re.MULTILINE
)
#: Any list item, on its own line…
_LIST_ITEM_RE = re.compile(r"^[ \t]*(?:[-*\u2022]|\(?\d+[.)])[ \t]+\S", re.MULTILINE)
#: …or numbered inline, the way a one-paragraph "Options: 1. … 2. …" reads.
_INLINE_ITEM_RE = re.compile(r"(?:^|[\s(])\(?\d+[.)][ \t]+\S")

#: What a prose "question" is recorded as. Never retried: nobody answered it,
#: and running the same pod again produces the same paragraph.
ASKED_IN_PROSE_REASON = "asked in prose — see issue comment"
#: A turn that only ever thought. The model's fault, never the task's.
REASONING_ONLY_REASON = "model produced reasoning only, no result"

#: The deliverable of a report-shaped workflow (docs/AUTOMATIONS.md §3): recap,
#: uitest, triage, release. Their output is prose on an issue, so a turn that
#: produced no commits has not failed — it has done exactly its job.
REPORT_DELIVERABLE = "report"

#: The evidence a report-shaped attempt records when it posted one. `verify` is
#: satisfied by it (`change_classes.report.evidence`), and it is why "no changes
#: produced" never applies to these workflows.
REPORT_EVIDENCE = "report-posted"

#: The tool calls that count as posting a report: a comment on the run's own
#: issue (`gitea.comment` is always scoped to it) or a filed issue. The UI
#: suite's `uitest.report` publishes the table from the persisted progress —
#: the same comment, a different path, and a partial suite behind it is what
#: the demotion in `_finish_report` keys on (cornerstone/fleet#353).
REPORT_TOOLS = ("gitea.comment", "gitea.issue.create", "uitest.report")

#: A report-shaped attempt that posted nothing. `task`, because the pod had
#: everything it needed and produced no report — not `model`, and never
#: "no changes produced", which would be a lie about a workflow that writes none.
NO_REPORT_REASON = "no report posted: the workflow's deliverable is a comment or a filed issue"

#: A pod that found the work already done on its branch. Not a failure: the
#: branch carries commits over its base and its tests pass, so there was
#: nothing for this attempt to write (cornerstone/fleet#93).
ALREADY_FIXED_REASON = "already fixed on branch"

#: Why a pod stopped when *fleet* stopped it rather than the task ending. An
#: interrupted attempt is not a verdict on anything: the model was mid-turn and
#: the ground was taken away, so it is never fingerprinted, never parked, and
#: always retried at the same `n`.
#:
#: On 2026-09-04 a `systemctl restart fleetd` scored ten running pods as
#: `task: no changes produced` / `model: reasoning only` inside two seconds —
#: 150k-1.16M tokens each, several of them then parked on a repeated
#: fingerprint — because a harness that exits when its process group is
#: SIGTERMed looks exactly like a harness that finished with nothing to show.
INTERRUPT_SHUTDOWN_REASON = "interrupted: fleetd shutdown"
INTERRUPT_PAUSED_REASON = "interrupted: paused"
#: A budget kill (wall clock, tokens) ended the attempt with work still on
#: disk: the workspace was committed on the attempt's branch as a WIP commit
#: and pushed, so the superseding attempt continues the branch instead of
#: starting from base (cornerstone/fleet#410). The payload carries the `sha`,
#: the `branch`, the kill `reason`, whether a commit was made, and the fenced
#: paths left out of the WIP commit.
WIP_CARRIED_EVENT = "wip.carried"
#: How much of the model's prose a `reason` carries. The **head**: the fingerprint
#: hashes the first 200 normalized characters, and the opening of a message is
#: what says which dead end this was.
REASON_HEAD_CHARS = 200


def stage_reason(stage: str, fc: FailureClass | None, *, exit_code: int | None = None, detail: str = "") -> str:
    """A short, never-empty verdict for a failure, with whatever was captured after it.

    `reason` is what the fingerprint guard hashes and what the panel prints, so
    an empty one is both invisible and indistinguishable: in one storm 278 of
    335 failures carried no error text at all, every one of them hashed to the
    same fingerprint, and the same-failure-twice rule parked 100 attempts that
    had never reached a model. `<stage> <class> rc=<n>` is stable across
    sightings of one bug and different across two.
    """
    parts = [p for p in (stage, str(fc) if fc is not None else "") if p]
    if len(parts) == 2 and parts[0] == parts[1]:
        parts.pop()
    if exit_code is not None:
        parts.append(f"rc={exit_code}")
    verdict = " ".join(parts) or "unclassified failure"
    detail = (detail or "").strip()
    return f"{verdict}: {detail}" if detail else verdict


def _exc_detail(exc: BaseException) -> str:
    """What an exception says, or its type when it says nothing at all."""
    return str(exc).strip() or type(exc).__name__


def strip_reasoning(text: str) -> str:
    """The model's actual message, with its thinking taken out.

    Two shapes show up in `HarnessResult.summary`: `<think>…</think>` blocks
    (sometimes unterminated, when the stream was cut mid-thought) and dsh's
    line-prefixed stream, `dsh: reasoning: I'll start by reading CONTEXT.md`.
    Neither is the model addressing a human, so neither may stand in for a
    final message — as a verdict to classify, as a `reason` to fingerprint, or
    as the text of a question.
    """
    stripped = _THINK_BLOCK_RE.sub(" ", text or "")
    stripped = _REASONING_LINE_RE.sub("", stripped)
    return stripped.strip()


def looks_like_options_in_prose(final_message: str) -> bool:
    """Did the pod write its question out instead of calling `ask`?

    Deliberately narrow. On 2026-09-04, 13 of 14 parked attempts ended with the
    model listing "Options: 1. Ask a human 2. Reject 3. Implement" in its final
    message: no `ask`, no commits, nothing recorded, and the run burned an
    attempt on a question no human ever saw (cornerstone/fleet#76). Two shapes
    count, and only two:

    * two or more list items that name themselves options, or
    * an "Options:" header followed by two or more items — as a list or
      numbered inline in the same paragraph.

    A numbered list of *steps taken* is not a question, so a bare list never
    qualifies on its own; and the caller only asks this of a turn that produced
    no commits and opened no question.
    """
    text = strip_reasoning(final_message)
    if not text:
        return False
    if len(_OPTION_ITEM_RE.findall(text)) >= 2:
        return True
    header = _OPTIONS_HEADER_RE.search(text)
    if header is None:
        return False
    rest = text[header.end() :]
    return len(_LIST_ITEM_RE.findall(rest)) >= 2 or len(_INLINE_ITEM_RE.findall(rest)) >= 2


#: The verdict for a `dsh rc=1` whose output died on the model-plane transport
#: — deliberately distinct from the boot/effort verdict, so a stopped
#: deployment fingerprints and reads as its own failure, not a settings error
#: (fleet#359: four attempts on one stopped deployment all carried the boot
#: verdict and one fingerprint).
DSH_RC1_TRANSPORT_REASON = (
    "dsh rc=1 (transport: TIMEOUT/TRANSPORT in the pod output — the model backend "
    "is unreachable; check the deployment, not harness.effort/effort_levels)"
)


def failure_reason(
    fc: FailureClass,
    *,
    exit_code: int | None = None,
    harness_name: str = "harness",
    summary: str = "",
    output_tail: str = "",
) -> str:
    """The `reason` one failure is recorded under.

    The split is by *who pays for the retry*:

    * `infra` / `harness` never consume an attempt, so they retry the same `n`
      forever unless something stops them. Their reason must therefore be a
      short, stable classifier verdict — `dsh rc=1` — because `reason` is what
      the fingerprint guard hashes. It used to be `HarnessResult.summary`, i.e.
      whatever the model happened to say last, so every sighting of one bug
      carried a different string: the guard could never fire, and a *finished*
      dsh turn was re-admitted seven times under the reason "push ✓ route
      evidence satisfied" (cornerstone/fleet-testbed#34).
    * `task` / `model` consume an attempt, so they are bounded by the attempt
      ceiling already, and there the model's own account of what it could not
      do is the most useful thing a human can read — and the thing that keeps
      two *different* dead ends from collapsing onto one fingerprint.

    The prose is kept either way: on `SentinelResult.summary` and in the failure
    event's `final_message`.
    """
    if fc in NON_CONSUMING_FAILURES:
        if exit_code is not None and (exit_code < 0 or exit_code in (137, 143)):
            return f"{harness_name} killed by signal (rc={exit_code})"
        if fc is FailureClass.HARNESS and exit_code not in (None, 0):
            if harness_name == "dsh" and exit_code == 1:
                if looks_like_transport_failure(output_tail):
                    # The pod reached its model calls and the *backend* was not
                    # there: dsh printed its TRANSPORT/TIMEOUT marker and exited
                    # 1. That is a different fix from a settings error, and
                    # folding it into the boot/effort verdict is what hid an
                    # offline deployment behind one fingerprint (fleet#359).
                    return DSH_RC1_TRANSPORT_REASON
                # dsh exits 1 when a plugin will not boot, and the commonest way
                # to break plugin boot from fleet's side is a bad reasoning level
                # in the settings.yaml fleet writes. It does not say so: the
                # Three ways that block kills a pod and not one of them names
                # the file: the provider registers no adapter (`NO_ADAPTER`), dsh
                # refuses a level it was not offered
                # (`UNSUPPORTED_REASONING_EFFORT`), or the *endpoint* refuses a
                # level dsh was happy to send (`400 Unexpected reasoning
                # effort`). Name all three, because they are what a human will be
                # staring at.
                return (
                    "dsh rc=1 (boot/first call? NO_ADAPTER, UNSUPPORTED_REASONING_EFFORT or "
                    '400 "Unexpected reasoning effort" = bad harness.effort/effort_levels)'
                )
            return f"{harness_name} rc={exit_code}"
        if fc is FailureClass.HARNESS:
            return f"{harness_name} left no final message and no work"
        return "infrastructure failure"
    # The **head** of the message, after the thinking is taken out. The tail of a
    # think stream ("dsh: reasoning: I'll start by reading through CONTEXT.md")
    # was reaching the panel as the verdict on 24 of 28 parked attempts: it says
    # nothing about why the attempt failed, and it fingerprints differently every
    # time. The verdict goes first so the reason is readable even when the prose
    # that follows is not.
    verdict = "no changes produced" if fc is FailureClass.TASK else str(fc)
    prose = strip_reasoning(summary)[:REASON_HEAD_CHARS].strip()
    return f"{verdict}: {prose}" if prose else verdict


class SentinelError(RuntimeError):
    """A sentinel-side failure (workspace, git, policy)."""


class FenceViolation(SentinelError):
    """A write under `config.fences` was attempted."""


class QuestionTimeout(SentinelError):
    """An `ask` reached its TTL with no answer."""


class LeaseLost(SentinelError):
    """The lease could not be renewed — another node may own this attempt now."""


class BudgetExceeded(SentinelError):
    """Wall clock or token budget ran out."""


class WorkspaceInterrupted(SentinelError):
    """A clone died because its directory went away, not because git failed.

    Two ways that happens on a real node, both of them the world's fault and
    neither the attempt's: fleetd restarts and SIGTERMs an in-flight clone
    (`git clone ... (-15)`), or another sentinel's pruner removes the tree the
    clone is writing into (`Unable to create '<path>/.git/shallow.lock': No
    such file or directory`).
    """


class Stalled(SentinelError):
    """No activity for `stall_s`."""


class Paused(SentinelError):
    """`policy.paused` was set while the pod was running.

    Its own class because a pause is an *operator* stopping the turn, not a
    failure of the runner: it must not consume the attempt, must not be
    fingerprinted, and must not park the run when it happens twice.
    """


class Interrupted(SentinelError):
    """fleetd took the pod away mid-turn (shutdown, drain, pause, SIGTERM)."""


#: One lock per workspace directory name, so two coroutines in this process can
#: never provision into the same path. Across processes the staging directory
#: does that job — an orphaned clone from a dead fleetd owns a private path and
#: cannot be renamed over a live one.
_PROVISION_LOCKS: dict[str, asyncio.Lock] = {}


def provision_lock(key: str) -> asyncio.Lock:
    """The lock for one workspace directory name; created on first use."""
    lock = _PROVISION_LOCKS.get(key)
    if lock is None:
        lock = _PROVISION_LOCKS[key] = asyncio.Lock()
    return lock


@dataclass
class Workspace:
    """Where one attempt does its work."""

    path: Path
    branch: str
    base: str
    dsh_home: Path
    continued: bool = False
    #: The branch head the moment this attempt started, and the only honest
    #: baseline for "what did *this* attempt produce". Counting against
    #: `origin/<branch>` instead reads zero the moment the pod pushes its own
    #: work — which is what a real dsh pod does, through `fleet-mcp`.
    start_sha: str | None = None
    #: What merging the base branch into a continued branch did (#198), or
    #: `None` on a branch this attempt cut itself. `{"merged", "conflict",
    #: "ahead", "pushed", "base"}` — the same dict the workspace event carries.
    base_merge: dict[str, Any] | None = None


@dataclass
class McpServer:
    """One host-side `fleet-mcp` process, serving one attempt over http.

    The token lives here and in the patch file the pod reads — **never in the
    database**. There is nothing to leak from the ledger, nothing to rotate, and
    it dies with the attempt because the process does.
    """

    url: str
    token: str
    proc: asyncio.subprocess.Process | None = None

    async def stop(self) -> None:
        """Terminate the server. Idempotent; never raises into a result."""
        proc = self.proc
        self.proc = None
        if proc is None or proc.returncode is not None:
            return
        with contextlib.suppress(ProcessLookupError):
            proc.terminate()
        with contextlib.suppress(TimeoutError, asyncio.CancelledError, Exception):
            await asyncio.wait_for(proc.wait(), timeout=5)
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            with contextlib.suppress(Exception):
                await proc.wait()


@dataclass
class SentinelResult:
    """Everything the reconcile loop needs to decide what happens next."""

    attempt_id: str
    outcome: Outcome
    failure_class: FailureClass | None = None
    reason: str = ""
    summary: str = ""
    tokens_in: int = 0
    tokens_out: int = 0
    tokens_cache: int = 0
    commits: int = 0
    #: Existing commits verified against the branch base on a no-change retry.
    #: Separate from this attempt's contribution so reused work is not credited twice.
    branch_commits: int = 0
    head_sha: str | None = None
    pushed: bool = False
    workspace: Path | None = None
    branch: str | None = None
    evidence: list[str] = field(default_factory=list)
    evidence_provenance: dict[str, Any] = field(default_factory=dict)
    error_text: str = ""
    session_log: str | None = None
    #: The pod was stopped by fleet, not by the task (shutdown, drain, pause,
    #: SIGTERM). Carries `infra` like any other not-our-fault ending, but is
    #: deliberately *not* comparable to any other run: see `fingerprint`.
    interrupted: bool = False

    @property
    def tokens_total(self) -> int:
        return self.tokens_in + self.tokens_out + self.tokens_cache

    def fingerprint(self) -> str:
        """Stable id for "this failure again"; empty when the attempt did not fail.

        An interrupted attempt has no fingerprint on purpose. Every pod a
        restart stops produces the *same* text, so fingerprinting them would
        make one `systemctl restart` look like one bug seen ten times and park
        the whole fleet on it.
        """
        if self.failure_class is None or self.interrupted:
            return ""
        return fingerprint(self.failure_class, self.error_text or self.reason)


@dataclass
class SentinelHooks:
    """The small surface a harness drives the sentinel through.

    `fleet-mcp` serves the same verbs to a real harness over stdio; the fake
    harness calls these directly, so the sentinel's paths (fences, closes-strip,
    evidence, questions, ejection) are exercised for real in tests without an
    MCP server in the loop.
    """

    commit: Callable[..., Awaitable[str | None]]
    push: Callable[[], Awaitable[str | None]]
    ask: Callable[..., Awaitable[str]]
    eject: Callable[[str], Awaitable[None]]
    record_evidence: Callable[..., Awaitable[None]]
    add_tokens: Callable[..., Awaitable[None]]
    workdir: Path
    attempt_id: str


class Sentinel:
    """Guards one attempt from provisioning to result."""

    def __init__(
        self,
        store: Store,
        cfg: Config,
        *,
        lease: Lease | None = None,
        gitea: Any | None = None,
        node: str | None = None,
        origin_for: Callable[[str], str] | None = None,
        base_branch: str = "master",
    ) -> None:
        self.store = store
        self.cfg = cfg
        self.lease = lease or Lease(store, node=node or cfg.node.name, ttl_s=cfg.lease.ttl_s)
        self.gitea = gitea
        self.node = node or cfg.node.name
        self.origin_for = origin_for or (lambda repo: default_origin(cfg, repo))
        self.base_branch = base_branch
        #: Set by the reconcile loop before it stops pods (`Reconcile.begin_shutdown`).
        #: While it is true, *every* ending is an interruption: a harness that
        #: returns rc=0 with nothing to show during a drain has not decided
        #: anything about the task, it was cut off mid-turn.
        self.shutting_down = False
        #: Set by the reconcile loop before it cancels an explicitly ejected pod
        #: (`Reconcile.eject`), the same way `shutting_down` is set before a
        #: drain. Unlike a drain the ending is *not* resumable — `eject` owns
        #: the row and marks it declined — so the cancellation unwinds with the
        #: suite's table published first, instead of the report dying with the
        #: cancelled task (cornerstone/fleet#390).
        self.ejected = False

        # Per-attempt mutable state, reset by `run_attempt`.
        self._attempt_id: str = ""
        self._workspace: Workspace | None = None
        #: The effective fence list for the attempt in flight — `fences.default`
        #: plus whatever `fences.by_repo` adds for this run's repo (#102). Set by
        #: `run_attempt`, because only the run knows the repo.
        self._fences: list[str] = []
        self._fence_trips = 0
        self._declined_reason: str | None = None
        self._ejected = False
        #: Serializes the host-side table publishes (the watchdog's terminal
        #: check, an explicit eject, the end-of-attempt fallback) so the
        #: marker check and the post cannot interleave into two tables for
        #: one (run, attempt).
        self._ui_publish_lock = asyncio.Lock()
        #: Set once this attempt's suite is terminal and its table is on the
        #: issue (posted by this sentinel, or already there from the pod's own
        #: `uitest.report`): the watchdog then stops re-checking the progress
        #: file every tick. Reset by `_reset`.
        self._ui_terminal_reported = False
        self._commits = 0
        self._pushed = False
        self._evidence: list[str] = []
        self._tokens = 0
        #: Spend the harness reported live through `on_usage` (#179): already on
        #: the ledger, and deliberately not in `_tokens` — see `_usage_reporter`.
        self._tokens_live = 0
        self._last_activity = 0.0
        #: True while the store shows the attempt in `needs_answer` (fleet#300):
        #: the stall clock is held and the harness's own flat-log kill is told
        #: to wait. Refreshed on the watchdog's policy poll, so it lags by at
        #: most `POLICY_POLL_S`.
        self._waiting_on_answer = False
        self._started = 0.0
        self._limits = Limits()
        self._stop: SentinelError | None = None
        self._run_task: asyncio.Task[HarnessResult] | None = None
        self._sandbox: Sandbox | None = None
        self._mcp: McpServer | None = None
        #: The fix stage's `deliverable:` for the attempt in flight (§3). Set by
        #: `run_attempt`, because only the loop knows the workflow.
        self._deliverable: str | None = None
        #: The stage's `PodSpec` for this attempt. `reasoning_effort` and the
        #: dsh plugin patch read it; unset outside `run_attempt`.
        self._pod: PodSpec | None = None

    # ------------------------------------------------------------------ public

    async def run_attempt(
        self,
        run: Run,
        attempt: Attempt,
        *,
        model: ModelRef,
        harness: Harness,
        route: Route | None = None,
        hold_comment: str | None = None,
        hold_source: str = HOLD_SOURCE_REVIEW,
        prompt_path: Path | None = None,
        read_only: bool = False,
        workspace_suffix: str = "",
        deliverable: str | None = None,
        pod: PodSpec | None = None,
        budget: WorkflowBudget | None = None,
    ) -> SentinelResult:
        """Provision, run the harness under guard, and classify the ending.

        Never raises for anything the *world* did — those become a result with a
        failure class. It does re-raise `asyncio.CancelledError`, because a
        cancelled sentinel means the daemon is going down: the attempt must stay
        `running` with a lease that will expire and re-queue it at the same `n`.
        """
        self._reset(attempt)
        self._deliverable = deliverable
        self._pod = pod
        self._fences = self.cfg.fences_for(run.repo)
        policy = await self.store.get_policy(attempt.id)
        self._enforce_usage = policy.enforce_usage
        defaults = Limits(wall_s=self.cfg.budgets.per_run.wall_s, tokens=self.cfg.budgets.per_run.tokens)
        self._limits = policy.limits(budget.limits(defaults) if budget is not None else defaults)
        branch = attempt.branch or branch_name(run)

        try:
            if read_only and getattr(harness, "name", "") == "runner" and not workspace_suffix:
                ws = await self.provision_extract(run, attempt, branch=branch)
            else:
                ws = await self.provision(
                    run, attempt, branch=branch, suffix=workspace_suffix, update_base=not read_only,
                )
            if run.workflow == "uitest" and deliverable == REPORT_DELIVERABLE:
                # Persist the suite before the first model call. Even a pod
                # that dies before uitest.start must leave all pending rows.
                path = report_path(ws.path)
                if load_report(path) is None:
                    if self.gitea is None or run.issue is None:
                        raise ValueError("UI suite issue unavailable")
                    issue = await self.gitea.get_issue(run.repo, run.issue)
                    suite = suite_from_body(issue.body or "", include_details=True)
                    if not suite:
                        raise ValueError("UI run issue has no readable embedded suite")
                    ensure_report(path, run_id=run.id, attempt_id=attempt.id, suite=suite)
            if not read_only:
                from fleet.crew import prepare_inputs  # noqa: PLC0415

                await prepare_inputs(run, ws, token=self._git_token())
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - provisioning failures are the world's, not the task's
            # Always infra, whatever the exception: a clone that failed because
            # its directory was raced, the disk was full or the remote was down
            # says nothing about the task, and `task`/`model` are the only
            # classes that should consume an attempt or park a run on a repeat.
            fc = FailureClass.INFRA
            reason = stage_reason("workspace", fc, detail=_exc_detail(exc))[:500]
            await self._event(
                EventKind.FAILURE,
                {"stage": "workspace", "error": str(exc), "failure_class": str(fc), "reason": reason},
            )
            return SentinelResult(
                attempt_id=attempt.id,
                outcome=Outcome.ERROR,
                failure_class=fc,
                reason=reason,
                branch=branch,
                error_text=f"{type(exc).__name__}: {exc}",
            )
        self._workspace = ws
        if run.workflow == "__advisor__":
            from fleet.advice import prepare_advice_workspace

            await prepare_advice_workspace(self, run, ws)

        context_path = await self.write_context_pack(
            run, attempt, ws, route=route, hold_comment=hold_comment, hold_source=hold_source, prompt_path=prompt_path
        )
        # Order matters and it is not the obvious one. The sandbox must exist
        # before the tool server, because the server needs the container name to
        # route `tests.run` back into the pod; the tool server must exist before
        # the dsh home, because the home's cordis patch carries the server's URL
        # and this attempt's bearer; and the pod's uid must take ownership last,
        # because the home is written after the container came up.
        #
        #   provision → sandbox → fleet-mcp → dsh home → handover
        #
        # Each stage names itself in the failure event, so a run that dies here
        # says which one, and every one of them is the runner's ground being
        # wrong — never the task's fault, never a consumed attempt.
        sandbox: Sandbox | None = None
        stage = "sandbox"
        try:
            prepare = getattr(harness, "prepare_workspace", None)
            if prepare is not None:
                await prepare(ws)
            sandbox = await self.start_sandbox(
                attempt, ws, harness, read_only=read_only, pod=pod, pod_image=self.cfg.pod_image(run.repo)
            )
            stage = "fleet-mcp"
            server = await self.start_mcp_server(attempt, ws, run, sandbox)
            stage = "dsh_home"
            # Only a real dsh pod needs the profile: the fake/critic harnesses
            # never read `DSH_HOME`, so a dev box without a template home is not
            # a failure there. When it *is* dsh, a home the pod cannot use is
            # the runner's ground being wrong — `harness`, which never consumes
            # the attempt.
            # An interactive pod boots a different dsh profile (`tui`), so the
            # profile to check and to patch is the harness's, not a constant.
            profile = str(getattr(harness, "profile", DSH_PROFILE))
            if getattr(harness, "name", "") in {"dsh", "open-design"}:
                self.require_dsh_plugins(profile)
            await self.write_dsh_home(
                ws, attempt, model, profile, run, server,
                allow_subagents=bool(getattr(harness, "allow_subagents", True)),
            )
            stage = "handover"
            # The home was written as the daemon's uid after the container came
            # up, so hand it over now or the pod cannot read its own profile.
            if sandbox is not None:
                handover = getattr(sandbox, "handover", None)
                if callable(handover):
                    await handover()
        except asyncio.CancelledError:
            await self.stop_mcp_server()
            await self.stop_sandbox()
            raise
        except Exception as exc:  # noqa: BLE001 - ground we cannot build is never the task's fault
            await self.stop_mcp_server()
            await self.stop_sandbox(failed=True)
            if stage == "sandbox":
                fc = FailureClass.INFRA if isinstance(exc, SandboxError) else classify(exc=exc)
            else:
                fc = FailureClass.HARNESS if isinstance(exc, SentinelError) else classify(exc=exc)
            reason = stage_reason(stage, fc, detail=_exc_detail(exc))[:500]
            await self._event(
                EventKind.FAILURE,
                {"stage": stage, "error": str(exc), "failure_class": str(fc), "reason": reason},
            )
            return SentinelResult(
                attempt_id=attempt.id,
                outcome=Outcome.ERROR,
                failure_class=fc,
                reason=reason,
                branch=branch,
                error_text=f"{type(exc).__name__}: {exc}",
            )

        hooks = self._hooks(attempt, ws)
        attach = getattr(harness, "attach", None)
        if callable(attach):
            attach(hooks)

        self._started = time.monotonic()
        self._last_activity = self._started
        self._waiting_on_answer = False
        heartbeat = asyncio.create_task(self._heartbeat_loop(attempt))
        watchdog = asyncio.create_task(self._watchdog(attempt))
        result: HarnessResult | None = None
        exc: BaseException | None = None
        try:
            run_kwargs: dict[str, Any] = {
                "workdir": ws.path,
                "task_path": context_path,
                "dsh_home": ws.dsh_home,
                "model": model,
                "mcp_cmd": mcp_command(),
                "limits": self._limits,
                "on_heartbeat": self._on_heartbeat,
            }
            if accepts_sandbox(harness.run):
                run_kwargs["sandbox"] = sandbox
            if accepts_kwarg(harness.run, "on_usage"):
                run_kwargs["on_usage"] = self._usage_reporter(attempt)
            if accepts_kwarg(harness.run, "is_waiting", allow_var_keyword=False):
                # A pod blocked on `ask` writes nothing for up to the question
                # TTL; the harness's own flat-log kill must hold too (fleet#300).
                run_kwargs["is_waiting"] = lambda: self._waiting_on_answer
            if accepts_kwarg(harness.run, "mcp_env", allow_var_keyword=False):
                # A harness that spawns its own stdio tool server (the critic's
                # claude) needs the same per-attempt identity the dsh pod gets
                # from the cordis patch — without it the server serves an empty
                # attempt and every tool call fails, tests.run included (#88).
                run_kwargs["mcp_env"] = self.pod_env(ws, attempt, run)
            self._run_task = asyncio.ensure_future(harness.run(**run_kwargs))
            result = await self._run_task
        except asyncio.CancelledError:
            if self._stop is not None:
                exc = self._stop
            elif self.shutting_down:
                # A drain that ran out of patience. The ending is knowable — we
                # caused it — so say so in the ledger instead of leaving the row
                # `running` for a lease sweep to explain later.
                exc = Interrupted(INTERRUPT_SHUTDOWN_REASON)
            elif self.ejected:
                # An explicit operator eject. The ending is not ours to name
                # (`Reconcile.eject` owns the row and marks it declined as soon
                # as this task returns), but the suite's report is ours to keep:
                # the 2026-09-12 native run was ejected with every scenario
                # already verdicted and the table still never reached the issue,
                # because posting it was the model's job (cornerstone/fleet#390).
                # Publish whatever is on disk, then let the cancellation do what
                # it has always done.
                await self._publish_ui_report(ws, run, "the attempt was explicitly ejected")
                # Not ours to swallow either — but the container is: a pod
                # nobody is supervising must not keep burning cpu and memory
                # until the restart reaps it.
                heartbeat.cancel()
                watchdog.cancel()
                await self.stop_mcp_server()
                await self.stop_sandbox()
                raise
            else:
                # Cancelled for a reason that is not ours to name (a test, a
                # loop going down without draining). Not ours to swallow
                # either — but the container is: a pod nobody is supervising
                # must not keep burning cpu and memory until the restart reaps
                # it.
                heartbeat.cancel()
                watchdog.cancel()
                await self.stop_mcp_server()
                await self.stop_sandbox()
                raise
        except Exception as e:  # noqa: BLE001 - the harness is allowed to explode
            exc = e
        finally:
            heartbeat.cancel()
            watchdog.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat
            with contextlib.suppress(asyncio.CancelledError):
                await watchdog
            self._run_task = None
            # Kill the tool server, then the pod, before anything is
            # classified. The workspace and dsh home are on the host and outlive
            # both, which is what makes a resumed attempt land on the same tree.
            #
            # An unclean ending keeps the container (`sandbox.keep_failed`). A
            # bare `dsh rc=1` raises nothing and returns a result, so it has to
            # be read off the exit code — and it is precisely the case whose
            # explanation only ever existed inside the pod.
            unclean = (
                (exc is not None or result is None or (result.exit_code or 0) != 0)
                and self._interrupt_reason(result, exc) is None
                and not self.shutting_down
            )
            await self.stop_mcp_server()
            await self.stop_sandbox(failed=unclean)

        duration = time.monotonic() - self._started
        out = await self._finish(
            attempt,
            ws,
            result,
            exc,
            duration,
            read_only=read_only,
            harness_name=str(getattr(harness, "name", "harness")),
            run=run,
        )
        # The suite's report must not die with the pod: a budget kill, a crash
        # or a restart that left progress on disk but no report on the issue
        # gets the honest partial published instead. Never changes the ending
        # the attempt already earned (cornerstone/fleet#353).
        return await self._ui_report_fallback(out, ws, run)

    async def _publish_ui_report(
        self, ws: Workspace | None, run: Run | None, reason: str
    ) -> dict[str, Any] | None:
        """Publish the persisted suite table, at most once per (run, attempt).

        The shared body of every host-side publish: the watchdog's terminal
        check, an explicit operator eject, and the end-of-attempt fallback.
        Returns the `publish_report` outcome — its `existed` flag says the
        table was already on the issue — or `None` when there is nothing to
        publish (no report deliverable, no table on disk) or the publish
        failed. Every failure path is swallowed: the publish must never turn
        a decided ending into a sentinel error, and a swallowed failure stays
        `None` so a caller that wants the table can retry it.
        """
        if self._deliverable != REPORT_DELIVERABLE or self.gitea is None or run is None or run.issue is None:
            return None
        if ws is None:
            return None
        async with self._ui_publish_lock:
            try:
                report = load_report(report_path(ws.path))
                if report is None:
                    return None
                run_id = self._attempt_id.split(".", 1)[0]
                # The guard is the table's own marker, not `_report_posted`: a bug
                # the pod filed for a failed scenario is a `gitea.issue.create`,
                # and mistaking it for the report is exactly how 7fe9.3's issue
                # was left with no table at all (cornerstone/fleet#353).
                if await already_published(self.gitea, run.repo, run.issue, run_id, self._attempt_id):
                    return {"published": True, "existed": True}
                published = await publish_report(
                    self.gitea,
                    repo=run.repo,
                    issue=run.issue,
                    report=report,
                    run_id=run_id,
                    attempt_id=self._attempt_id,
                    reason=reason,
                )
            except Exception as exc:  # noqa: BLE001 - the ending stands whether or not the report posts
                log.warning("uitest report publish for %s failed: %s", self._attempt_id, exc)
                return None
        if published.get("published") and not published.get("existed"):
            await self._event(
                EventKind.EVIDENCE,
                {
                    "type": REPORT_EVIDENCE,
                    "ok": True,
                    "partial": not published.get("complete", True),
                    "source": "sentinel",
                },
            )
        return published

    async def _ui_report_fallback(
        self, out: SentinelResult, ws: Workspace | None, run: Run | None
    ) -> SentinelResult:
        """Publish the UI suite's report when the attempt ended without one.

        The suite's table is the deliverable — when it posted (the pod's own
        `uitest.report`, the watchdog's terminal publish, an explicit eject,
        or an earlier pass of this fallback), this is a no-op. When it did not
        (a budget kill, a process exit) but the progress is still on disk, the
        issue gets the table the suite actually produced, with the never-run
        rows marked as such. The publish is idempotent (the marker is per run
        and attempt), and every failure path is swallowed: the attempt's
        ending is already decided, and a failed report publish must not turn a
        classified failure into a sentinel error.

        A drained daemon is the one ending this must not serve: a shutdown is
        *resumable* — the attempt is re-leased at the same `n` and the report
        is the resumed attempt's to post — and a stale partial posted now
        would sit behind its own marker and block the resumed run's final
        table.
        """
        if self.shutting_down:
            return out
        reason = (out.reason or out.error_text or "the attempt ended before the suite ran")[:400]
        await self._publish_ui_report(ws, run, reason)
        return out

    async def start_mcp_server(
        self, attempt: Attempt, ws: Workspace, run: Run | None, sandbox: Sandbox | None
    ) -> McpServer | None:
        """Start this attempt's `fleet-mcp` **on the host**, over streamable-http.

        Returns `None` when the pod should keep the pre-#51 stdio child — that is
        still the path for an unsandboxed attempt, because a server on a bridge
        the pod cannot reach is worse than one it spawns itself — and for an
        exec-only pod (#88), which only ever receives `docker exec` commands and
        has no agent loop to talk to a server at all.

        The bind address is the pods' bridge gateway, which is the only address a
        container can use to reach its host, and the port is per attempt. Never
        `0.0.0.0`: this surface can commit, push and comment as the bot.
        """
        if sandbox is None or not getattr(sandbox, "id", "") or getattr(sandbox, "exec_only", False):
            return None
        from fleet.mcp_server import ENV_HTTP_TOKEN, HTTP_PATH, new_token  # noqa: PLC0415

        host = gateway_of(self.cfg.sandbox.subnet)
        token = new_token()
        env = {
            **os.environ,
            **self.pod_env(ws, attempt, run),
            ENV_HTTP_TOKEN: token,
            # So `tests.run` / `build.run` land back inside the pod rather than
            # on this node — the server is host-side now, and without this the
            # agent's own command line would run here.
            "FLEET_SANDBOX_CONTAINER": getattr(sandbox, "container", ""),
            "FLEET_SANDBOX_DOCKER": self.cfg.sandbox.docker_bin,
            # The uid/gid the container runs as — the same identity this
            # sentinel chowns the workspace to at start (#51). A host-made
            # tree inside the workspace (the `tests.run against=base`
            # worktree) must be handed to it before the pod can write it
            # (#270).
            "FLEET_SANDBOX_UID": str(getattr(sandbox, "uid", "") or ""),
            "FLEET_SANDBOX_GID": str(getattr(sandbox, "gid", "") or ""),
            # So a record the tools stamp carries the same environment digest as
            # the one the verifier recomputes at attempt end (#258).
            "FLEET_SANDBOX_IMAGE": self.cfg.sandbox.evidence_image(),
            "FLEET_SANDBOX_REQUIRE": "1" if self.cfg.sandbox.require or getattr(sandbox, "read_only", False) else "",
            "FLEET_READ_ONLY_WORKSPACE": "1" if getattr(sandbox, "read_only", False) else "",
            "FLEET_POD_ENV": ",".join(getattr(sandbox, "workflow_allow", ()) or ()),
        }
        # Reserve the actual socket, not just a port number. Hash collisions
        # used to pass readiness against another attempt's server, then fail
        # authentication inside dsh on every retry. Passing the bound socket
        # to the child closes the bind/check/start race as well.
        with reserve_mcp_socket(host, attempt.id) as listener:
            port = listener.getsockname()[1]
            fd = listener.fileno()
            cmd = [*mcp_command(), "--http", f"{host}:{port}", "--listen-fd", str(fd)]
            log.info("fleet-mcp (http) for %s on %s:%s", attempt.id, host, port)
            proc = await asyncio.create_subprocess_exec(
                *cmd, env=env, pass_fds=(fd,), stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
            )
        server = McpServer(url=f"http://{host}:{port}{HTTP_PATH}", token=token, proc=proc)
        try:
            await wait_for_port(host, port, timeout_s=MCP_READY_TIMEOUT_S, proc=proc)
            # Verify the actual transport before handing the server to a pod.
            await self._verify_served_tools(server, attempt)
        except BaseException:
            await server.stop()
            raise
        self._mcp = server
        await self._event(
            EventKind.ATTEMPT_START,
            # Every transport fact except the token, so the next connection
            # failure is one query rather than an hour. A pod that cannot reach
            # this server dies at plugin boot with a bare `dsh rc=1`, and the
            # 421 that caused it lives inside the container's stderr — which is
            # gone the moment the sandbox is torn down.
            {
                "stage": "fleet-mcp",
                "transport": MCP_HTTP_TRANSPORT,
                "url": server.url,
                "bind": f"{host}:{port}",
                "allowed_hosts": [f"{host}:{port}", host],
                "container": getattr(sandbox, "container", ""),
            },
        )
        return server

    async def _verify_served_tools(self, server: McpServer, attempt: Attempt) -> None:
        """Refuse a tool server that will not serve the policy's allowlist.

        The dispatcher gates `git.commit`, `git.push` and `gitea.pr.open` on
        `task.plan` whenever the policy grants it, and a pod whose surface is
        missing one of the tools its policy grants can be uncommittable — the
        #269 shape, where the pod met the plan gate at commit time and had no
        way to record a plan. The policy's allowlist is the contract the pod
        plans its turn against, so before the handover the sentinel asks the
        server it just started, over a real MCP session, for the list it will
        hand the pod.

        This cannot see the pod's own half of the sync — what dsh's MCP client
        registered for the model after the handover, which is where #269's
        drop actually landed. That half is the dispatcher's to answer: its plan
        gate tells a pod that is missing `task.plan` how to record a plan
        against this same server (mcp_tools.context).
        """
        from fleet.mcp_server import served_tools  # noqa: PLC0415 - keeps the import out of the boot path

        policy = await self.store.get_policy(attempt.id)
        if not policy.tools:
            # Nothing declared: the pod is entitled to whatever is served.
            return
        try:
            served = await served_tools(server.url, server.token)
        except Exception as exc:  # noqa: BLE001 - a server that cannot be listed cannot be handed over
            raise SentinelError(
                f"fleet-mcp for {attempt.id} answered on its port but did not complete an "
                f"MCP tool listing: {type(exc).__name__}: {exc}"
            ) from exc
        missing = [tool for tool in policy.tools if tool not in served]
        if not missing:
            return
        note = " (task.plan gates git.commit, git.push and gitea.pr.open)" if PLAN_TOOL in missing else ""
        raise SentinelError(
            f"fleet-mcp for {attempt.id} is not serving {', '.join(missing)} — granted by this "
            f"attempt's policy — so the pod cannot call them{note}. The policy's allowlist is "
            f"the contract the pod plans its turn against; refusing to start a pod on ground "
            f"we know is short. Harness failure; no attempt consumed."
        )

    async def stop_mcp_server(self) -> None:
        """Kill this attempt's tool server. Idempotent."""
        server = self._mcp
        if server is None:
            return
        self._mcp = None
        with contextlib.suppress(Exception):
            await server.stop()

    async def start_sandbox(
        self,
        attempt: Attempt,
        ws: Workspace,
        harness: Harness,
        *,
        read_only: bool = False,
        pod_image: str | None = None,
        pod: PodSpec | None = None,
    ) -> Sandbox:
        """Bring up this attempt's sandbox (spec #51); a no-op under `mode: none`.

        `pod_image` is the per-repo override (`repos[].image`, #90): the caller
        resolves it with `Config.pod_image`, so a repo with no declared image
        runs the base tag exactly as before.

        Which harnesses get boxed is the adapter's own declaration
        (`Harness.sandboxed`), not a name this function knows: the critic is
        exempt from a *live* pod because it holds the Anthropic credential, and
        a scripted harness because it runs no subprocesses. Interactive pods are
        exempt too — a human is already watching the tmux pane, and
        `docker exec -it` through tmux is a different plumbing problem than the
        headless path.

        The one exception to the exemption is the read-only critic (#88): its
        process still lives on the node with its credential, but its
        `tests.run` / `build.run` execute arbitrary commands, so those get an
        exec-only pod — a container that only ever receives `docker exec`, is
        read-only over the `.review` workspace, and is removed when the attempt
        ends. Everything else unsandboxed stays on the node as before.
        `pod` is the *stage's* declaration (`workflow.PodSpec`), and the only
        thing this function reads from it is the two grants that widen the
        sandbox: `pod.env` (extra environment names) and `pod.egress` (extra
        endpoints). Both default to empty, so a workflow that says nothing gets
        the pod it always got — the grants are per workflow precisely so
        `UITEST_PASSWORD` reaches a `uitest` pod and no other (§5.4).
        """
        cfg = self.cfg.sandbox
        # Extract uses read_only to mean "no source commits required". Its
        # trusted runner still writes output artifacts in the checkout; local
        # review/advice models require the kernel-enforced immutable mount.
        immutable_workspace = read_only and getattr(harness, "name", "") != "runner"
        if immutable_workspace and getattr(harness, "sandboxed", False):
            if not cfg.enabled or getattr(harness, "interactive", False):
                raise SandboxError("read-only local agent requires a noninteractive container sandbox")
        if not cfg.enabled or getattr(harness, "interactive", False):
            # Not `build_sandbox(mode="none")`: there is nothing to tear down, so
            # leaving `_sandbox` unset keeps `stop_sandbox` a genuine no-op and
            # `sentinel.sandbox` an honest answer to "is this pod boxed".
            return NullSandbox()
        exec_only = not getattr(harness, "sandboxed", False)
        if exec_only and not immutable_workspace:
            return NullSandbox()
        evidence_mounts: list[tuple[Path, Path, str]] = []
        if immutable_workspace:
            # CONTEXT.md names durable artifacts outside the source checkout.
            # Expose only this run's attempt directories, at their recorded
            # paths, so critics can inspect logs/screenshots without host or
            # other-run access. A symlink must not widen that boundary.
            root = (Path(self.cfg.node.workdir) / SESSION_LOG_DIRNAME / "evidence").resolve()
            for owner in await self.store.list_attempts(run_id=attempt.run_id):
                directory = root / owner.id
                if directory.is_dir() and not directory.is_symlink():
                    evidence_mounts.append((directory, directory, "ro"))
        box = build_sandbox(
            cfg,
            attempt_id=f"{attempt.id}.review" if exec_only else attempt.id,
            exec_only=exec_only,
            workspace=ws.path,
            dsh_home=ws.dsh_home,
            read_only=immutable_workspace,
            extra_mounts=[*evidence_mounts, *getattr(harness, "runtime_mounts", ())],
            # Runner entrypoints receive task configuration through their
            # declared environment without widening other pods' allowlists.
            env_allow=tuple(getattr(harness, "env_allow", ())),
            workflow_allow=list(pod.env) if pod else [],
            # The repo's declared pod image, when it has one (#90); the base
            # tag otherwise.
            image=pod_image,
            egress_allow=list(pod.egress) if pod else [],
        )
        await box.start()
        self._sandbox = box
        await self._event(
            EventKind.ATTEMPT_START,
            {
                "stage": "sandbox",
                "sandbox": box.id,
                "read_only": immutable_workspace,
                "container": getattr(box, "container", ""),
                "image": getattr(box, "image", cfg.image_tag()),
                "network": cfg.network,
                "subnet": cfg.subnet,
                "env_grant": list(pod.env) if pod else [],
                "egress_grant": list(pod.egress) if pod else [],
            },
        )
        return box

    async def stop_sandbox(self, *, failed: bool = False) -> None:
        """Stop the pod. Idempotent, and never raises into the result.

        `failed` asks the sandbox to keep the container for inspection rather
        than remove it (`sandbox.keep_failed`). It is stopped either way — a
        kept pod must not hold cpu, memory or a pids slot after the attempt.
        """
        box = self._sandbox
        if box is None:
            return
        self._sandbox = None
        with contextlib.suppress(Exception):
            await box.stop(failed=failed)

    @property
    def sandbox(self) -> Sandbox | None:
        """The live sandbox, while one is running (read by `fleet watch`)."""
        return self._sandbox

    def _git_token(self) -> str | None:
        """The Gitea credential, for the two commands that reach the remote.

        A local origin (`FLEET_ORIGIN_BASE`, dev and tests) needs none, and
        handing one to a `file://` remote would only put it somewhere it can
        leak for no benefit.
        """
        if os.environ.get(ORIGIN_BASE_ENV):
            return None
        return self.cfg.gitea.token()

    async def provision_extract(self, run: Run, attempt: Attempt, *, branch: str) -> Workspace:
        from fleet.extract_storage import provision

        root = Path(self.cfg.node.workdir)
        root.mkdir(parents=True, exist_ok=True)
        path = root / attempt.id
        origin = self.origin_for(run.repo)
        async with provision_lock(path.name):
            if (path / ".git").exists():
                return await self._resume_workspace(run, attempt, path, branch, origin)
            data = await provision(path, origin=origin, branch=branch, token=self._git_token())
            home, _, _ = await self._fresh_dsh_home(attempt, path)
        await self._event(EventKind.ATTEMPT_START, {
            "stage": "workspace", "path": str(path), "branch": branch,
            "base": data["base"], "start_sha": data["sha"], "extract": True,
        })
        return Workspace(path=path, branch=branch, base=data["base"], dsh_home=home, start_sha=data["sha"])

    async def provision(
        self, run: Run, attempt: Attempt, *, branch: str, suffix: str = "", update_base: bool = True
    ) -> Workspace:
        """Clone the repo (depth 50) and put the attempt's branch under the head.

        An existing `origin/<branch>` is *continued* — that is what makes a
        second attempt build on the first one's work instead of starting over.
        """
        root = Path(self.cfg.node.workdir)
        root.mkdir(parents=True, exist_ok=True)
        path = root / f"{attempt.id}{suffix}"
        origin = self.origin_for(run.repo)
        #: `None` on a fresh branch; otherwise what merging the base did (#198).
        merged_base: dict[str, Any] | None = None

        # Clone into a private staging directory and rename it into place, under
        # a per-path lock. The old code cleared `path` and cloned straight into
        # it, which produced 57 workspace failures in one 20-minute window on
        # the shadow node — the same attempt id nine times over. Two writers can
        # reach one path: a re-leased attempt provisioning again while the
        # previous clone is still running (fleetd restarts, so this is normal),
        # and another sentinel's pruner. Both then hit
        # `Unable to create '<path>/.git/shallow.lock': No such file or
        # directory` — a clone whose directory was deleted underneath it.
        async with provision_lock(path.name):
            if not suffix and (path / ".git").exists():
                # A restart/lease interruption retries the SAME attempt. Its
                # local commits, index and unfinished tests have not necessarily
                # been pushed. Never replace that tree with a fresh clone.
                return await self._resume_workspace(run, attempt, path, branch, origin)
            staging = root / f"{STAGING_PREFIX}{path.name}-{uuid.uuid4().hex[:8]}"
            shutil.rmtree(staging, ignore_errors=True)
            try:
                await self._clone(origin, staging, cwd=root)

                base = await self._default_branch(staging)
                remote_branches = await git("branch", "-r", cwd=staging)
                continued = any(line.strip() == f"origin/{branch}" for line in remote_branches.splitlines())
                if continued:
                    await git("checkout", "-B", branch, f"origin/{branch}", cwd=staging)
                else:
                    await git("checkout", "-B", branch, f"origin/{base}", cwd=staging)
                await git("config", "user.email", "user@example.com", cwd=staging)
                await git("config", "user.name", "fleet", cwd=staging)
                if continued and update_base and not suffix:
                    merged_base = await self._merge_base_branch(staging, branch=branch, base=base)
                initial_head = (await git("rev-parse", "HEAD", cwd=staging)).strip()
                await git("config", "fleet.start-sha", initial_head, cwd=staging)

                if path.exists():
                    shutil.rmtree(path, ignore_errors=True)
                staging.rename(path)
            finally:
                shutil.rmtree(staging, ignore_errors=True)

            dsh_home = root / f"{attempt.id}{suffix}.dsh"
            if dsh_home.exists():
                shutil.rmtree(dsh_home, ignore_errors=True)
            dsh_home.mkdir(parents=True)

        start_sha = (await git("rev-parse", "HEAD", cwd=path)).strip() or None

        if merged_base is not None and merged_base.get("ahead"):
            # Push the merge before the pod starts. Without it the re-run's CI is
            # red for reasons that have nothing to do with the fix — on
            # 2026-09-06 master moved under every held corner PR (coverage-ratchet
            # keys, the lint budget, the security-gates baseline) and each
            # re-attempt read its own change as broken. `_pushed` is deliberately
            # left alone: this push is the sentinel's, not the pod's, and the
            # pod's commits must still go out through `_stage_push`.
            with contextlib.suppress(Exception):
                await git("push", "origin", f"{branch}:{branch}", cwd=path, token=self._git_token())
                merged_base["pushed"] = True

        await self._event(
            EventKind.ATTEMPT_START,
            {
                "stage": "workspace",
                "path": str(path),
                "branch": branch,
                "base": base,
                "continued": continued,
                "start_sha": start_sha,
                "base_merge": merged_base,
            },
        )
        return Workspace(
            path=path,
            branch=branch,
            base=base,
            dsh_home=dsh_home,
            continued=continued,
            start_sha=start_sha,
            base_merge=merged_base,
        )

    async def _resume_workspace(self, run: Run, attempt: Attempt, path: Path, branch: str, origin: str) -> Workspace:
        """Reuse a verified same-attempt checkout without resetting any work."""
        current_branch = (await git("symbolic-ref", "--short", "HEAD", cwd=path)).strip()
        current_origin = (await git("remote", "get-url", "origin", cwd=path)).strip()
        if current_branch != branch or current_origin != origin:
            raise SentinelError(f"preserved workspace {path.name} has a different branch or origin; inspect it")
        base = await self._default_branch(path)
        # Older installations have no marker. Recover the starting head from
        # the daemon's workspace event, never infer it from today's remote tip.
        config = await git("config", "--local", "--list", cwd=path)
        start_sha = next((s.split("=", 1)[1] for s in config.splitlines() if s.startswith("fleet.start-sha=")), None)
        if start_sha is None:
            events = await self.store.list_events(attempt_id=attempt.id, kind=EventKind.ATTEMPT_START, limit=200)
            start_sha = next(
                (
                    e.payload.get("start_sha")
                    for e in events
                    if e.payload.get("stage") == "workspace"
                    and e.payload.get("path") == str(path)
                    and e.payload.get("branch") == branch
                    and e.payload.get("start_sha")
                ),
                None,
            )
        if not start_sha or not re.fullmatch(r"[0-9a-f]{40,64}", start_sha):
            raise SentinelError(f"preserved workspace {path.name} has no recorded starting head; inspect it")
        await git("merge-base", "--is-ancestor", start_sha, "HEAD", cwd=path)
        await git("config", "fleet.start-sha", start_sha, cwd=path)
        dsh_home, archived_dsh_home, archived_sessions = await self._fresh_dsh_home(attempt, path)
        await self._event(
            EventKind.ATTEMPT_START,
            {
                "stage": "workspace",
                "attempt": attempt.id,
                "path": str(path),
                "branch": branch,
                "base": base,
                "continued": True,
                "resumed_local": True,
                "start_sha": start_sha,
                "archived_dsh_home": str(archived_dsh_home) if archived_dsh_home else None,
                "archived_sessions": str(archived_sessions) if archived_sessions else None,
            },
        )
        return Workspace(path=path, branch=branch, base=base, dsh_home=dsh_home, continued=True, start_sha=start_sha)

    async def _fresh_dsh_home(self, attempt: Attempt, path: Path) -> tuple[Path, Path | None, Path | None]:
        """Rebuild template state while archiving session evidence, including shelved retries."""
        dsh_home = path.parent / f"{attempt.id}.dsh"
        # Start with a fresh home, keeping the previous one's *sessions* as
        # history. Merging the template into retained profiles fails on package
        # symlinks (copytree's dirs_exist_ok does not replace existing
        # symlinks). Keeping old session logs here would also bill them again
        # before a new session. Only `sessions/` is archived: the rest of the
        # home is a copy of the template (`profiles/` is a node_modules tree,
        # 20–45 MB), and 443 whole-home archives were 13 GB of the 15 GB
        # `logs` store on 100 (cornerstone/fleet#419).
        archived_dsh_home = None
        archived_sessions = None
        if dsh_home.exists():
            history = path.parent / SESSION_LOG_DIRNAME / f"{attempt.id}-history"
            archived_dsh_home = history / uuid.uuid4().hex
            archived_dsh_home.mkdir(parents=True)
            if (dsh_home / "sessions").is_dir():
                (dsh_home / "sessions").rename(archived_dsh_home / "sessions")
                archived_sessions = archived_dsh_home / "sessions"
            shutil.rmtree(dsh_home, ignore_errors=True)
            current = await self.store.get_attempt(attempt.id)
            if current and current.session_log:
                old_log = Path(current.session_log)
                if old_log.is_relative_to(dsh_home):
                    moved = archived_dsh_home / old_log.relative_to(dsh_home)
                    if moved.exists():
                        await self.store.record_session_log(attempt.id, str(moved))
        dsh_home.mkdir(parents=True, exist_ok=True)
        return dsh_home, archived_dsh_home, archived_sessions

    async def _try_merge(self, path: Path, base: str) -> None:
        """One `git merge --no-edit origin/<base>`; raises `SentinelError` on any failure."""
        await git("merge", "--no-edit", f"origin/{base}", cwd=path)

    async def _merge_base_branch(self, path: Path, *, branch: str, base: str) -> dict[str, Any]:
        """Merge `origin/<base>` into a continued branch before the pod starts (#198).

        A re-attempt inherits a branch that was cut from a base which has since
        moved. The pod then fixes the review's findings, CI runs against the new
        base anyway, and the run is red for something the pod never touched — so
        the merge happens here, once, before any of that.

        A conflict is not a failure of the attempt: the merge is aborted, the
        branch is left exactly as it was, and the fact is recorded so the pod
        (and the next reader of the ledger) knows the base is not underneath it.
        Resolving someone else's conflict is work, and work belongs to the pod.
        """
        before = (await git("rev-parse", "HEAD", cwd=path)).strip()
        out: dict[str, Any] = {"base": base, "merged": False, "conflict": False, "ahead": False, "pushed": False}
        try:
            await self._try_merge(path, base)
        except SentinelError as exc:
            if _shallow_merge_failure(str(exc)) and (path / ".git" / "shallow").exists():
                # The clone is 50 deep and the merge base is older than that, so
                # git cannot see a common ancestor. Deepen once and try again
                # before calling it a conflict — this is history we did not
                # fetch, not history that disagrees.
                with contextlib.suppress(Exception):
                    await git("merge", "--abort", cwd=path)
                try:
                    await git("fetch", "--deepen", "500", "origin", cwd=path, token=self._git_token())
                    await self._try_merge(path, base)
                except SentinelError as deep_exc:
                    exc = deep_exc
                else:
                    after = (await git("rev-parse", "HEAD", cwd=path)).strip()
                    out.update(merged=after != before, ahead=after != before, head=after)
                    return out
            out["conflict"] = True
            out["error"] = str(exc)[:300]
            with contextlib.suppress(Exception):
                await git("merge", "--abort", cwd=path)
            log.warning("merging origin/%s into %s conflicted; the pod inherits an out-of-date base", base, branch)
            return out
        after = (await git("rev-parse", "HEAD", cwd=path)).strip()
        out["merged"] = after != before
        out["ahead"] = out["merged"]
        out["head"] = after
        return out

    async def write_context_pack(
        self,
        run: Run,
        attempt: Attempt,
        ws: Workspace,
        *,
        route: Route | None = None,
        hold_comment: str | None = None,
        hold_source: str = HOLD_SOURCE_REVIEW,
        prompt_path: Path | None = None,
    ) -> Path:
        """Write `CONTEXT.md`: the prompt, the issue, its comments, the route, prior attempts."""
        lines: list[str] = [f"# {run.repo}{run.ref} — attempt {attempt.n} (run {run.id})", ""]
        routine_review = bool(
            self._pod and self._pod.read_only and prompt_path and Path(prompt_path).name == "critic.md"
        )
        report_task = self._deliverable == REPORT_DELIVERABLE
        compact_history = routine_review or report_task
        revision = bool(
            hold_comment and hold_comment.strip() and not report_task and not (self._pod and self._pod.read_only)
        )
        if attempt.n > 1 and not routine_review and not (self._pod and self._pod.read_only):
            wip = await self._wip_carry(run, attempt)
            if wip is not None:
                # The first thing the pod reads, because it changes what the rest
                # of the brief means: this is not a fresh start (cornerstone/fleet#410).
                plan_present = await self.store.acceptance_plan(run.id) is not None
                lines += [
                    f"## Continuing from attempt {wip['n']} — WIP carried",
                    "",
                    f"Attempt {wip['n']} was stopped by `{wip['reason'] or 'its budget'}` with uncommitted work. "
                    "That work is committed as the WIP commit named below on this branch and is already in your "
                    "workspace. **Continue; do not restart.** Treat the tree as a half-finished job: inspect what "
                    "is there, re-derive what remains, and finish the work — do not re-plan from scratch and do "
                    "not discard or rewrite the carried diff.",
                    "",
                    f"- Previous attempt: `{wip['attempt']}` ({wip['status']})",
                    f"- WIP commit: `{wip['sha']}` — `wip: attempt {wip['n']} parked — {wip['reason'] or 'parked'}`",
                    "- Last plan: "
                    + (
                        "the acceptance plan in this brief is the previous attempt's; it still stands, so check "
                        "its items against the carried tree instead of re-planning."
                        if plan_present
                        else "none was saved; re-derive the plan from the issue and the carried diff before editing."
                    ),
                    "",
                ]
        if report_task:
            lines += [
                "## Task mode: report", "",
                "Carry out the workflow's observations or processing and publish its required report.",
                "Retry instructions below apply to that deliverable. Start the workflow after reading this brief;",
                "inspect repository source only for a specific unresolved question encountered while doing it.",
                "Preserve the workflow's evidence requirements, scenario checks and usage limits.", "",
            ]
        if revision:
            lines += [
                "## Task mode: PR revision",
                "",
                "The implementation has already been written and returned for requested changes.",
                "Continue the existing branch and PR. Inspect the current committed diff below before editing;",
                "the original issue and acceptance plan describe the overall goal, while Findings to address",
                "defines this attempt's remaining work. Preserve changes that already satisfy the requirements.",
                "For each blocking finding, check whether current HEAD still has the problem, then make the",
                "needed correction and test it. If already addressed, cite the current code and test evidence.",
                "An evidence-only hold needs the missing checks recorded, not a new implementation.",
                "Do not recreate the feature, open a replacement PR, or make an empty code change to show activity.",
                "Refresh CI for current HEAD, report finding → change/evidence, and push the existing branch",
                "through the normal verification, CI, and independent review gates again.",
                "The workflow instructions below still apply to scope, tools, tests, evidence, and safety.",
                "",
            ]
        history: list[str] = ["# Automated history (not current instructions)", ""]
        if prompt_path is not None and Path(prompt_path).exists():
            lines += [Path(prompt_path).read_text(encoding="utf-8").strip(), "", "---", ""]

        from fleet.crew import task_context  # noqa: PLC0415

        lines += [task_context(run)]
        if routine_review or revision:
            from fleet.mcp_tools.context import ToolContext
            from fleet.mcp_tools.git_ops import merge_base

            head = (await git("rev-parse", "HEAD", cwd=ws.path)).strip()
            base = await merge_base(
                ToolContext(store=self.store, attempt_id=attempt.id, workdir=ws.path, base=ws.base)
            )
            lines += [
                "## Existing implementation" if revision else "## Review revision", "",
                f"- Branch: `{ws.branch}`", f"- Head: `{head}`", f"- Merge base: `{base or 'unavailable'}`",
            ]
            if revision and self.gitea is not None:
                pr = None
                with contextlib.suppress(Exception):
                    pr = await self.gitea.get_pr_for_branch(run.repo, ws.branch)
                if pr:
                    lines += [f"- Existing PR: {pr.html_url} ({pr.state})"]
                else:
                    lines += ["- PR lookup unavailable; refresh Gitea state before attempting any PR creation."]
            if base:
                diff = await git("diff", "--no-ext-diff", "--no-color", base, head, cwd=ws.path)
                mode = "revision" if revision else "review"
                diff_path = await self._write_generated_context(ws, f".fleet-{mode}-diff-{attempt.id}.patch", diff)
                lines += [
                    f"- Complete committed diff: `{diff_path.name}`",
                    "Read this diff to identify the changed files.",
                ]
            else:
                lines += ["The merge base could not be established; do not approve an unknown comparison."]
            lines.append("")
        issue = None
        comments: list[Any] = []
        # A subject-keyed run has no issue to read (#222); asking Gitea for
        # issue `None` is a 404 the suppressor would hide as "unavailable".
        if self.gitea is not None and run.issue is not None:
            with contextlib.suppress(Exception):
                issue = await self.gitea.get_issue(run.repo, run.issue)
            with contextlib.suppress(Exception):
                comments = list(await self.gitea.list_comments(run.repo, run.issue))

        if issue is not None:
            lines += [f"## Issue: {issue.title}", "", issue.body or "_(no description)_", ""]
            lines += [f"Labels: {', '.join(issue.labels) or '(none)'}", ""]
            from fleet.issue_attachments import stage_issue_attachments
            from fleet.mcp_tools.context import ToolContext

            attachment_ctx = ToolContext(store=self.store, attempt_id=attempt.id, workdir=ws.path)
            lines += await stage_issue_attachments(self.gitea, issue, attachment_ctx)
        else:
            lines += ["## Issue", "", "_(issue body unavailable)_", ""]

        if comments:
            lines += ["## Comments (oldest first)", ""]
            for c in comments:
                comment_lines = [f"**{c.user}** ({c.created_at}):", "", c.body or "", ""]
                # Marked run updates can predate a change of bot identity.
                automated = c.user == self.cfg.gitea.bot_login or (c.body or "").startswith(
                    f"<!-- fleet:run={run.id} -->"
                ) or (c.body or "").startswith(f"<!-- fleet:uitest-report run={run.id} ")
                target = history if compact_history and automated else lines
                target += comment_lines

        instruction = str((run.overrides or {}).get("instruction") or "").strip()
        if instruction:
            # What the person who opened this run asked for, over and above the
            # issue — the `@fleet …` comment the mention trigger read. It goes
            # *above* the route and the history because it is the most recent
            # thing a human said, and it is the thing the pod is answering.
            lines += ["## Operator instruction", "", instruction, ""]

        if route is not None:
            lines += [
                "## Route",
                "",
                f"- workflow: `{route.workflow}`",
                f"- change class: `{route.change_class}`",
                f"- risk: {', '.join(route.risk) or '(none)'}",
                f"- required evidence: {', '.join(route.required_evidence) or '(none)'}",
                f"- decided by: `{route.decided_by}`",
                "",
            ]

        verification = await self._evidence_snapshot(run)
        gaps = [str(g) for g in verification["gaps"]] if verification else []
        if gaps:
            lines += [
                "## Evidence gaps recorded by the verifier",
                "",
                f"Missing, or not bound to the final commit: {', '.join(f'`{g}`' for g in gaps)}.",
                "",
                "The verifier let this branch through to review with these gaps open. To close",
                "one, run the command **after** the last commit on the branch — evidence bound",
                "to an earlier tree does not count: `tests.run` against `base` and against",
                "`branch` for `tests-red-green`, `build.run` for `build-log` — then `git.push`.",
                "",
            ]

        elif verification and verification.get("outcome") == "passed":
            lines += [
                "## Current evidence verification",
                "",
                "The latest verifier check passed: required evidence is present and bound to this revision.",
                "Older comments or review holds about missing evidence are historical; assess the current records.",
                "",
            ]
        elif routine_review and verification:
            lines += [
                "## Current evidence verification",
                "",
                "The verifier did not establish that all required checks passed:",
                str(verification.get("reason") or "No successful verification result is available."),
                "Report this limitation; absence of a named evidence gap is not a passing verification.",
                "",
            ]

        if attempt.area:
            lessons = await self.store.list_recent_lessons(attempt.area, run.repo)
            if lessons:
                lines += [f"## Lessons (area `{attempt.area}`, most recent first)", ""]
                lines += [f"- {e.payload.get('text', '')}" for e in lessons]
                lines.append("")

        prior = [a for a in await self.store.list_attempts(run_id=run.id) if a.n < attempt.n]
        if prior:
            target = history if compact_history else lines
            target += ["## Prior attempts", ""]
            for a in prior:
                head = await self._head_sha_of(a.id)
                target.append(
                    f"- attempt {a.n}: outcome=`{a.outcome or '-'}` failure=`{a.failure_class or '-'}` "
                    f"head=`{head or '-'}` — {a.reason or ''}".rstrip()
                )
            target.append("")

        if run.workflow == "__advisor__":
            from fleet.advice import advice_context

            lines += advice_context(run)

        # Include diagnostics from the failed head, explicitly labelled so a
        # worker refreshes ci.status before planning against a changed branch.
        ci_events = []
        for previous in prior:
            ci_events.extend(await self.store.list_events(attempt_id=previous.id, kind=EventKind.CI, limit=20))
        latest_ci = next(
            (e for e in sorted(ci_events, key=lambda e: e.id, reverse=True) if e.payload.get("diagnostics")), None
        )
        if latest_ci:
            target = history if compact_history else lines
            target += [
                "## CI repair handoff",
                "",
                "Refresh `ci.status` for current HEAD before planning; historical diagnostics follow.",
                "```json",
                json.dumps(latest_ci.payload, indent=2)[:24000],
                "```",
                "",
            ]

        evidence = await self._evidence_so_far(run.id)
        if evidence:
            if compact_history:
                history += ["## Evidence history", "", json.dumps(evidence, indent=2), ""]
                latest = {}
                for e in sorted(evidence, key=lambda e: e["event_id"]):
                    latest[e["type"]] = e  # A newer failure must supersede an older success.
                lines += [
                    "## Latest recorded evidence by kind",
                    "",
                    "These are ledger records, not a substitute for the current verifier result above.",
                    "Artifact paths refer to author workspaces and may not be mounted here. Use current CI",
                    "or a targeted test if needed; do not repeatedly search for an inaccessible host path.",
                    "```json",
                    json.dumps(list(latest.values()), indent=2),
                    "```",
                    "",
                ]
            else:
                lines += ["## Evidence so far", ""]
                lines += [f"- `{e['type']}` ok={e['ok']} {e.get('artifact_path') or ''}".rstrip() for e in evidence]
                lines.append("")

        plan = await self.store.acceptance_plan(run.id)
        if plan:
            lines += [render_plan(plan), ""]

        if hold_comment and report_task:
            lines += ["## Current retry instructions", "", hold_comment, ""]
        elif hold_comment:
            lines += render_findings(hold_comment, source=hold_source)
            lines += ["## Reviewer hold (verbatim)", "", hold_comment, ""]

        if compact_history:
            history_mode = "report" if report_task else "review"
            history_path = await self._write_generated_context(
                ws, f".fleet-{history_mode}-history-{attempt.id}.md", "\n".join(history)
            )
            lines += [
                "## Historical reference",
                "",
                f"Prior automated comments, attempts, CI diagnostics and evidence: `{history_path.name}`.",
                "Consult it for a specific unresolved question; do not replay old repair instructions.",
                "The issue, human comments, operator instruction, current verification, acceptance plan",
                "and any current reviewer hold remain in this brief.",
                "",
            ]

        lines += [
            "## Rules",
            "",
            f"- Branch `{ws.branch}` is yours; it is based on `{ws.base}`.",
            "- Never write to: " + ", ".join(self.cfg.fences_for(run.repo) or ["(nothing fenced)"]),
            "- Do not write `closes #N` in commits or the PR; the sentinel rewrites it to `refs #N`.",
            "- If the issue is wrong or unsafe, decline with `**DECLINED:** <why>` rather than guessing.",
            "- If the task is real but beyond what you can do well, reject with `**REJECT:** <why>` and say "
            "what tier or human it needs; it will be escalated, not thrown away.",
            "",
        ]
        text = "\n".join(lines)
        path = ws.path / "CONTEXT.md"
        tracked = await git("ls-files", "--", path.name, cwd=ws.path)
        if tracked.strip() or path.is_symlink():
            path = ws.path / f".fleet-context-{attempt.id}.md"
        if path.is_symlink():
            raise SentinelError("generated context path is a symlink")
        return await self._write_generated_context(ws, path.name, text)

    async def _write_generated_context(self, ws: Workspace, name: str, text: str) -> Path:
        path = ws.path / name
        if path.is_symlink() or (await git("ls-files", "--", name, cwd=ws.path)).strip():
            raise SentinelError(f"generated context path is source or a symlink: {name}")
        # Generated prompts must not enter a product commit or dirty a review.
        exclude_name = (await git("rev-parse", "--git-path", "info/exclude", cwd=ws.path)).strip()
        exclude = Path(exclude_name)
        if not exclude.is_absolute():
            exclude = ws.path / exclude
        exclude.parent.mkdir(parents=True, exist_ok=True)
        existing = exclude.read_text() if exclude.exists() else ""
        entry = f"/{path.name}"
        if entry not in existing.splitlines():
            exclude.write_text(existing.rstrip("\n") + "\n" + entry + "\n")
        path.write_text(text, encoding="utf-8")
        return path

    async def _evidence_gaps(self, run: Run) -> list[str]:
        snapshot = await self._evidence_snapshot(run)
        return [str(g) for g in snapshot["gaps"]] if snapshot else []

    async def _evidence_snapshot(self, run: Run) -> dict[str, Any] | None:
        """The evidence kinds the newest `verify` event on this run left open.

        The critic needs them because it is the check that the change is
        evidenced, and the next fix pod needs them because closing the gap is
        the work a held review asks for (#241).
        """
        for ev in await self.store.list_run_events(run.id, kind=EventKind.VERIFY, limit=50):
            gaps = ev.payload.get("gaps")
            if isinstance(gaps, list):
                return ev.payload
        return None

    def dsh_template_home(self, profile: str = DSH_PROFILE) -> Path | None:
        """The shared profile home copied into a disposable attempt."""
        if profile == "open-design":
            return Path(self.cfg.open_design.template_home)
        config = self.cfg.harness.dsh
        raw = ((config.headless_template_home if profile == DSH_PROFILE else "") or config.template_home).strip()
        return Path(raw) if raw else None

    def require_dsh_plugins(self, profile: str = DSH_PROFILE) -> None:
        """Fail closed unless the template home can actually serve a dsh pod.

        fleet-mcp reaches dsh as an instance of `@deepseek-ai/dsh-mcp-client`,
        and that package has to be installed into the profile **once**, as root,
        with pnpm on PATH — it is provisioning, not something an attempt can do
        for itself. Without it the pod starts, finds no `git.commit`/`ask`/
        `eject` tools, and burns its whole wall budget writing prose nobody can
        act on. That is the runner's ground being wrong, so it is a `harness`
        failure and it never consumes an attempt.
        """
        template = self.dsh_template_home(profile)
        if template is None:
            raise SentinelError(
                "harness.dsh.template_home is empty: a dsh pod has no profile to copy; "
                "point it at the template home built by deploy/bootstrap-ct.sh"
            )
        if not template.is_dir():
            raise SentinelError(
                f"dsh template home {template} does not exist; run deploy/bootstrap-ct.sh on this node to build it"
            )
        if not has_mcp_client_plugin(template, profile):
            cfg = self.cfg.harness.dsh
            raise SentinelError(
                f"{MCP_CLIENT_PACKAGE} is not installed in {profile_dir(template, profile)} "
                f"(no node_modules entry and not in its package.json): fleet-mcp would be "
                f"invisible to the pod. Fix on this node with: "
                f"DSH_HOME={template} {cfg.node} {cfg.bin} plugin --profile {profile} "
                f"add {MCP_CLIENT_PACKAGE}   (needs pnpm; deploy/bootstrap-ct.sh does it)"
            )

    async def write_dsh_home(
        self,
        ws: Workspace,
        attempt: Attempt,
        model: ModelRef,
        profile: str = DSH_PROFILE,
        run: Run | None = None,
        server: McpServer | None = None,
        *,
        allow_subagents: bool = True,
    ) -> Path:
        """Build this attempt's `DSH_HOME` from the template and the **lease's** model.

        Three files make a working home, and only the first two are ours:

        * the template's `profiles/<profile>/` (plugin bundles, the mcp-client
          package) copied in, because a profile is provisioning and a pod may
          not mutate the shared one;
        * `settings.yaml`, keyed by **plugin id** — `llm-pi-ai` owns the
          provider route, `agent-default-model` owns what an agent starts on.
          The old flat `model`/`provider`/`permission_mode`/`mcpServers` keys
          belong to no plugin and were silently discarded (#18);
        * `profiles/<profile>/cordis.patch.yml`, which is the only way to add
          the fleet-mcp server — it carries this attempt's id, workdir and
          pg_url, so it cannot be baked into the shared template.

        The model name and endpoint come from `ModelRef` (i.e. from the lease
        row), never from `config.models`: a pod must be able to be moved onto a
        different model by the control plane without a config edit.

        `served_name`, not `name`: dsh sends this straight to the endpoint as
        the OpenAI `model` field, and a per-deployment row name (`…@a`) is a
        fleet-side key the server would 404 on.
        """
        dsh_cfg = self.cfg.harness.dsh
        template = self.dsh_template_home(profile)
        if template is not None and template.is_dir():
            # Bootstrap/smoke runs can leave logs in the shared template.
            # An attempt must neither inherit that conversation nor bill it.
            shutil.copytree(
                template,
                ws.dsh_home,
                dirs_exist_ok=True,
                symlinks=True,
                ignore=lambda directory, names: ["sessions"] if Path(directory) == template else [],
            )

        route = provider_route(model)
        image_limits = dsh_cfg.headless_max_request_images
        image_limit = image_limits.get(model.name, image_limits.get(model.group_name or model.served_name))
        settings: dict[str, Any] = {
            DSH_LLM_PLUGIN: {
                "providers": {
                    route: {
                        "apiKeyEnv": MODEL_API_KEY_ENV,
                        "api": "openai-completions",
                        "baseURL": model.endpoint,
                        # A quiet reasoning stream is dropped by LiteLLM/vLLM
                        # long before the pod is actually stuck. This is the
                        # only place the value has any effect: DSH_STREAM_IDLE_MS
                        # is read by nothing (#18).
                        "streamIdleTimeoutMs": int(dsh_cfg.stream_idle_ms),
                        **({"maxRequestImages": image_limit}
                           if profile == DSH_PROFILE and dsh_cfg.headless_bin and image_limit is not None else {}),
                        "compat": dict(DSH_COMPAT),
                        **self._dsh_reasoning(),
                        "models": [self._dsh_model_entry(model)],
                    }
                }
            },
            DSH_DEFAULT_MODEL_PLUGIN: {"provider": route, "model": model.served_name},
        }
        path = ws.dsh_home / "settings.yaml"
        path.write_text(yaml.safe_dump(settings, sort_keys=False), encoding="utf-8")
        self.write_mcp_patch(ws, attempt, profile, run, server)
        if profile == DSH_PROFILE:
            self.write_headless_delegation_patch(ws, allow_subagents=allow_subagents)
        self.write_dsh_policy_patch(ws, profile, self._pod)
        from fleet.dsh_doctor import write_telemetry_patch

        write_telemetry_patch(ws.dsh_home, profile, dsh_cfg.telemetry)

        # The ledger records the effort the pod *actually* ran at, from the same
        # value that reached its settings file. `stamp_attempt` coalesces, so an
        # earlier stamp from admission (`Reconcile._ledger_keys`) still wins —
        # they are the same number, and this covers the paths admission does not
        # walk (the critic, an interactive pod).
        effort = self.reasoning_effort()
        if effort:
            with contextlib.suppress(Exception):
                await self.store.stamp_attempt(attempt.id, effort=effort)
        return path

    @staticmethod
    def write_headless_delegation_patch(ws: Workspace, *, allow_subagents: bool = True) -> None:
        """Headless dsh exits at parent idle: children must return within its turn.

        Disable background execution at the native tool boundary for both
        spawn and fork. The tool waits for its result and rejects an explicit
        background request; this is enforced by dsh, not prompt advice.
        A default critic disables both tools entirely to remain one reviewer.
        Interactive profiles retain their background/continuation behavior.
        """
        path = profile_dir(ws.dsh_home, DSH_PROFILE) / CORDIS_PATCH_NAME
        patch = yaml.safe_load(path.read_text()) or []
        for identity, provider, tool in (
            ("tool-subagent", "spawn", "subagent"),
            ("tool-subagent-fork", "fork", "subagent_fork"),
        ):
            matching = [op for op in patch if op.get("id") == identity]
            config = {k: v for op in matching for k, v in op.get("config", {}).items()}
            # Preserve other operator fields while replacing duplicate overrides.
            entry = {k: v for op in matching for k, v in op.items()}
            if not allow_subagents:
                entry["disabled"] = True
            patch = [op for op in patch if op.get("id") != identity]
            # Cordis replaces config instead of merging it with the base
            # bundle, so retain the required route and distinct tool name.
            patch.append(
                {
                    **entry,
                    "id": identity,
                    "config": {
                        "provider": provider,
                        "toolName": tool,
                        **config,
                        "enableRunInBackground": False,
                    },
                }
            )
        path.write_text(yaml.safe_dump(patch, sort_keys=False), encoding="utf-8")

    def write_dsh_policy_patch(self, ws: Workspace, profile: str, pod: PodSpec | None) -> None:
        """Apply `pod.dsh` knobs onto this attempt's cordis patch.

        Compaction, native bash and subagents are dsh-base plugins. Claude Code
        ultrareview ignores this file (it uses `native_tools`); a local Qwen
        clone of the same conductor still needs `subagent` mounted, which is
        why review YAML sets `dsh.subagents` instead of disabling it.
        """
        knobs = getattr(pod, "dsh", None)
        if knobs is None:
            return
        path = profile_dir(ws.dsh_home, profile) / CORDIS_PATCH_NAME
        patch: list[Any] = []
        if path.is_file():
            loaded = yaml.safe_load(path.read_text(encoding="utf-8")) or []
            if isinstance(loaded, list):
                patch = loaded

        def upsert(identity: str, op: dict[str, Any]) -> None:
            nonlocal patch
            patch = [row for row in patch if not (isinstance(row, dict) and row.get("id") == identity)]
            patch.append(op)

        compaction = knobs.compaction
        if compaction is False:
            upsert(DSH_COMPACTION_ID, {"id": DSH_COMPACTION_ID, "config": {"auto": False}})
        elif isinstance(compaction, dict):
            upsert(DSH_COMPACTION_ID, {"id": DSH_COMPACTION_ID, "config": dict(compaction)})

        if knobs.subagents == 0:
            for identity, provider, tool in zip(
                DSH_SUBAGENT_IDS, ("spawn", "fork"), ("subagent", "subagent_fork"), strict=True
            ):
                upsert(
                    identity,
                    {
                        "id": identity,
                        "disabled": True,
                        "config": {
                            "provider": provider,
                            "toolName": tool,
                            "enableRunInBackground": False,
                        },
                    },
                )

        if knobs.native_bash is False:
            upsert(DSH_BASH_ID, {"id": DSH_BASH_ID, "disabled": True})

        if knobs.extra_instruction_files is not None:
            matching = [row for row in patch if isinstance(row, dict) and row.get("id") == DSH_INSTRUCTIONS_ID]
            entry = {k: v for row in matching for k, v in row.items()}
            config = {k: v for row in matching for k, v in row.get("config", {}).items()}
            # Cordis replaces the base config; maxBytes is required by the
            # plugin. Keep the shipped allowance and all operator overrides.
            config = {"maxBytes": 65536, **config, "instructionFileCandidates":
                      list(dict.fromkeys(["AGENTS.md", *knobs.extra_instruction_files]))}
            upsert(DSH_INSTRUCTIONS_ID, {**entry, "id": DSH_INSTRUCTIONS_ID, "config": config})

        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(patch, sort_keys=False), encoding="utf-8")

    def reasoning_effort(self) -> str:
        """The level this pod runs at, or `""` to emit neither key.

        `pod.effort` overrides `harness.effort` so a review stage can be `low`
        while fix stays `medium`. Validated in config against dsh's
        `THINKING_LEVELS`, because a level dsh does not know registers no
        adapter at all: the pod dies with `NO_ADAPTER: no adapter registered
        for provider "<route>"`, not with anything that names the setting.
        """
        pod_effort = (getattr(self._pod, "effort", None) or "").strip()
        if pod_effort:
            return pod_effort
        return (self.cfg.harness.effort or "").strip()

    def _dsh_reasoning(self) -> dict[str, Any]:
        """The provider-level `reasoning:` key — the one that *selects* a level."""
        effort = self.reasoning_effort()
        return {DSH_REASONING_KEY: effort} if effort else {}

    def _dsh_model_entry(self, model: ModelRef) -> dict[str, Any]:
        """One `providers.<route>.models[]` entry: the served id, and the levels offered.

        `served_name`, not `name`: dsh sends this straight to the endpoint as the
        OpenAI `model` field, and a per-deployment row key (`…@a`) 404s there.
        """
        # dsh gates read_image on the exact route's declared input. A custom
        # served name has no catalog entry to inherit, so omitting this made
        # even verified vision endpoints appear text-only (corner#1683).
        # Explicit text also prevents an endpoint without vision capability
        # from inheriting image support from a similarly named catalog model.
        entry: dict[str, Any] = {
            "id": model.served_name,
            "input": ["text", "image"] if "vision" in model.caps else ["text"],
        }
        window = getattr(getattr(self._pod, "dsh", None), "context_window", None)
        if window is not None:
            entry["contextWindow"] = min(window, model.ctx_tokens) if model.ctx_tokens > 0 else window
        if self.reasoning_effort():
            entry[DSH_REASONING_EFFORTS_KEY] = {lv: lv for lv in self.cfg.harness.effort_levels}
        return entry

    def pod_env(self, ws: Workspace, attempt: Attempt, run: Run | None = None) -> dict[str, str]:
        """Everything `ToolContext.from_env` and `_gitea_from_env` read (spec §6).

        A live pod proved what happens when this is only the first three: it
        fixed the bug, committed, ran the tests red then green and pushed —
        and then `gitea.pr.open` answered "needs a branch (set FLEET_BRANCH)"
        and `gitea.comment` answered "no gitea client configured". The work was
        done and unreachable.

        `FLEET_FENCES` is not optional either. Without it the tool server falls
        back to a config file it cannot find from the workspace, and the
        packaged default fence list is *empty* — every pod would run with no
        fences at all, which is the one guard §4.5 is built on.
        """
        # Imported here, not at module scope: `mcp_tools.git_ops` imports this
        # module, so the arrow only goes one way at import time.
        from fleet.mcp_tools.context import (  # noqa: PLC0415
            ENV_ATTEMPT,
            ENV_BASE,
            ENV_BRANCH,
            ENV_FENCES,
            ENV_GITEA_TOKEN,
            ENV_GITEA_URL,
            ENV_ISSUE,
            ENV_PG_URL,
            ENV_REPO,
            ENV_WORKDIR,
        )

        env = {
            ENV_ATTEMPT: attempt.id,
            ENV_WORKDIR: str(ws.path),
            ENV_PG_URL: self.cfg.pg_url,
            ENV_BRANCH: ws.branch,
            ENV_BASE: ws.base,
            ENV_GITEA_URL: self.cfg.gitea.url,
            ENV_FENCES: ",".join(self.cfg.fences_for(run.repo if run is not None else "")),
        }
        if run is not None:
            env[ENV_REPO] = run.repo
            if run.issue is not None:
                env[ENV_ISSUE] = str(run.issue)
        token = self.cfg.gitea.token()
        if token:
            # The bot token the gitea tools authenticate with. It reaches the
            # child through the plugin config because dsh-mcp-client scrubs the
            # ambient environment; the pod is exactly who this token is for.
            env[ENV_GITEA_TOKEN] = token
        return env

    def write_mcp_patch(
        self,
        ws: Workspace,
        attempt: Attempt,
        profile: str = DSH_PROFILE,
        run: Run | None = None,
        server: McpServer | None = None,
    ) -> Path:
        """Declare fleet-mcp as a `dsh-mcp-client` instance in the profile's cordis patch.

        A bare `{id, name, config}` object is rejected (`patch: entry "mcp-fleet"
        not found`) — a *new* plugin instance has to arrive through
        `insert: EntryOptions[]`, so the file is a list of patch operations and
        ours is one `insert:` among however many the template already had.
        Rewritten rather than appended when it is already there, so a continued
        attempt does not accumulate stale copies of itself.
        """
        # `transport` is the *discriminator* of dsh-mcp-client's config union, and
        # the two arms accept disjoint keys — `command`/`args`/`env`/`cwd` for
        # stdio, `url`/`headers` for streamable-http. Mixing them fails
        # validation, and omitting the discriminator makes the plugin load,
        # register nothing, and report no error: the pod then has dsh's built-ins
        # and none of fleet's tools. Verified against the installed package's
        # schema on the node, not inferred.
        if server is not None:
            config: dict[str, Any] = {
                "transport": MCP_HTTP_TRANSPORT,
                "serverName": MCP_SERVER_NAME,
                "url": server.url,
                # The whole point of #51: the pod is handed a bearer good for one
                # attempt instead of `FLEET_PG_URL` and the bot's Gitea token.
                # Every pod shares the bridge, so without this one pod could
                # drive another's tool server.
                "headers": {"Authorization": f"Bearer {server.token}"},
            }
        else:
            cmd = mcp_command()
            config = {
                "transport": MCP_TRANSPORT,
                "serverName": MCP_SERVER_NAME,
                "command": cmd[0],
                "args": cmd[1:],
                "cwd": str(ws.path),
                "env": self.pod_env(ws, attempt, run),
            }
        config["toolCallTimeoutMs"] = MCP_TOOL_TIMEOUT_MS
        # Fail loudly: a bridge that cannot start is the runner's ground being
        # wrong (failure_class=harness, no attempt consumed), not a pod that
        # should carry on with no way to commit anything.
        config["failOnStartupError"] = True
        entry = {"id": MCP_INSTANCE_ID, "name": MCP_CLIENT_PACKAGE, "config": config}
        root = profile_dir(ws.dsh_home, profile)
        root.mkdir(parents=True, exist_ok=True)
        path = root / CORDIS_PATCH_NAME
        existing: list[Any] = []
        if path.is_file():
            with contextlib.suppress(OSError, yaml.YAMLError):
                loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    existing = [op for op in loaded if not _inserts_instance(op, MCP_INSTANCE_ID)]
        patch = [*existing, {"insert": [entry]}]
        path.write_text(yaml.safe_dump(patch, sort_keys=False), encoding="utf-8")
        return path

    async def publish(self, result: SentinelResult) -> SentinelResult:
        """Push the branch, rewriting `closes #N` in every unpushed commit first.

        Called by the reconcile loop once the verify gates pass; a harness that
        pushed through `hooks.push` has already been through the same path.
        """
        ws = self._workspace
        if ws is None or not ws.path.exists():
            raise SentinelError("no workspace to publish")
        sha = await self._push(ws)
        if result.evidence_provenance and sha != result.head_sha:
            from fleet.evidence import provenance

            final = await asyncio.to_thread(
                provenance, ws.path, ws.base, "", self.cfg.sandbox.docker_bin, self.cfg.sandbox.evidence_image()
            )
            if all(final.get(k) == result.evidence_provenance.get(k) for k in ("base_sha", "tree_sha")):
                # _push can rewrite commit messages (closes -> refs), retaining
                # exactly the files already verified in this environment.
                binding = {**result.evidence_provenance, "head_sha": sha}
                seen = set()
                for event in await self.store.list_events(
                    attempt_id=result.attempt_id, kind=EventKind.EVIDENCE, limit=500
                ):
                    kind = event.payload.get("type")
                    if kind in seen:
                        continue
                    seen.add(kind)
                    if event.payload.get("provenance") == result.evidence_provenance:
                        await self.store.add_event(
                            result.attempt_id,
                            EventKind.EVIDENCE,
                            {
                                **event.payload,
                                "provenance": binding,
                                "bound_from": event.id,
                            },
                        )
                result.evidence_provenance = binding
        result.pushed = True
        result.head_sha = sha
        return result

    def keep_session_log(self, ws: Workspace) -> Path | None:
        """Copy this attempt's dsh session log out of the home that is about to be deleted.

        The session log is the only record of what a pod spent and how its turns
        were shaped (`fleet dsh-usage` reads it). Cleanup and the pruner both
        remove the `DSH_HOME` that holds it, which is why no successful pod log
        has ever survived on the shadow node. Copying is best-effort: losing a
        log must never fail an attempt that otherwise worked.
        """
        try:
            source = newest_session_log(ws.dsh_home)
            if source is None:
                return None
            dest_dir = Path(self.cfg.node.workdir) / SESSION_LOG_DIRNAME
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest = dest_dir / f"{ws.path.name}{''.join(source.suffixes)}"
            shutil.copy2(source, dest)
            return dest
        except Exception as exc:  # noqa: BLE001 - evidence, not the attempt
            log.warning("could not keep the session log for %s: %s", ws.path.name, exc)
            return None

    async def cleanup(self, *, pushed: bool, protect: Iterable[Path] = ()) -> None:
        """Drop this attempt's workspace when it is no longer needed, then prune the rest."""
        ws = self._workspace
        keep_paths = {Path(p) for p in protect}
        if ws is not None:
            self.keep_session_log(ws)
        # In-memory sentinels do not cover paused attempts or jobs resumed after
        # a daemon restart, so the trees a pod may still be writing to come from
        # the durable ledger. That is the *owning* states plus live leases — not
        # every non-terminal attempt: a pushed branch lives on the forge, and
        # the merge checklist reads a frozen checkout of the PR head when it
        # needs a tree (cornerstone/fleet#419, undoing #349's retention).
        try:
            owners = await workspace_owners(self.store)
        except Exception as exc:  # noqa: BLE001 - preserve work when its ownership cannot be established
            log.warning("workspace cleanup skipped: lifecycle ledger unavailable: %s", exc)
            return
        keep_paths.update(protected_workspaces(self.cfg.node.workdir, owners))
        if ws is not None and pushed and ws.path not in keep_paths:
            shutil.rmtree(ws.path, ignore_errors=True)
            shutil.rmtree(ws.dsh_home, ignore_errors=True)
        prune_workspaces(
            Path(self.cfg.node.workdir),
            keep=self.cfg.node.keep_workspaces,
            # A live attempt is younger than its own wall budget, so this is the
            # bound that keeps hygiene from deleting a running pod's tree.
            min_age_s=self.cfg.budgets.per_run.wall_s,
            # The log store is a file store, not an attempt: pruning it would
            # delete exactly the evidence cleanup just took the trouble to keep.
            # `WORKSPACE_NAME_RE` already refuses it by name; this is the second
            # lock on the same door, and cheap.
            protect=keep_paths
            | {Path(self.cfg.node.workdir) / SESSION_LOG_DIRNAME}
            | ({ws.path} if ws is not None and not pushed else set()),
        )

    @property
    def workspace(self) -> Workspace | None:
        return self._workspace

    # ----------------------------------------------------------------- internals

    def _reset(self, attempt: Attempt) -> None:
        self._attempt_id = attempt.id
        self._workspace = None
        self._fences = []
        self._fence_trips = 0
        self._declined_reason = None
        self._ejected = False
        self.ejected = False
        self._ui_terminal_reported = False
        self._commits = 0
        self._pushed = False
        self._evidence = []
        self._tokens = 0
        self._tokens_live = 0
        self._stop = None
        self._sandbox = None
        self._mcp = None
        self._deliverable = None
        self._pod = None

    @property
    def fences(self) -> list[str]:
        """The fence list this attempt runs under (`fences.default` + its repo's).

        `run_attempt` fills it in; the fallback is the global default, so a hook
        driven outside a run is fenced rather than fenceless.
        """
        return self._fences or self.cfg.fences_for("")

    def _hooks(self, attempt: Attempt, ws: Workspace) -> SentinelHooks:
        return SentinelHooks(
            commit=lambda message, paths=None: self._hook_commit(ws, message, paths),
            push=lambda: self._push(ws),
            ask=lambda summary, options=None, q_class="clarify", ttl_s=None, category="other": self._hook_ask(
                attempt, summary, options, q_class, ttl_s, category
            ),
            eject=lambda reason: self._hook_eject(reason),
            record_evidence=lambda etype, ok=True, artifact_path=None: self._hook_evidence(etype, ok, artifact_path),
            add_tokens=lambda tokens_in=0, tokens_out=0, tokens_cache=0: self._hook_tokens(
                attempt, tokens_in, tokens_out, tokens_cache
            ),
            workdir=ws.path,
            attempt_id=attempt.id,
        )

    async def _on_heartbeat(self) -> None:
        """The harness reporting that it is alive; also the stall clock's reset."""
        self._last_activity = time.monotonic()

    async def _heartbeat_loop(self, attempt: Attempt) -> None:
        """Renew the lease three times per TTL — the sentinel beats, not the harness.

        A store error is *not* a lost lease: a Postgres blip that let this task
        die would leave the harness running with nobody renewing, the lease
        silently expiring, and the loop free to re-admit the attempt underneath
        a pod that is still working. So transient errors are retried, and only
        an unbroken run of them longer than the TTL — by which point the lease
        really is gone — stops the attempt.
        """
        interval = self.lease.heartbeat_interval_s
        failed_since: float | None = None
        while True:
            await asyncio.sleep(interval)
            try:
                expires = await self.lease.heartbeat(attempt.id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - a blip must not silently stop the beat
                now = time.monotonic()
                failed_since = now if failed_since is None else failed_since
                log.warning("heartbeat for %s failed: %s", attempt.id, exc)
                if now - failed_since >= self.lease.ttl_s:
                    self._kill(LeaseLost(f"lease could not be renewed for {attempt.id}: {exc}"))
                    return
                continue
            failed_since = None
            if expires is None:
                self._kill(LeaseLost(f"lease lost for {attempt.id}"))
                return

    async def _watchdog(self, attempt: Attempt) -> None:
        """Enforce wall clock, tokens and stall (spec §4.4).

        The clocks are local and free, so they are read every tick. The pause
        flag is a database round trip: at the 0.2 s tick that was five queries
        a second per running pod, forever. It is polled on its own slower clock
        instead, and a store error there is logged and retried rather than left
        to kill this task — a watchdog that dies stops enforcing `wall_s`, which
        is the one thing standing between a wedged pod and an unbounded run.
        """
        last_policy_check = 0.0
        while True:
            await asyncio.sleep(WATCHDOG_INTERVAL_S)
            now = time.monotonic()
            if self._limits.wall_s and now - self._started > self._limits.wall_s:
                self._kill(BudgetExceeded(f"wall clock exceeded: {self._limits.wall_s}s"))
                return
            used = self._tokens + (self._tokens_live if getattr(self, "_enforce_usage", False) else 0)
            if self._limits.tokens and used > self._limits.tokens:
                self._kill(BudgetExceeded(f"token budget exceeded: {used} > {self._limits.tokens}"))
                return
            if self._limits.stall_s and now - self._last_activity > self._limits.stall_s:
                self._kill(Stalled(f"no activity for {self._limits.stall_s}s"))
                return
            # A terminal suite's table will not move: post it now, on the
            # host, instead of leaving the report to a pod that keeps asking
            # the browser for refused work (cornerstone/fleet#390). The check
            # is a local file read every tick; the Gitea work happens only
            # once the file says the suite is terminal.
            await self._ui_terminal_report(attempt)
            if now - last_policy_check < POLICY_POLL_S:
                continue
            last_policy_check = now
            try:
                policy = await self.store.get_policy(attempt.id)
                current = await self.store.get_attempt(attempt.id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - the clocks above must keep running
                log.warning("policy poll for %s failed: %s", attempt.id, exc)
                continue
            # A pod blocked on `ask` is not stalled: the MCP `await_answer` loop
            # polls the store for up to the question TTL (hours) and writes
            # nothing the stall clock can see, so every unanswered question used
            # to end as `no activity for 900s` fifteen minutes in — 102 of 104
            # stall kills on 2026-09-11 (fleet#300). The wait is visible in the
            # ledger as `needs_answer`; hold the clock while it says so.
            self._waiting_on_answer = current is not None and current.state is State.NEEDS_ANSWER
            if self._waiting_on_answer:
                self._last_activity = now
            from fleet.crew import crew_blocker  # noqa: PLC0415

            run = await self.store.get_run(attempt.run_id)
            blocker = await crew_blocker(self.store, run) if run else None
            if policy.paused or blocker:
                # A pause stops the turn; it does not judge it. `Paused` is what
                # keeps the ending out of the failure classes that consume an
                # attempt or park a run.
                self._kill(Paused(INTERRUPT_PAUSED_REASON))
                return

    async def _ui_terminal_report(self, attempt: Attempt) -> None:
        """Post the persisted table the moment the suite has no walkable scenario left.

        A terminal suite is one whose rows are all verdicts the tools will not
        replace — a pass, a fail, a skip, or a block the dependency graph
        wrote; `uitest.start` refuses to re-run any of them, so the table
        cannot move. The 2026-09-12 native run is the defect this exists for
        (cornerstone/fleet#390): both cases had terminal verdicts, the pod
        kept burning tokens on refused browser work, and the table never
        reached the issue because posting it was still the model's job.
        Posting it here costs no tokens, cannot depend on another model
        response, and is idempotent with the pod's own `uitest.report` (the
        marker is per run and attempt).
        """
        if self._deliverable != REPORT_DELIVERABLE or self._ui_terminal_reported:
            return
        if self.gitea is None or self._workspace is None:
            return
        try:
            report = load_report(report_path(self._workspace.path))
        except Exception:  # noqa: BLE001 - a damaged progress file is not a verdict
            return
        if report is None or report.pending():
            return  # the suite can still walk; the table is not done
        try:
            run = await self.store.get_run(attempt.run_id)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - the clocks above must keep running
            return
        if run is None or run.issue is None:
            return
        outcome = await self._publish_ui_report(
            self._workspace, run, "the suite is terminal: every scenario has a verdict"
        )
        if outcome is not None:
            # The table is on the issue (just posted, or already there): the
            # watchdog has done its job for this attempt and stops re-checking
            # the file every tick. A swallowed publish failure stays `None`
            # and retries on the next tick.
            self._ui_terminal_reported = True

    def _kill(self, reason: SentinelError) -> None:
        """Stop the harness with a recorded cause (so cancellation is not mistaken for shutdown)."""
        if self._stop is not None:
            return
        self._stop = reason
        task = self._run_task
        if task is not None and not task.done():
            task.cancel()

    async def _finish(
        self,
        attempt: Attempt,
        ws: Workspace,
        result: HarnessResult | None,
        exc: BaseException | None,
        duration: float,
        read_only: bool = False,
        harness_name: str = "harness",
        run: Run | None = None,
    ) -> SentinelResult:
        """Turn (result | exception) into the one shape the loop consumes."""
        commits = await self._count_commits(ws)
        self._commits = commits
        head = await self._head(ws)
        pushed_sha, pr_opened, evidence_seen = await self._work_seen(attempt.id)
        # The remote already has exactly what is on the branch, so `_stage_push`
        # has nothing left to push: a pod that ran `git.push` itself must not be
        # pushed a second time. New commits after that push leave the shas
        # different, and the publish still happens.
        already_pushed = self._pushed or (pushed_sha is not None and head is not None and pushed_sha == head)
        tokens_in = result.tokens_in if result else 0
        tokens_out = result.tokens_out if result else 0
        tokens_cache = result.tokens_cache if result else 0
        tokens_total = tokens_in + tokens_out + tokens_cache + self._tokens + self._tokens_live

        if result is not None and (tokens_in or tokens_out or tokens_cache):
            await self.store.add_tokens(
                attempt.id, tokens_in, tokens_out, tokens_cache, input_weight=self.cfg.budgets.input_weight
            )

        # The transcript path outlives the pod; the ledger keeps it so the TUI's
        # `t` key can tail it after the workspace is gone (issue 13).
        if result is not None and result.session_log:
            await self.store.record_session_log(attempt.id, result.session_log)

        out = SentinelResult(
            attempt_id=attempt.id,
            outcome=Outcome.ERROR,
            tokens_in=tokens_in,
            tokens_out=tokens_out,
            tokens_cache=tokens_cache,
            commits=commits,
            head_sha=head,
            pushed=already_pushed,
            workspace=ws.path,
            branch=ws.branch,
            evidence=list(self._evidence),
            session_log=result.session_log if result else None,
            summary=result.summary if result else "",
        )

        from fleet.evidence import provenance

        # The container is gone by now (`stop_sandbox` runs before `_finish`),
        # which is exactly why the image comes from configuration: the digest no
        # longer depends on whether the pod is still up (#258).
        out.evidence_provenance = await asyncio.to_thread(
            provenance,
            ws.path,
            ws.base,
            self._sandbox.id if self._sandbox else "",
            self.cfg.sandbox.docker_bin,
            self.cfg.sandbox.evidence_image(),
        )

        if run and run.overrides.get("crew_inputs") and exc is None:
            from fleet.crew import verify_inputs  # noqa: PLC0415

            try:
                await verify_inputs(run, ws)
            except Exception as integration_error:  # noqa: BLE001 - task must finish the integration
                out.failure_class = FailureClass.TASK
                out.reason = f"integration incomplete: {integration_error}"[:500]
                return out
        await self._record_lesson(attempt, result)

        if self._declined_reason is not None:
            out.outcome = Outcome.DECLINED
            out.reason = self._declined_reason[:500]
            await self._event(EventKind.ATTEMPT_END, {"outcome": "declined", "reason": out.reason})
            return out

        interrupt = self._interrupt_reason(result, exc)
        if interrupt is not None:
            return await self._interrupted(out, interrupt, result, tokens_total)

        if exc is not None:
            fc, reason = self._classify_stop(exc, tokens_total, duration)
            if isinstance(exc, BudgetExceeded):
                # The wall-clock or token budget killed the pod mid-turn: the
                # tree may hold an hour of work the attempt never committed.
                # Commit it as a WIP and push it so the superseding attempt
                # continues the branch instead of starting from base
                # (cornerstone/fleet#410). Best effort — the recorded ending is
                # unchanged by whether the carry landed.
                await self._carry_wip(attempt, ws, run, reason, read_only=read_only)
            if fc is not None and self.shutting_down:
                # A failure recorded while the daemon is going down says nothing
                # about the task: the pod was stopped mid-turn.
                return await self._interrupted(out, INTERRUPT_SHUTDOWN_REASON, result, tokens_total)
            # An exception that carried no message is the commonest failure
            # there is and the least sayable one: `_classify_stop` renders it as
            # "RuntimeError:", which is not empty but says nothing and hashes
            # the same for every sighting. Give it a verdict instead.
            if not str(exc).strip():
                reason = stage_reason(
                    "harness", fc, exit_code=result.exit_code if result else None, detail=type(exc).__name__
                )
            out.failure_class = fc
            out.outcome = Outcome.ERROR
            out.reason = reason[:500]
            out.error_text = f"{type(exc).__name__}: {exc}"
            await self._event(
                EventKind.FAILURE,
                {"failure_class": str(fc) if fc else None, "reason": out.reason, "error": out.error_text[:500]},
            )
            return out

        assert result is not None
        out.outcome = result.outcome
        if result.outcome is Outcome.DECLINED:
            out.reason = result.summary[:500] or "declined"
            return out
        if result.outcome is Outcome.REJECTED:
            # "This is real work and I am not the model for it" (docs/AUTOMATIONS.md
            # §4). It is not a failure of anything, so `failure_class` stays NULL:
            # nothing is fingerprinted, nothing parks on a repeat, and the loop is
            # free to escalate. The reason is the *stripped* prose — a rejection is
            # read by a human deciding whether to pay for Opus, and the tail of a
            # think stream is not an argument.
            out.reason = (strip_reasoning(result.summary) or result.summary or "").strip()[:500] or "rejected"
            await self._event(EventKind.ATTEMPT_END, {"outcome": "rejected", "reason": out.reason})
            return out
        if result.outcome is Outcome.INTERRUPTED:
            out.failure_class = FailureClass.INFRA
            out.reason = result.summary[:500] or "interrupted"
            out.error_text = out.reason
            return out

        final_message = (result.summary or "").strip()
        # Proof this turn was alive, for a harness that reports no token usage.
        # dsh has no usage envelope, so `tokens_total` is legitimately 0 on a
        # session that committed, pushed and opened a PR.
        produced_output = bool(
            final_message or commits > 0 or already_pushed or pr_opened or evidence_seen or self._evidence
        )

        if self._deliverable == REPORT_DELIVERABLE:
            return await self._finish_report(
                out, attempt, result, duration=duration, produced_output=produced_output, tokens_total=tokens_total
            )

        if commits == 0 and not read_only:
            settled = await self._already_fixed(attempt, ws, run, out)
            if settled is not None:
                return settled

        if (
            commits == 0
            and not already_pushed
            and not pr_opened
            # The fallback is "put the question on the issue", so it needs one.
            # A subject-keyed run has nowhere to post and no human watching it.
            and run is not None
            and run.issue is not None
            and not await self._asked_a_question(attempt.id)
            and looks_like_options_in_prose(final_message)
        ):
            # The pod had a question and wrote it down instead of calling `ask`,
            # so nothing was recorded and nobody was asked. Re-running it only
            # buys the same paragraph again (13 of 14 parked attempts on
            # 2026-09-04), so this declines — and the prose goes on the issue,
            # where a human can answer it.
            out.outcome = Outcome.DECLINED
            out.reason = ASKED_IN_PROSE_REASON
            await self._post_prose_question(run, attempt, final_message)
            await self._event(
                EventKind.ATTEMPT_END,
                {"outcome": "declined", "reason": out.reason, "final_message": final_message[:2000]},
            )
            return out

        fc = classify(
            exit_code=result.exit_code,
            tokens=tokens_total,
            # A read-only pod (the critic) is *supposed* to produce no commits:
            # judging it by the author's rule would fail every review.
            produced_commits=commits > 0 or read_only,
            duration_s=duration,
            declined=result.outcome is Outcome.DECLINED,
            produced_output=produced_output,
        )
        reason_override = ""
        if fc is FailureClass.TASK:
            # The repo's own test/build command exited 127: the pod image lacks
            # the toolchain, and "no changes produced" is the image's verdict
            # wearing the task's clothes (#90). `harness` never consumes an
            # attempt; a missing binary must not burn one.
            toolchain = await self._toolchain_failure(attempt.id)
            if toolchain is not None:
                fc = FailureClass.HARNESS
                reason_override = toolchain
        if fc is FailureClass.TASK and not await self._did_anything_but_think(attempt.id, final_message, commits):
            # Nothing was said, nothing was called, nothing was written: the turn
            # spent itself thinking. 24 of 28 parked attempts on 2026-09-04 were
            # this, recorded as `task` with the tail of the think stream as the
            # verdict — so an issue nobody had actually attempted was parked as
            # one the agent could not do.
            fc = FailureClass.MODEL
            reason_override = REASONING_ONLY_REASON
        if fc is not None and self.shutting_down:
            # The production shape of this bug: dsh stops after the current tool
            # call and exits 0, so a drained pod reads as `task: no changes
            # produced` (or `model: reasoning only` when it never got past
            # thinking) with a million tokens spent and nothing to show.
            return await self._interrupted(out, INTERRUPT_SHUTDOWN_REASON, result, tokens_total)
        if fc is not None:
            out.failure_class = fc
            out.outcome = Outcome.ERROR
            out.reason = reason_override or failure_reason(
                fc,
                exit_code=result.exit_code,
                harness_name=harness_name,
                summary=final_message,
                output_tail=result.output_tail,
            )
            out.error_text = f"{fc}: {out.reason}"
            await self._event(
                EventKind.FAILURE,
                {
                    "failure_class": str(fc),
                    "reason": out.reason,
                    "commits": commits,
                    "exit_code": result.exit_code,
                    "tokens": tokens_total,
                    # The model's prose belongs in the payload, never in `reason`:
                    # a reason that is the last thing the model happened to say is
                    # a different string every time, which defeats the
                    # fingerprint-twice guard and hides the actual verdict.
                    "final_message": final_message[:2000],
                    # What the *process* printed, which is a different thing and
                    # the only thing there is when a pod dies before it says
                    # anything. Without it a `dsh rc=1` event carries nothing at
                    # all: 379 of them in half an hour on 2026-09-04, one
                    # fingerprint, and no way to see the cause from the ledger.
                    "output_tail": (result.output_tail or "")[:4000],
                },
            )
        return out

    async def _finish_report(
        self,
        out: SentinelResult,
        attempt: Attempt,
        result: HarnessResult,
        *,
        duration: float,
        produced_output: bool,
        tokens_total: int,
    ) -> SentinelResult:
        """Classify a `deliverable: report` attempt (docs/AUTOMATIONS.md §3).

        Success is the *evidence*, not the diff: a `gitea.comment` on the run's
        own issue, or an issue filed. `gitea.comment` is always scoped to the
        run's issue by `mcp_tools.gitea_ops` (it takes the number from the
        attempt's context, never from the pod), so seeing the call is seeing the
        comment land on the right issue.

        A report-shaped attempt that posted nothing still failed — but as `task:
        no report posted`, which says what was missing. Recording it as "no
        changes produced" would be a lie about a workflow that writes no code,
        and it would fingerprint every recap the same way.
        """
        if await self._report_posted(attempt.id):
            gap = await self._ui_report_gap(attempt.id)
            if gap is not None:
                # The report is on the issue — but the persisted suite still
                # carries rows that never ran. A partial run is never a full
                # success, and the run's issue must not close on its strength
                # (cornerstone/fleet#353). The loop parks it; a retry of the
                # suite lands on the same workspace and keeps these rows.
                out.outcome = Outcome.PARTIAL
                out.pushed = True
                if REPORT_EVIDENCE not in out.evidence:
                    out.evidence.append(REPORT_EVIDENCE)
                out.reason = gap
                await self._event(EventKind.EVIDENCE, {"type": REPORT_EVIDENCE, "ok": True, "partial": True})
                await self._event(EventKind.ATTEMPT_END, {"outcome": "partial", "reason": out.reason})
                return out
            out.outcome = Outcome.DONE
            # There is no branch to publish: `_stage_push` (when a report
            # workflow even declares one) must not try.
            out.pushed = True
            if REPORT_EVIDENCE not in out.evidence:
                out.evidence.append(REPORT_EVIDENCE)
            out.reason = "report posted"
            await self._event(EventKind.EVIDENCE, {"type": REPORT_EVIDENCE, "ok": True})
            await self._event(EventKind.ATTEMPT_END, {"outcome": "done", "reason": out.reason})
            return out

        fc = (
            classify(
                exit_code=result.exit_code,
                tokens=tokens_total,
                # The commits rule is the one that does not apply here.
                produced_commits=True,
                duration_s=duration,
                declined=result.outcome is Outcome.DECLINED,
                produced_output=produced_output,
            )
            or FailureClass.TASK
        )
        if self.shutting_down:
            return await self._interrupted(out, INTERRUPT_SHUTDOWN_REASON, result, tokens_total)
        out.failure_class = fc
        out.outcome = Outcome.ERROR
        out.reason = NO_REPORT_REASON if fc is FailureClass.TASK else failure_reason(fc, exit_code=result.exit_code)
        out.error_text = f"{fc}: {out.reason}"
        await self._event(
            EventKind.FAILURE,
            {
                "failure_class": str(fc),
                "reason": out.reason,
                "deliverable": REPORT_DELIVERABLE,
                "exit_code": result.exit_code,
                "tokens": tokens_total,
                "final_message": (result.summary or "")[:2000],
            },
        )
        return out

    async def _report_posted(self, attempt_id: str) -> bool:
        """Did this attempt post a report — a comment on its issue, or a filed issue?"""
        events = await self.store.list_events(attempt_id=attempt_id, kind=EventKind.TOOL_CALL, limit=500)
        if any(e.payload.get("tool") in REPORT_TOOLS and e.payload.get("ok") for e in events):
            return True
        if self._deliverable != REPORT_DELIVERABLE:
            return False
        # The host can post the table without any tool call — the watchdog's
        # terminal publish, an explicit eject, this same fallback. The table's
        # own marker on the issue is authoritative, and one `list_comments`
        # per report-deliverable ending is cheap next to the wrong verdict:
        # a host-posted table must not read as "no report posted"
        # (cornerstone/fleet#390).
        try:
            attempt = await self.store.get_attempt(attempt_id)
            if attempt is None:
                return False
            run = await self.store.get_run(attempt.run_id)
            if run is None or run.issue is None:
                return False
            return await already_published(self.gitea, run.repo, run.issue, attempt_id.split(".", 1)[0], attempt_id)
        except Exception:  # noqa: BLE001 - an unreadable issue is not a "no report" verdict
            return False

    async def _ui_report_gap(self, attempt_id: str) -> str | None:
        """What the posted report is missing, when the persisted suite is not complete.

        Only a UI-suite attempt can answer this: the progress file is written
        by the `uitest.record` tool, and report workflows without one (recap,
        triage, release) read as complete and keep today's behavior.
        """
        if self._deliverable != REPORT_DELIVERABLE or self._workspace is None:
            return None
        try:
            report = load_report(report_path(self._workspace.path))
        except Exception as exc:  # noqa: BLE001 - a damaged progress file is not a verdict
            log.warning("could not read the uitest progress for %s: %s", attempt_id, exc)
            return None
        if report is None or report.is_complete():
            return None
        counts = report.counts()
        recorded = sum(counts.values()) - counts.get("unexecuted", 0) - counts.get("blocked", 0)
        return f"partial report: {recorded} of {len(report.order)} scenarios recorded"

    async def _interrupted(
        self, out: SentinelResult, reason: str, result: HarnessResult | None, tokens_total: int
    ) -> SentinelResult:
        """Record an ending fleet caused: `infra`, un-fingerprinted, same `n`.

        It is not a verdict on the task, the model or the runner. `infra` is
        what keeps the attempt (it never consumes an `n`); `interrupted` is what
        keeps it out of the fingerprint/park machinery, because ten pods stopped
        by one restart all produce the same text.
        """
        out.outcome = Outcome.INTERRUPTED
        out.failure_class = FailureClass.INFRA
        out.interrupted = True
        out.reason = reason[:500]
        out.error_text = reason
        await self._event(
            EventKind.FAILURE,
            {
                "failure_class": str(FailureClass.INFRA),
                "reason": out.reason,
                "interrupted": True,
                "exit_code": result.exit_code if result else None,
                "tokens": tokens_total,
            },
        )
        return out

    async def _asked_a_question(self, attempt_id: str) -> bool:
        """Did this attempt open a question at all — answered, expired or still open?"""
        return bool(await self.store.list_events(attempt_id=attempt_id, kind=EventKind.QUESTION, limit=1))

    async def _toolchain_failure(self, attempt_id: str) -> str | None:
        """The `toolchain missing in pod image` reason, if a pod command hit it (#90).

        `tests.run` / `build.run` record a 127 as a harness failure at the time
        it happens; this is what keeps the attempt-level verdict from reading
        that same 127 as `task` — a pod whose suite could not even start did
        not fail the task, it ran on an image that lacked the toolchain.
        """
        events = await self.store.list_events(attempt_id, kind=EventKind.TOOL_CALL, limit=500)
        return toolchain_failure_in(e.payload for e in events)

    async def _did_anything_but_think(self, attempt_id: str, final_message: str, commits: int) -> bool:
        """Did this turn leave anything behind other than its own reasoning?

        A message with the `<think>` blocks and `dsh: reasoning:` lines taken out
        is the only part a human was ever addressed with; a tool call is the only
        other mark a pod can leave from inside the sandbox.
        """
        if commits > 0 or strip_reasoning(final_message):
            return True
        return bool(await self.store.list_events(attempt_id=attempt_id, kind=EventKind.TOOL_CALL, limit=1))

    async def _already_fixed(
        self, attempt: Attempt, ws: Workspace, run: Run | None, out: SentinelResult
    ) -> SentinelResult | None:
        """The branch already carries the fix, so this pod had nothing to write.

        A pod that reads the branch, runs the suite, finds it green and stops is
        *correct*. It was scored `task: no changes produced`, fingerprinted and
        parked — burning an attempt and parking a run with nothing wrong with it
        (6de5.3 on bugfix-testbed#30, and every stale issue would do the same:
        cornerstone/fleet#93).

        Three facts have to hold together, because any one of them alone is a
        different situation: no commits *this* attempt (the caller's check), the
        branch ahead of its base (someone wrote the fix), and the last
        `tests.run against=branch` green (it works). A branch equal to its base
        with no commits is still `task: no changes produced` — nothing has been
        fixed there.

        An open PR sends the attempt on to the normal `verify → push → ci →
        review` walk instead of declining: the fix deserves the critic even
        though this pod did not write it. `None` means "not this case", and the
        caller carries on classifying.
        """
        branch_green = await self._branch_tests_green(attempt.id)
        if not branch_green:
            from fleet.evidence import latest_prior, reusable

            # A previous attempt can already have verified these exact inputs.
            # A newer red test in this attempt always overrides that history.
            tested_here = any(
                e.payload.get("tool") == "tests.run" and e.payload.get("against", "branch") == "branch"
                for e in await self.store.list_events(attempt_id=attempt.id, kind=EventKind.TOOL_CALL, limit=500)
            )
            if not tested_here:
                latest = (await latest_prior(self.store, attempt)).get("tests-red-green")
                branch_green = latest is not None and reusable(latest.payload, out.evidence_provenance)
            if not branch_green:
                return None
        ahead = await self._commits_ahead_of_base(ws)
        if ahead <= 0:
            return None

        pr = await self._open_pr_for_branch(run, ws)
        branch = ws.branch or "?"
        if pr is not None:
            out.outcome = Outcome.DONE
            out.branch_commits = ahead
            # The remote is already at this head; `_stage_push` must not try to
            # publish a branch nobody changed.
            out.pushed = pr.head_sha == out.head_sha
            out.reason = f"{ALREADY_FIXED_REASON} {branch} (tests green) — {pr.html_url} goes to review"[:500]
            await self._event(
                EventKind.ATTEMPT_END,
                {"outcome": "done", "reason": out.reason, "already_fixed": True, "pr": pr.number, "ahead": ahead},
            )
            return out

        out.outcome = Outcome.DECLINED
        out.reason = f"{ALREADY_FIXED_REASON} {branch} (tests green)"[:500]
        await self._post_already_fixed(run, attempt, branch, ahead)
        await self._event(
            EventKind.ATTEMPT_END,
            {"outcome": "declined", "reason": out.reason, "already_fixed": True, "ahead": ahead},
        )
        return out

    async def _branch_tests_green(self, attempt_id: str) -> bool:
        """Did the last `tests.run against=branch` of this attempt pass?

        The *last* one, not any one: a pod that fixed a red suite and re-ran it
        has the same event history as one that broke a green suite, in the other
        order.
        """
        for ev in await self.store.list_events(attempt_id=attempt_id, kind=EventKind.TOOL_CALL, limit=500):
            payload = ev.payload
            if str(payload.get("tool")) != "tests.run":
                continue
            if str(payload.get("against") or "branch") != "branch":
                continue
            return bool(payload.get("passed"))
        return False

    async def _commits_ahead_of_base(self, ws: Workspace) -> int:
        """Commits the branch carries over its base — whoever wrote them.

        Deliberately not `_count_commits`, which measures *this attempt's* work
        from the head it started on. The question here is about the branch.
        """
        if not ws.base:
            return 0
        try:
            out = await git("rev-list", "--count", f"origin/{ws.base}..HEAD", cwd=ws.path)
        except SentinelError:
            return 0
        try:
            return int(out.strip() or 0)
        except ValueError:
            return 0

    async def _open_pr_for_branch(self, run: Run | None, ws: Workspace) -> Any:
        """The open PR for this branch, or None — including when Gitea is down."""
        if run is None or self.gitea is None or not ws.branch:
            return None
        try:
            pr = await self.gitea.get_pr_for_branch(run.repo, ws.branch)
        except Exception as exc:  # noqa: BLE001 - the verdict must not depend on Gitea
            log.warning("could not look up a PR for %s: %s", ws.branch, exc)
            return None
        if pr is None or pr.merged or str(pr.state) != "open":
            return None
        return pr

    async def _post_already_fixed(self, run: Run | None, attempt: Attempt, branch: str, ahead: int) -> None:
        """Say on the issue where the fix is, since nobody opened a PR for it."""
        if run is None or self.gitea is None:
            return
        commits = "commit" if ahead == 1 else "commits"
        body = (
            f"Attempt `{attempt.id}` found this already fixed: branch `{branch}` is {ahead} {commits} ahead of "
            f"`{run.repo}`'s base and its tests pass, so there was nothing left to write. The attempt was "
            f"declined rather than failed — no attempt was burned and the run is not parked.\n\n"
            f"There is no open pull request for `{branch}`; opening one sends it to review."
        )
        try:
            await self.gitea.comment(run.repo, run.issue, body, marker=f"fleet:run={run.id}")
        except Exception as exc:  # noqa: BLE001 - as above
            log.warning("could not post the already-fixed note for %s: %s", attempt.id, exc)

    async def _post_prose_question(self, run: Run | None, attempt: Attempt, prose: str) -> None:
        """Put a prose-only question on the issue, so a human sees what was asked.

        Best effort by design: a Gitea outage must not change how the attempt is
        classified — the verdict is already written to the ledger either way.
        """
        if run is None or self.gitea is None or not prose.strip():
            return
        quoted = "\n".join(f"> {line}" for line in strip_reasoning(prose)[:2000].splitlines())
        body = (
            f"Attempt `{attempt.id}` ended with a question written into its final message instead of a call to "
            f"the `ask` tool, so no question was ever opened and nothing was changed. It has been declined rather "
            f"than retried — a re-run produces the same paragraph.\n\n"
            f"**What it asked:**\n\n{quoted}\n\n"
            f"Answering here (or editing the issue) unblocks the next attempt."
        )
        try:
            await self.gitea.comment(run.repo, run.issue, body, marker=f"fleet:run={run.id}")
        except Exception as exc:  # noqa: BLE001 - the verdict does not depend on Gitea being up
            log.warning("could not post the prose question for %s: %s", attempt.id, exc)

    def _interrupt_reason(self, result: HarnessResult | None, exc: BaseException | None) -> str | None:
        """Why this ending was fleet stopping the pod, or `None` if it was not.

        Three sightings of the same thing, and all three have to be caught here
        or the ending is scored against the task:

        * `Interrupted` / `Paused` — the sentinel itself pulled the plug;
        * `rc == -15 / 143` — systemd SIGTERMs the whole control group, so the
          pod can die before the drain flag is even set. SIGKILL (`-9`/137) is
          deliberately **not** here: that is an OOM or a hard kill, which is a
          real `infra` failure and stays bounded by the same-`n` retry cap.

        The drain flag itself is *not* read here, because it must not swallow a
        pod that genuinely landed inside the drain window: `_finish` applies it
        only to endings that were about to be recorded as a failure.
        """
        if isinstance(exc, Interrupted):
            return str(exc) or INTERRUPT_SHUTDOWN_REASON
        if isinstance(exc, Paused):
            return INTERRUPT_PAUSED_REASON
        rc = result.exit_code if result is not None else None
        if rc is not None and rc in (-15, 143):
            return f"{INTERRUPT_SHUTDOWN_REASON} (harness killed by SIGTERM, rc={rc})"
        return None

    def _classify_stop(self, exc: BaseException, tokens: int, duration: float) -> tuple[FailureClass | None, str]:
        if isinstance(exc, Stalled):
            return FailureClass.HARNESS, str(exc)
        if isinstance(exc, BudgetExceeded):
            return FailureClass.TASK, str(exc)
        if isinstance(exc, LeaseLost):
            return FailureClass.INFRA, str(exc)
        if isinstance(exc, Paused | Interrupted):
            # Belt and braces: `_finish` returns before this for both, but a
            # future caller must never score a pod fleet stopped as a failure.
            return FailureClass.INFRA, str(exc)
        if isinstance(exc, QuestionTimeout):
            return None, str(exc)
        if isinstance(exc, SentinelError):
            return FailureClass.HARNESS, str(exc)
        return classify(exc=exc, tokens=tokens, duration_s=duration), f"{type(exc).__name__}: {exc}"

    # ------------------------------------------------------------------- hooks

    async def _hook_commit(self, ws: Workspace, message: str, paths: Sequence[str] | None) -> str | None:
        """Commit through the fence and the closes-strip.

        The fence is checked against what git **stages**, never against the
        pathspec the agent handed us. `git add -- onto` and `git add -- .` are
        not fenced paths by name, and they stage every fenced file underneath.
        """
        await self._on_heartbeat()
        requested = [str(p) for p in paths] if paths else []
        escaping = [p for p in requested if _escapes_workdir(p)]
        if escaping:
            await self._fence_trip(escaping)

        # Stage first, then judge the result: the index is the only honest
        # answer to "what is this commit about to contain".
        if requested:
            await git("add", "--", *requested, cwd=ws.path)
        else:
            await git("add", "-A", cwd=ws.path)
        staged = await self._staged_paths(ws)
        fenced = [p for p in staged if is_fenced(p, self.fences)]
        if fenced:
            # Unstage before refusing, so a tripped fence does not leave a
            # poisoned index for the next commit to pick up.
            with contextlib.suppress(SentinelError):
                await git("reset", "--quiet", cwd=ws.path)
            await self._fence_trip(fenced)

        clean = strip_closes(message)
        await git("commit", "-m", clean, cwd=ws.path)
        sha = await self._head(ws)
        self._commits += 1
        await self._event(
            EventKind.TOOL_CALL,
            {
                "tool": "git.commit",
                "ok": True,
                "sha": sha,
                "message": clean[:200],
                "stripped": clean != message,
                # The changed-file set the `no_overlap` merge gate reads
                # (§6a): same data the MCP `git.commit` tool already records.
                "paths": staged,
            },
        )
        return sha

    async def _hook_ask(
        self,
        attempt: Attempt,
        summary: str,
        options: Sequence[str] | None,
        q_class: str,
        ttl_s: int | None,
        category: str = "other",
    ) -> str:
        """Block the harness on a human answer; the attempt shows `needs_answer`."""
        # Same resolver as the MCP path: a pod cannot shorten its own question
        # below `questions.min_ttl_s` and park itself (cornerstone/fleet#75).
        ttl_requested, ttl = self.cfg.questions.ttl_for(ttl_s)
        # Whatever state the pod was in is restored on the answer: a review pod
        # that asks a question goes back to `review`, not to `running`.
        current = await self.store.get_attempt(attempt.id)
        resume_state = current.state if current is not None else State.RUNNING
        # One transaction: nobody ever sees an open question whose attempt is
        # not yet `needs_answer`, or the other way round.
        async with self.store.transaction():
            qid = await self.store.open_question(
                attempt.id,
                {
                    "summary": summary,
                    "options": list(options or []),
                    "class": q_class,
                    "category": category,
                    "ttl_s": ttl,
                    "ttl_requested": ttl_requested,
                    "ttl_effective": ttl,
                },
            )
            await self.store.update_attempt_state(
                attempt.id, State.NEEDS_ANSWER, reason=f"asked {qid}: {summary}"[:500]
            )
        deadline = time.monotonic() + ttl
        while time.monotonic() < deadline:
            await self._on_heartbeat()
            answer = await self._answer_for(qid)
            if answer is not None:
                await self.store.update_attempt_state(attempt.id, resume_state)
                return answer
            current = await self.store.get_attempt(attempt.id)
            if current is None or current.state not in (State.NEEDS_ANSWER, State.RUNNING):
                raise QuestionTimeout(f"question {qid} closed while waiting ({current.state if current else '?'})")
            await asyncio.sleep(ASK_POLL_S)
        raise QuestionTimeout(f"question {qid} unanswered after {ttl}s")

    async def _fence_trip(self, fenced: Sequence[str]) -> None:
        """Record a fence trip and refuse; the second one declines the attempt."""
        self._fence_trips += 1
        listed = ", ".join(fenced)
        # Which *pattern* caught it, not just which path: "forbidden_path:
        # src/fleet/sandbox.py" is what sent #102 looking for a bug in the
        # matcher with nothing to go on. The MCP path already reports this.
        matched = [hit for p in fenced if (hit := fence_hit(p, self.fences)) is not None]
        await self._event(
            EventKind.TOOL_CALL,
            {
                "tool": "git.commit",
                "ok": False,
                "error": "forbidden_path",
                "paths": list(fenced),
                "fence": matched[0] if matched else None,
                "fences": sorted(set(matched)),
                "trip": self._fence_trips,
            },
        )
        if self._fence_trips >= 2:
            self._declined_reason = f"forbidden_path: {listed}"
            self._kill(FenceViolation(self._declined_reason))
        raise FenceViolation(f"forbidden_path: {listed}")

    async def _hook_eject(self, reason: str) -> None:
        self._declined_reason = reason
        await self._event(EventKind.TOOL_CALL, {"tool": "eject", "ok": True, "reason": reason[:500]})
        self._ejected = True

    async def _hook_evidence(self, etype: str, ok: bool, artifact_path: str | None) -> None:
        await self._on_heartbeat()
        if ok:
            self._evidence.append(etype)
        await self._event(EventKind.EVIDENCE, {"type": etype, "ok": bool(ok), "artifact_path": artifact_path})

    async def _hook_tokens(self, attempt: Attempt, tokens_in: int, tokens_out: int, tokens_cache: int) -> None:
        self._tokens += int(tokens_in) + int(tokens_out) + int(tokens_cache)
        await self.store.add_tokens(
            attempt.id,
            int(tokens_in),
            int(tokens_out),
            int(tokens_cache),
            input_weight=self.cfg.budgets.input_weight,
        )

    def _usage_reporter(self, attempt: Attempt) -> Callable[[int, int, int], Awaitable[None]]:
        """The `on_usage` a harness gets: each live sample lands on the ledger as it happens.

        A `budget` event per sample is what makes tokens/min, the pod row's `↓`
        and budget→eod move while a pod is still working (cornerstone/fleet#179).
        Before this the whole bill landed once, in `_finish`, and a pod that ran
        for a day and a half under two GPUs at 100% never showed a token.

        The samples stay *out of* `self._tokens`, which the watchdog holds
        against `limits.tokens`. That cap was written while nothing fed it (#80):
        it counts every request's full re-sent prompt with cache=0, and at the
        measured ~200K tokens/min per pod the default 2M would end every pod ten
        minutes in. Making it live is a decision about what the cap should
        count, not a side effect of a graph starting to move.

        A store error propagates: the harness does not commit the sample and
        offers the same delta again, so a blip delays a number, never loses it.
        """

        async def report(tokens_in: int, tokens_out: int, tokens_cache: int) -> None:
            await self.store.add_tokens(
                attempt.id,
                int(tokens_in),
                int(tokens_out),
                int(tokens_cache),
                input_weight=self.cfg.budgets.input_weight,
            )
            self._tokens_live += int(tokens_in) + int(tokens_out) + int(tokens_cache)

        return report

    # -------------------------------------------------------------------- git

    async def _push(self, ws: Workspace) -> str | None:
        """Rewrite `closes #N` out of every unpushed commit, then push the branch."""
        await self._strip_closes_in_range(ws)
        await git("push", "-u", "origin", f"{ws.branch}:{ws.branch}", cwd=ws.path, token=self._git_token())
        sha = await self._head(ws)
        self._pushed = True
        await self._event(EventKind.PUSH, {"branch": ws.branch, "sha": sha})
        return sha

    async def _needs_strip(self, ws: Workspace, rng: str) -> bool:
        """Does any commit in `rng` still carry a close keyword?

        Raises rather than answering "no" when git cannot be read: an unreadable
        log is an infrastructure failure, and treating it as "nothing to strip"
        pushes unrewritten `closes #N` to the remote, where Gitea closes the
        issue on merge behind fleet's back. Withhold the push instead.
        """
        log_out = await git("log", "--format=%H%x00%B%x01", rng, cwd=ws.path)
        return any(CLOSES_RE.search(entry.split("\x00", 1)[-1]) for entry in log_out.split("\x01") if entry.strip())

    async def _strip_closes_in_range(self, ws: Workspace) -> None:
        """Rewrite commit messages that would close an issue on merge, then verify."""
        base_ref = await self._upstream_ref(ws)
        rng = f"{base_ref}..HEAD" if base_ref else "HEAD"
        if not await self._needs_strip(ws, rng):
            return
        env = {**os.environ, "FILTER_BRANCH_SQUELCH_WARNING": "1"}
        # The filter runs in a subshell, so the rewrite is this interpreter
        # re-invoked with `CLOSES_RE` handed to it — never a second transcription
        # of the pattern that can fall out of step with the one above.
        code = (
            "import re,sys;"
            f"sys.stdout.write(re.sub({CLOSES_RE.pattern!r}, "
            "lambda m: 'refs'+m.group(2)+m.group(3), sys.stdin.read(), flags=re.I))"
        )
        script = f"{shlex.quote(sys.executable)} -c {shlex.quote(code)}"
        await git("filter-branch", "-f", "--msg-filter", script, rng, cwd=ws.path, env=env)
        if await self._needs_strip(ws, rng):
            # The rewrite reported success and changed nothing we can see. Do not
            # push on the strength of a filter we cannot confirm ran.
            raise SentinelError(f"closes-strip did not take on {ws.branch}; refusing to push")
        await self._event(EventKind.PUSH, {"branch": ws.branch, "closes_stripped": True})

    async def _upstream_ref(self, ws: Workspace) -> str | None:
        for ref in (f"origin/{ws.branch}", f"origin/{ws.base}"):
            try:
                await git("rev-parse", "--verify", ref, cwd=ws.path)
            except SentinelError:
                continue
            return ref
        return None

    async def _clone(self, origin: str, into: Path, *, cwd: Path) -> None:
        """`git clone` into `into`, with this sentinel's credential."""
        await shallow_clone(origin, into, cwd=cwd, token=self._git_token())

    async def _default_branch(self, path: Path) -> str:
        try:
            head = await git("symbolic-ref", "--short", "refs/remotes/origin/HEAD", cwd=path)
            return head.strip().split("/", 1)[-1] or self.base_branch
        except SentinelError:
            return self.base_branch

    async def _head(self, ws: Workspace) -> str | None:
        try:
            return (await git("rev-parse", "HEAD", cwd=ws.path)).strip()
        except SentinelError:
            return None

    async def _changed_paths(self, ws: Workspace) -> list[str]:
        """Every path the working tree touches, one file per entry.

        `-uall` matters: plain `--porcelain` collapses a new directory to a
        single `?? .gitea/` entry, which matches no fence, while `git add -A`
        happily stages every fenced file underneath it. `-z` avoids git's
        C-quoting, so a path with a quote or a newline in it is still compared
        against the fence as its real name.
        """
        out = await git("status", "--porcelain=v1", "-uall", "-z", cwd=ws.path)
        fields = [f for f in out.split("\0") if f]
        paths: list[str] = []
        index = 0
        while index < len(fields):
            entry = fields[index]
            index += 1
            if len(entry) < 4:
                continue
            status, path = entry[:2], entry[3:]
            paths.append(path)
            if "R" in status or "C" in status:
                # With -z a rename/copy is two records: the new name, then the old.
                if index < len(fields):
                    paths.append(fields[index])
                    index += 1
        return [p for p in paths if p]

    async def _staged_paths(self, ws: Workspace) -> list[str]:
        """What is in the index right now — the fence's actual subject."""
        out = await git("diff", "--cached", "--name-only", "-z", cwd=ws.path)
        return [p for p in out.split("\0") if p]

    async def _count_commits(self, ws: Workspace) -> int:
        """Commits *this attempt* added, counted from the head it started on.

        Not from `origin/<branch>`: `git push` moves that remote-tracking ref, so
        a pod that pushed its own work through `fleet-mcp` — the normal shape of
        a dsh turn — measured as zero commits and was scored as having produced
        nothing at all.
        """
        base_ref = ws.start_sha or await self._upstream_ref(ws)
        if base_ref is None:
            return 0
        try:
            out = await git("rev-list", "--count", f"{base_ref}..HEAD", cwd=ws.path)
        except SentinelError:
            return 0
        return int(out.strip() or 0)

    async def _carry_wip(
        self, attempt: Attempt, ws: Workspace, run: Run | None, reason: str, *, read_only: bool
    ) -> str | None:
        """Commit and push the workspace as a WIP commit so the next attempt continues it.

        Called only on a budget kill (wall clock, tokens): that is the ending
        where the pod is torn down mid-turn and the tree holds work the attempt
        never committed. A stall or a crash retries the *same* attempt `n` on
        the same tree (`_resume_workspace`), and a normal publish already
        pushed the work — for those there is nothing to carry.

        The WIP commit must not launder a fenced write: whatever the pod
        touched under a fence stays in the working tree and out of the commit,
        exactly as `_hook_commit` would refuse it. The generated brief and its
        side files ride neither: committing `CONTEXT.md` would make the next
        attempt's brief land in a renamed file instead of the one the pod reads
        first. `--no-verify` on purpose — a WIP is a durability record, not a
        claim, and hooks exist to gate work the pod stood behind.

        Everything here is best effort: a carry failure degrades to the old
        behaviour (the work stays on the node and dies with the workspace) and
        never changes the ending the attempt already earned.
        """
        if read_only or run is None or ws is None:
            return None
        try:
            dirty = await self._changed_paths(ws)
            ahead = False
            upstream = await self._upstream_ref(ws)
            if upstream is not None:
                ahead = int((await git("rev-list", "--count", f"{upstream}..HEAD", cwd=ws.path)).strip() or 0) > 0
            if not dirty and not ahead:
                return None
            await git("add", "-A", cwd=ws.path)
            staged = await self._staged_paths(ws)
            excluded = [
                p
                for p in staged
                if is_fenced(p, self.fences) or p == "CONTEXT.md" or p.startswith(".fleet-")
            ]
            if excluded:
                with contextlib.suppress(SentinelError):
                    await git("reset", "--quiet", "--", *excluded, cwd=ws.path)
                staged = [p for p in staged if p not in excluded]
            if not staged and not ahead:
                return None
            committed = False
            if staged:
                await git("commit", "--no-verify", "-m", f"wip: attempt {attempt.n} parked — {reason}", cwd=ws.path)
                committed = True
            await git("push", "origin", f"{ws.branch}:{ws.branch}", cwd=ws.path, token=self._git_token())
            sha = await self._head(ws)
            if not sha:
                return None
            await self._event(
                WIP_CARRIED_EVENT,
                {
                    "sha": sha,
                    "branch": ws.branch,
                    "reason": reason[:200],
                    "committed": committed,
                    "excluded": excluded[:50],
                },
            )
            log.info(
                "attempt %s: WIP carried as %s (%s; %d path(s) left out)",
                attempt.id,
                sha[:8],
                reason[:80],
                len(excluded),
            )
            return sha
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a carry failure degrades, never blocks the ending
            log.warning("could not carry WIP for %s: %s", attempt.id, exc)
            return None

    async def _wip_carry(self, run: Run, attempt: Attempt) -> dict[str, Any] | None:
        """The newest WIP commit an earlier attempt of this run left behind, if any.

        `None` for the ordinary n>1 case — a review hold or a CI failure already
        carried its work through the normal publish, and the brief must not tell
        such a pod it is resuming a half-finished tree. Only a budget kill
        writes the `wip.carried` events this reads, so a hit means the branch
        head is a WIP commit the next author attempt must continue.
        """
        prior = [a for a in await self.store.list_attempts(run_id=run.id) if a.n < attempt.n]
        for a in reversed(prior):
            for ev in await self.store.list_events(attempt_id=a.id, kind=WIP_CARRIED_EVENT, limit=5):
                sha = ev.payload.get("sha")
                if not sha:
                    continue
                return {
                    "attempt": a.id,
                    "n": str(a.n),
                    "sha": str(sha),
                    "reason": str(ev.payload.get("reason") or ""),
                    "status": f"outcome=`{a.outcome or '-'}` failure=`{a.failure_class or '-'}`"
                    + (f" — {a.reason}" if a.reason else ""),
                }
        return None

    # ------------------------------------------------------------------ ledger

    async def _event(self, kind: EventKind, payload: dict[str, Any]) -> None:
        await self.store.add_event(self._attempt_id or None, kind, {"attempt": self._attempt_id, **payload})

    async def _record_lesson(self, attempt: Attempt, result: HarnessResult | None) -> None:
        """The attempt's one-line "what was learned", for the next attempt in its area.

        Called once from `_finish`, so it covers every way an attempt can end —
        including the declined-with-reason path — without any branch knowing
        about it. The payload carries the attempt's own `area`; when routing
        has not set one yet it is null, and the pack (which only queries for
        a named area) simply never matches such a lesson.
        """
        if result is None or not result.summary:
            return
        await self._event(LESSON_KIND, {"area": attempt.area, "text": result.summary[:LESSON_TEXT_CHARS]})

    async def _answer_for(self, qid: str) -> str | None:
        """The human's answer to `qid`, or None while there is none.

        The reconcile loop closes a timed-out question by *writing an answer
        event* (`by="fleet:ttl"`, text `"(expired)"`), so that a stale question
        does not stay open forever. That is bookkeeping, not a reply: handing it
        to the pod would resume the harness with the literal string
        `"(expired)"` as the answer to "should I do X?" — a timeout wearing a
        decision's clothes, and the pod acts on it. It reads as no answer here,
        and the waiting loop times out the way it would have anyway.
        """
        # Scoped to this attempt: the unscoped lookup read the newest 200 answer
        # events fleet-wide, so on a busy fleet an answer that had genuinely
        # landed scrolled out of the window and the question "timed out" anyway.
        for ev in await self.store.list_events(attempt_id=self._attempt_id, kind=EventKind.ANSWER, limit=200):
            if ev.payload.get("qid") != qid:
                continue
            if str(ev.payload.get("by") or "") == TTL_ANSWER_BY:
                return None
            return str(ev.payload.get("answer", ""))
        return None

    async def _head_sha_of(self, attempt_id: str) -> str | None:
        for ev in await self.store.list_events(attempt_id=attempt_id, kind=EventKind.PUSH, limit=20):
            sha = ev.payload.get("sha")
            if sha:
                return str(sha)
        return None

    async def _work_seen(self, attempt_id: str) -> tuple[str | None, bool, bool]:
        """`(pushed sha, a PR was opened, evidence was recorded)` from the ledger.

        A real pod drives `git.push`, `gitea.pr.open` and `evidence.record`
        through `fleet-mcp`, which runs in **another process** and writes
        straight to the store. The sentinel's own `_pushed` / `_evidence` flags
        only ever see the in-process hooks the fake harness calls, so for a dsh
        turn the ledger is the only place its work is visible from here.
        """
        pushed_sha = await self._head_sha_of(attempt_id)
        pr_opened = any(
            str(ev.payload.get("tool")) == "gitea.pr.open" and ev.payload.get("ok")
            for ev in await self.store.list_events(attempt_id=attempt_id, kind=EventKind.TOOL_CALL, limit=200)
        )
        evidence = bool(await self.store.list_events(attempt_id=attempt_id, kind=EventKind.EVIDENCE, limit=5))
        return pushed_sha, pr_opened, evidence

    async def _evidence_so_far(self, run_id: str) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for att in await self.store.list_attempts(run_id=run_id):
            for ev in await self.store.list_events(attempt_id=att.id, kind=EventKind.EVIDENCE, limit=50):
                out.append(
                    {
                        "type": ev.payload.get("type", "?"),
                        "ok": ev.payload.get("ok"),
                        "artifact_path": ev.payload.get("artifact_path"),
                        "event_id": ev.id,
                        "attempt": att.id,
                        "cmd": ev.payload.get("cmd"),
                        "provenance": ev.payload.get("provenance"),
                    }
                )
        return out


# ------------------------------------------------------------------ helpers


def accepts_kwarg(run: Callable[..., Any], name: str, *, allow_var_keyword: bool = True) -> bool:
    """Whether a harness's `run` takes the keyword `name` (or `**kwargs`).

    `Harness` is an extension point: adapters live in this repo, in tests, and
    eventually outside both. Adding a parameter to the protocol must not break
    every implementation that has not been updated yet, so the sentinel passes
    `sandbox` (#51) and `on_usage` (#179) the same way it passes `attach` —
    when the object offers it. A harness that does not take one runs on the
    node, or bills at turn end, exactly as it did before.

    `allow_var_keyword` exists for `mcp_env` (#88): only `claude` and `fake`
    declare it, so a `**kwargs` test shim forwarding to any other harness's
    `run` would receive a keyword its target cannot take. For a keyword that
    not every harness declares, `**kwargs` is a pass-through, not a declaration
    — match the name only.
    """
    try:
        params = inspect.signature(run).parameters
    except (TypeError, ValueError):  # builtins, C callables, odd mocks
        return False
    if name in params:
        return True
    return allow_var_keyword and any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


def accepts_sandbox(run: Callable[..., Any]) -> bool:
    """Whether a harness's `run` takes the `sandbox` keyword (#51)."""
    return accepts_kwarg(run, "sandbox")


def gateway_of(subnet: str) -> str:
    """First usable address of `subnet` — the docker bridge's own gateway.

    That address is the only one a container can use to reach a service on its
    host, and docker assigns it to the bridge itself when the network is created
    with an explicit `--subnet`. Deriving it here rather than adding a second
    config key means the two can never disagree.
    """
    from ipaddress import ip_network  # noqa: PLC0415

    return str(next(ip_network(subnet, strict=False).hosts()))


def reserve_mcp_socket(host: str, attempt_id: str) -> socket.socket:
    """Own a free port in the pod bridge range until the child inherits it."""
    offset = abs(hash(attempt_id)) % MCP_PORT_SPAN
    for index in range(MCP_PORT_SPAN):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            listener.bind((host, MCP_PORT_BASE + (offset + index) % MCP_PORT_SPAN))
        except OSError as exc:
            listener.close()
            if exc.errno == errno.EADDRINUSE:
                continue
            raise SentinelError(f"fleet-mcp cannot bind on {host}: {exc}") from exc
        return listener
    raise SentinelError(f"fleet-mcp port range exhausted on {host}: {MCP_PORT_SPAN} ports occupied")


async def wait_for_port(host: str, port: int, *, timeout_s: float, proc: Any | None = None) -> None:
    """Block until something accepts on `host:port`, or give up.

    A server that never comes up must be found here, in provisioning, where it
    classifies as `harness` and costs no attempt — not by a pod burning its wall
    budget discovering it has no tools. If the process died on the way, its
    stderr is the error, because "connection refused" would say nothing.
    """
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc is not None and proc.returncode is not None:
            err = b""
            if proc.stderr is not None:
                with contextlib.suppress(Exception):
                    err = await proc.stderr.read()
            raise SentinelError(
                f"fleet-mcp exited with {proc.returncode} before serving {host}:{port}: "
                f"{err.decode(errors='replace').strip()[:400]}"
            )
        try:
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            await asyncio.sleep(0.1)
            continue
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        return
    raise SentinelError(f"fleet-mcp did not accept a connection on {host}:{port} within {timeout_s}s")


def branch_name(run: Run) -> str:
    """`fix/issue-<N>-<slug>` (spec §4.2), or `extract/<run>-<slug>` (#222).

    A subject-keyed run has no issue to name a branch after, and it never
    pushes one — the checkout exists so an entrypoint has the repo's code to
    run. It still needs a *distinct* name: `attempts_active_branch` is a unique
    index over the branch of every running attempt, so a constant would let one
    extract attempt block every other one on the node.
    """
    if run.issue is None:
        return f"extract/{run.id}-{run.name or 'subject'}"
    slug = run.name or f"issue-{run.issue}"
    return f"fix/issue-{run.issue}-{slug}"


def mcp_command() -> list[str]:
    """How the sentinel spawns `fleet-mcp` (spec §6). Never imported in-process."""
    import sys

    return [sys.executable, "-m", "fleet.mcp_server"]


def default_origin(cfg: Config, repo: str) -> str:
    """Clone URL for a repo: a local base in dev/tests, otherwise plain Gitea.

    The base comes from `FLEET_ORIGIN_BASE` first, then `cfg.origin_base`, so the
    env var still overrides the config key (#6).

    **No credential.** It used to embed the bot token — `https://<token>@host/…`
    — which git then writes verbatim into the clone's `.git/config`. Every
    workspace on the node therefore held a merge-capable Gitea token in
    plaintext, in the one directory that gets bind-mounted into a pod (#51). An
    environment allowlist buys nothing against `cat .git/config`.

    The token now reaches git out of band, through `credential_args`, for the
    two commands that actually talk to the remote.
    """
    base = os.environ.get(ORIGIN_BASE_ENV) or cfg.origin_base
    if base:
        local = Path(base) / f"{repo}.git"
        return str(local if local.exists() else Path(base) / repo)
    return f"{cfg.gitea.url.rstrip('/')}/{repo}.git"


#: How much history a fleet checkout needs. Deep enough that `merge_base`
#: against the default branch resolves for a branch a few days old, shallow
#: enough that cloning `cornerstone/corner` is seconds rather than minutes.
CLONE_DEPTH = "50"


async def shallow_clone(origin: str, into: Path, *, cwd: Path, token: str | None = None) -> None:
    """`git clone` into `into`, telling a dead directory apart from a bad clone.

    A clone killed by SIGTERM (fleetd restarting) reports rc -15, and a clone
    whose tree was deleted under it fails on `.git/shallow.lock`. Neither is the
    attempt's doing, so they are raised as `WorkspaceInterrupted` and the caller
    records them as `infra`.

    Module-level because a workspace is not the only thing that needs a tree:
    the `consolidate` originator (docs/AUTOMATIONS.md §5.7) clones a repo to run
    a detector over it, and a second clone path in the codebase would be a
    second place to get the depth, the credential handling and the interrupted
    -clone classification wrong.
    """
    try:
        await git("clone", "--depth", CLONE_DEPTH, "--no-single-branch", origin, str(into), cwd=cwd, token=token)
    except SentinelError as exc:
        text = str(exc)
        if "(-15)" in text:
            raise WorkspaceInterrupted(f"clone interrupted (fleetd restarting): {text[:200]}") from exc
        if "shallow.lock" in text or "No such file or directory" in text:
            raise WorkspaceInterrupted(f"clone interrupted (its directory went away): {text[:200]}") from exc
        raise


#: Env var the credential helper reads the token out of. Never `GITEA_TOKEN`:
#: that name is already in fleetd's environment, and the helper must fail closed
#: on a caller that did not deliberately pass one.
#: `git -c safe.directory=*` for every host-side git call.
#:
#: fleetd runs as root; a sandboxed workspace is chowned to the pod's uid so
#: the pod can write its own tree (#51). Git then refuses the repo from the
#: host with `fatal: detected dubious ownership`, which broke `git.status`,
#: `git.commit` and the pre-push closes-strip the moment sandboxing was
#: switched on. The check exists to stop you trusting a repo someone else
#: planted; here fleet created the tree itself and handed it over on purpose,
#: so the ownership it is warning about is our own doing.
SAFE_DIRECTORY_ARGS = ("-c", "safe.directory=*")

GIT_TOKEN_ENV = "FLEET_GIT_TOKEN"

#: A git credential helper is invoked with `get`/`store`/`erase`; only `get`
#: wants output. Reading the token from the environment rather than taking it as
#: an argument keeps it out of `/proc/<pid>/cmdline` as well as out of the repo.
CREDENTIAL_HELPER = f'!f() {{ test "$1" = get && printf \'username=oauth2\\npassword=%s\\n\' "${GIT_TOKEN_ENV}"; }}; f'


def credential_args(token: str | None) -> list[str]:
    """`git -c …` flags that authenticate without writing anything to the repo.

    The empty `credential.helper` first is not decoration: it clears any helper
    inherited from system or global config, so the node's own credential store
    can never answer for a fleet push.
    """
    if not token:
        return []
    return ["-c", "credential.helper=", "-c", f"credential.helper={CREDENTIAL_HELPER}"]


def _shallow_merge_failure(text: str) -> bool:
    """Does this merge error read like a truncated history rather than a conflict?"""
    lowered = text.lower()
    return "unrelated histories" in lowered or "shallow" in lowered or "not something we can merge" in lowered


async def git(
    *args: str,
    cwd: Path | str,
    env: dict[str, str] | None = None,
    timeout_s: float = 300.0,
    token: str | None = None,
) -> str:
    """Run one git command, raising `SentinelError` with its stderr on failure.

    `token` authenticates this one invocation out of band: it is handed to a
    credential helper through the environment, so it appears neither in the argv
    nor in the repository's config. Only the two commands that talk to the
    remote — clone and push — pass one.
    """
    if token:
        env = {**(env if env is not None else os.environ), GIT_TOKEN_ENV: token}
    proc = await asyncio.create_subprocess_exec(
        "git",
        *SAFE_DIRECTORY_ARGS,
        *credential_args(token),
        *args,
        cwd=str(cwd),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except (TimeoutError, asyncio.CancelledError) as exc:
        # Leave no orphan behind: a cancelled or timed-out git is killed and
        # reaped here, so the daemon never accumulates half-dead clones.
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        if isinstance(exc, asyncio.CancelledError):
            raise
        raise SentinelError(f"git {' '.join(args)} timed out after {timeout_s}s") from None
    if proc.returncode != 0:
        err = stderr.decode(errors="replace").strip() or stdout.decode(errors="replace").strip()
        raise SentinelError(f"git {' '.join(args[:2])} failed ({proc.returncode}): {err[:400]}")
    return stdout.decode(errors="replace")


def _attempt_unit(name: str) -> str:
    """The attempt id a workspace dir name belongs to.

    `<run>.<n>[.role]` and its `.dsh` home are one unit — the count a `keep`
    or a byte budget must be measured in.
    """
    return name[: -len(".dsh")] if name.endswith(".dsh") else name


def _dir_bytes(path: Path) -> int:
    """Total size of the files under `path` (directory entries do not count)."""
    total = 0
    for sub in path.rglob("*"):
        try:
            if sub.is_file():
                total += sub.stat().st_size
        except OSError:  # noqa: BLE001 - a tree racing deletion is worth ~0
            continue
    return total


def protected_workspaces(workdir: Path | str, attempt_ids: Iterable[str]) -> set[Path]:
    """Every dir under `workdir` a live attempt may still own.

    The clone is `<attempt.id>`, each role tree adds a suffix (`.review`,
    `.adversary`, …) and every one comes with a `.dsh` home. A sweep that
    prunes any of these repeats the #82 data loss, so the sweep passes this
    set in `protect`. Beyond the known suffixes, anything on disk named
    `<attempt.id>.<whatever>` is the attempt's too — a role this code has not
    heard of is still not the sweep's to delete.
    """
    root = Path(workdir)
    ids = {aid for aid in attempt_ids if aid}
    out: set[Path] = set()
    for aid in ids:
        out.add(root / aid)
        out.add(root / f"{aid}.dsh")
        for suffix in WORKSPACE_ROLE_SUFFIXES:
            out.add(root / f"{aid}{suffix}")
            out.add(root / f"{aid}{suffix}.dsh")
    if ids and root.is_dir():
        for path in root.iterdir():
            unit = _attempt_unit(path.name)
            owner = unit.split(".", 2)
            if len(owner) >= 2 and ".".join(owner[:2]) in ids:
                out.add(path)
    return out


async def workspace_owners(store: Store) -> list[str]:
    """Attempt ids that may still write to a tree under `node.workdir`.

    The owning states (`WORKSPACE_OWNING_STATES`) plus every attempt holding a
    live lease, which is how a running critic — whose attempt sits in `review`
    — keeps its `.review` checkout while it reads it. This is the one
    definition `cleanup` and the reconcile sweep both protect by.
    """
    owning = await store.list_attempts(list(WORKSPACE_OWNING_STATES))
    ids = {attempt.id for attempt in owning}
    ids.update(attempt.id for attempt in await store.leased_attempts())
    return sorted(ids)


#: The one subtree of an archived dsh home worth keeping: the session logs.
HISTORY_KEEP = "sessions"


def slim_history_homes(logs_dir: Path | str) -> list[Path]:
    """Strip everything but `sessions/` from the archived dsh homes under `logs/*-history/`.

    `_resume_workspace` used to archive the *whole* previous home, template
    `profiles/` (a node_modules tree) included; it now archives only the
    sessions, and this brings the archives already on disk to the same shape
    (13 GB of 15 GB on 100, cornerstone/fleet#419). Returns what went.
    """
    root = Path(logs_dir)
    if not root.is_dir():
        return []
    removed: list[Path] = []
    for history in root.iterdir():
        if not history.is_dir() or not history.name.endswith("-history"):
            continue
        for home in history.iterdir():
            if not home.is_dir():
                continue
            for entry in home.iterdir():
                if entry.name == HISTORY_KEEP:
                    continue
                if entry.is_dir() and not entry.is_symlink():
                    shutil.rmtree(entry, ignore_errors=True)
                else:
                    with contextlib.suppress(OSError):
                        entry.unlink()
                removed.append(entry)
    return removed


def prune_session_logs(logs_dir: Path | str, *, max_bytes: int) -> list[Path]:
    """Keep the kept dsh session logs under `max_bytes`, oldest first.

    `work/logs` is a file store the workspace pruner refuses by name, and
    nothing else ever touched it: 3,474 logs / 15 GB on 100 by 2026-09-18,
    a fifth of the disk the admission gate measures (cornerstone/fleet#419).
    Candidates are the top-level `*.jsonl*` session logs and the `*-history`
    archives a resumed attempt leaves (slimmed to their sessions first) — the
    `evidence/` store beside them is not a log. 0 = no cap. Returns what went.
    """
    root = Path(logs_dir)
    if not root.is_dir():
        return []
    removed: list[Path] = list(slim_history_homes(root))
    if max_bytes <= 0:
        return removed
    logs: list[tuple[float, int, Path]] = []
    for path in root.iterdir():
        try:
            if path.is_file() and ".jsonl" in path.suffixes:
                st = path.stat()
                logs.append((st.st_mtime, st.st_size, path))
            elif path.is_dir() and path.name.endswith("-history"):
                logs.append((path.stat().st_mtime, _dir_bytes(path), path))
        except OSError:  # noqa: BLE001 - an entry racing deletion is worth ~0
            continue
    total = sum(size for _, size, _ in logs)
    for _, size, path in sorted(logs):
        if total <= max_bytes:
            break
        try:
            if path.is_dir():
                shutil.rmtree(path)
            else:
                path.unlink()
        except OSError:
            continue
        total -= size
        removed.append(path)
    return removed


def workdir_usage(root: Path | str) -> tuple[int, int]:
    """(bytes, attempt units) across the workspaces fleet owns under `root`.

    An attempt is one unit — the clone and its `.dsh` home — which is how
    `keep_workspaces` is counted. Anything fleet does not own (the `logs`
    session store, staging clones, anything else) is not counted, so this is
    the number to compare against `workdir_max_bytes`.
    """
    root = Path(root)
    if not root.is_dir():
        return 0, 0
    units: set[str] = set()
    total = 0
    for path in root.iterdir():
        if not path.is_dir() or not WORKSPACE_NAME_RE.match(path.name):
            continue
        units.add(_attempt_unit(path.name))
        total += _dir_bytes(path)
    return total, len(units)


def workdir_budget_warning(node_cfg: Any) -> str | None:
    """A startup line when `keep_workspaces` can hold more than the byte cap allows.

    `None` when there is no cap (`workdir_max_bytes: 0`), the workdir is empty
    (no mean size to estimate from), or the budget is met.
    """
    cap = node_cfg.workdir_max_bytes
    if not cap:
        return None
    total, units = workdir_usage(node_cfg.workdir)
    if units <= 0 or total <= 0:
        return None
    avg = total // units
    if avg <= 0 or node_cfg.keep_workspaces * avg <= cap:
        return None
    allowed = cap // avg
    return (
        f"keep_workspaces={node_cfg.keep_workspaces} would retain ~{node_cfg.keep_workspaces * avg} bytes of "
        f"workdir at the current ~{avg} bytes per attempt, over workdir_max_bytes={cap}; "
        f"sweeps will keep at most {allowed} attempt(s) — lower keep_workspaces or raise the budget"
    )


def prune_workspaces(
    root: Path,
    *,
    keep: int = 3,
    max_age_s: int = WORKSPACE_MAX_AGE_S,
    min_age_s: int = WORKSPACE_MIN_AGE_S,
    protect: Iterable[Path] = (),
    max_bytes: int = 0,
) -> list[Path]:
    """Drop old workspaces. **Never** one that could still belong to a live pod.

    This used to delete every directory beyond the newest `keep`, and it was
    measured deleting running attempts' trees out from under them on CT 100:
    five pods up, two workspaces left on disk, and the survivors failing as
    `git clone … fatal: Unable to create '…/.git/shallow.lock': No such file or
    directory` and `dsh rc=1` in the hundreds. Three things were wrong:

    * **`protect` only ever holds the *calling* sentinel's paths.** Each of a
      dozen concurrent sentinels pruned the other eleven. No amount of passing
      one's own workspace in fixes that, so the guard cannot be a list.
    * **`.dsh` homes counted against `keep`**, so `keep: 3` retained about one
      and a half attempts.
    * **Anything else in `node.workdir` was fair game** — a misconfigured
      workdir turned disk hygiene into data loss on a timer.

    The guard that actually works is age. A live attempt is younger than its own
    wall budget by definition, so nothing younger than `min_age_s` is eligible
    no matter what `keep` says; the caller passes `budgets.per_run.wall_s`.
    `keep` then applies only among entries already old enough to be dead.

    `keep` is a count and a count cannot see bytes: on a 60 GB root,
    `keep: 40` × ~1.3 GB per attempt = 52 GB, which breaches the disk gate at
    steady state (cornerstone/fleet#177). When `max_bytes` is set, `keep` is
    first clamped to how many attempt-units the current mean size affords.

    Returns the paths removed.
    """
    if not root.exists():
        return []
    keep_paths = {Path(p).resolve() for p in protect}
    now = time.time()

    # Only ever touch names fleet itself creates: `<run>.<n>` with an optional
    # role suffix, and the matching `.dsh` home.
    candidates: list[Path] = []
    for path in root.iterdir():
        if not path.is_dir() or path.resolve() in keep_paths:
            continue
        if not WORKSPACE_NAME_RE.match(path.name):
            continue
        candidates.append(path)

    # An attempt's workspace and its dsh home are one unit: pruning the home of
    # a workspace we keep leaves a tree nobody can resume from, and counting
    # them separately halves `keep`.
    newest: dict[str, float] = {}
    for path in candidates:
        key = _attempt_unit(path.name)
        newest[key] = max(newest.get(key, 0.0), path.stat().st_mtime)

    # A count cannot see bytes: clamp `keep` to what `max_bytes` affords at the
    # current mean attempt size, so the retained trees can never exceed the
    # byte budget (cornerstone/fleet#177).
    if max_bytes > 0 and newest:
        total = sum(_dir_bytes(p) for p in candidates)
        if total > 0:
            avg = total // len(newest)
            if avg > 0:
                capped = max_bytes // avg
                if capped < keep:
                    log.info(
                        "workdir budget %d bytes allows %d attempt(s) at ~%d bytes each; clamping keep from %d",
                        max_bytes,
                        capped,
                        avg,
                        keep,
                    )
                    keep = capped

    # Young means possibly alive. This is the rule that stops the loop eating
    # its own running pods, and it is checked before `keep`, not after.
    dead = {k: t for k, t in newest.items() if now - t >= min_age_s}
    ordered = sorted(dead, key=lambda k: dead[k], reverse=True)

    doomed = {k for i, k in enumerate(ordered) if i >= keep or now - dead[k] > max_age_s}
    removed: list[Path] = []
    for path in candidates:
        if _attempt_unit(path.name) in doomed:
            shutil.rmtree(path, ignore_errors=True)
            removed.append(path)
    return removed


def utcnow() -> datetime:
    return datetime.now(UTC)


__all__ = [
    "ASKED_IN_PROSE_REASON",
    "ASK_POLL_S",
    "REASONING_ONLY_REASON",
    "WIP_CARRIED_EVENT",
    "REASON_HEAD_CHARS",
    "POLICY_POLL_S",
    "CLOSES_RE",
    "CORDIS_PATCH_NAME",
    "DSH_COMPAT",
    "DSH_DEFAULT_MODEL_PLUGIN",
    "DSH_LLM_PLUGIN",
    "DSH_PROFILE",
    "MCP_TOOL_TIMEOUT_MS",
    "MCP_TRANSPORT",
    "MCP_CLIENT_PACKAGE",
    "MCP_INSTANCE_ID",
    "MODEL_API_KEY_ENV",
    "ORIGIN_BASE_ENV",
    "DSH_RC1_TRANSPORT_REASON",
    "ALREADY_FIXED_REASON",
    "TTL_ANSWER_BY",
    "WORKSPACE_MAX_AGE_S",
    "WORKSPACE_MIN_AGE_S",
    "WORKSPACE_NAME_RE",
    "BudgetExceeded",
    "FenceViolation",
    "LeaseLost",
    "QuestionTimeout",
    "Sentinel",
    "SentinelError",
    "SentinelHooks",
    "SentinelResult",
    "Stalled",
    "Workspace",
    "accepts_sandbox",
    "GIT_TOKEN_ENV",
    "SAFE_DIRECTORY_ARGS",
    "branch_name",
    "gateway_of",
    "wait_for_port",
    "credential_args",
    "has_closes",
    "default_origin",
    "shallow_clone",
    "CLONE_DEPTH",
    "failure_reason",
    "looks_like_options_in_prose",
    "git",
    "is_fenced",
    "has_mcp_client_plugin",
    "mcp_command",
    "profile_dir",
    "provider_route",
    "prune_workspaces",
    "protected_workspaces",
    "workdir_usage",
    "workdir_budget_warning",
    "stage_reason",
    "strip_closes",
    "strip_reasoning",
]
