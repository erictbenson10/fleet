"""Failure classification (spec §4.8).

Every incident in the history so far was an infrastructure failure wearing a
task outcome's clothes. This module is the axis that keeps them apart:

* ``infra``   — the world broke (network, clone, disk, model-plane 5xx, signals).
* ``harness`` — the runner broke (crashed before a model call, or burned wall
  time without spending a token).
* ``model``   — the model refused the request (4xx: context length, bad request).
* ``task``    — everything worked and the agent still produced no change.

``infra`` and ``harness`` never consume an attempt; ``model`` and ``task`` do.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping

from fleet.model import FailureClass

#: A harness that burns more than this many seconds without a single token *and*
#: without leaving a single mark has not reached the model at all — that is the
#: runner's fault, not the task's. Both halves matter: see `produced_output`.
ZERO_TOKEN_STALL_S = 20

_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[a-zA-Z]")
_WS_RE = re.compile(r"\s+")
_HEX_RE = re.compile(r"\b[0-9a-f]{7,}\b")
_NUM_RE = re.compile(r"\d+")  # unanchored: "30s" and "31s" are the same failure
_TMP_RE = re.compile(r"(/(?:private/)?(?:tmp|var/folders)/\S*)")

# Substring probes run against the lower-cased exception text.
_INFRA_PATTERNS = (
    "connection refused",
    "connection reset",
    "connection aborted",
    "connection error",
    "temporary failure in name resolution",
    "name or service not known",
    "could not resolve host",
    "network is unreachable",
    "no route to host",
    "timed out",
    "timeout",
    "broken pipe",
    "ssl",
    "certificate verify failed",
    "could not read from remote repository",
    "failed to clone",
    "fatal: unable to access",
    "repository not found",
    "no space left on device",
    "disk quota exceeded",
    "read-only file system",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "internal server error",
)

_MODEL_PATTERNS = (
    "context length",
    "context_length_exceeded",
    "maximum context",
    "too many tokens",
    "reduce the length",
    "bad request",
    "invalid_request_error",
    "unsupported parameter",
    "model not found",
    "does not exist or you do not have access",
)

_INFRA_EXC_NAMES = frozenset(
    {
        "ConnectionError",
        "ConnectionResetError",
        "ConnectionRefusedError",
        "ConnectionAbortedError",
        "BrokenPipeError",
        "TimeoutError",
        "ConnectTimeout",
        "ConnectError",
        "ReadTimeout",
        "WriteTimeout",
        "PoolTimeout",
        "ReadError",
        "RemoteProtocolError",
        "gaierror",
        "socket.gaierror",
    }
)


def _status_code(exc: BaseException) -> int | None:
    """Pull an HTTP status off an httpx/requests-shaped exception without importing either."""
    response = getattr(exc, "response", None)
    code = getattr(response, "status_code", None)
    if isinstance(code, int):
        return code
    code = getattr(exc, "status_code", None)
    return code if isinstance(code, int) else None


def _classify_exception(exc: BaseException) -> FailureClass:
    status = _status_code(exc)
    if status is not None:
        if status >= 500:
            return FailureClass.INFRA
        if 400 <= status < 500:
            return FailureClass.MODEL

    text = f"{type(exc).__name__}: {exc}".lower()

    if type(exc).__name__ in _INFRA_EXC_NAMES:
        return FailureClass.INFRA
    if isinstance(exc, OSError) and not isinstance(exc, FileNotFoundError):
        return FailureClass.INFRA
    if any(p in text for p in _MODEL_PATTERNS):
        return FailureClass.MODEL
    if any(p in text for p in _INFRA_PATTERNS):
        return FailureClass.INFRA
    # An exception we cannot place is the runner's problem, not the task's:
    # withhold the attempt-consuming classes when we are unsure.
    return FailureClass.HARNESS


def classify(
    exc: BaseException | None = None,
    exit_code: int | None = None,
    tokens: int = 0,
    duration_s: float = 0,
    produced_commits: bool = False,
    declined: bool = False,
    produced_output: bool = False,
) -> FailureClass | None:
    """Classify one finished attempt. ``None`` means "no failure".

    Checked in the order of spec §4.8: signals and exceptions first, then the
    harness's own exit, then evidence that no model call ever happened, and only
    then the task-shaped conclusion that nothing was produced.

    ``produced_output`` is the answer to "did this run leave a mark?" — a final
    message on stdout, commits on the branch, a push, a PR, recorded evidence.
    It exists because **token accounting is optional telemetry, not proof of
    life**: `dsh` reports no usage envelope at all, so `read_tokens` returns
    zero for a session that ran perfectly. Without this flag the zero-token rule
    below read every finished dsh turn as a crashed runner, re-queued it at the
    same ``n``, and made the agent redo the same work six times over
    (cornerstone/fleet-testbed#34). Zero tokens is evidence of a dead harness
    only when *nothing else moved*.
    """
    if exit_code is not None and (exit_code < 0 or exit_code in (143, 137)):
        # negative exit code == killed by signal; 143/137 == SIGTERM/SIGKILL through a shell
        return FailureClass.INFRA

    if exc is not None:
        return _classify_exception(exc)

    if exit_code not in (None, 0):
        return FailureClass.HARNESS

    if tokens <= 0 and duration_s > ZERO_TOKEN_STALL_S and not (produced_output or produced_commits):
        return FailureClass.HARNESS

    if declined:
        return None

    if not produced_commits:
        return FailureClass.TASK

    return None


#: Substring probes for a pod output that died on the *transport* to the model
#: plane rather than on a configuration error: dsh prints its pi-ai failure
#: marker (`TRANSPORT` / `TIMEOUT`) or the underlying network error.
_TRANSPORT_TEXT_PATTERNS = (
    "transport",
    "timeout",
    "timed out",
    "etimedout",
    "connection refused",
    "connection reset",
    "connection aborted",
    "econnrefused",
    "econnreset",
    "fetch failed",
    "socket hang up",
    "network is unreachable",
    "name or service not known",
)


def looks_like_transport_failure(text: str) -> bool:
    """Did the pod die reaching the model plane, not misconfigured?

    The one distinction an operator needs at a `dsh rc=1`: the same exit code
    is a stopped deployment and a bad `harness.effort`/adapter in the settings
    fleet wrote, and they have different fixes (fleet#359).
    """
    t = (text or "").lower()
    return any(p in t for p in _TRANSPORT_TEXT_PATTERNS)


def normalize_error(text: str) -> str:
    """Strip the parts of an error that differ between two sightings of the same bug."""
    t = _ANSI_RE.sub("", text or "")
    t = _TMP_RE.sub("<tmp>", t)
    t = _WS_RE.sub(" ", t).strip().lower()
    t = _HEX_RE.sub("<hex>", t)
    t = _NUM_RE.sub("<n>", t)
    return t


def fingerprint(failure_class: FailureClass | str | None, text: str) -> str:
    """Stable 16-hex id for (class, first 200 chars of normalized error).

    Seeing the same fingerprint twice inside one run parks it: the second
    identical failure is evidence that retrying is not the fix.
    """
    fc = str(failure_class) if failure_class is not None else ""
    norm = normalize_error(text)[:200]
    return hashlib.sha1(f"{fc}\n{norm}".encode()).hexdigest()[:16]


#: Reason prefix for a pod command that exited 127 — the image does not carry
#: the binary the repo's own test/build command needs (cornerstone/fleet#90).
#: The prefix is the contract: the sentinel re-reads the attempt's `tool.call`
#: events and trusts only a reason it recognises, so a pod cannot label
#: anything a harness failure by naming it.
TOOLCHAIN_MISSING_PREFIX = "toolchain missing in pod image: "

#: The tools whose exit code is the repo's own test/build verdict, and the one
#: exit code that means "the command could not even start".
TOOLCHAIN_TOOLS = ("tests.run", "build.run")
TOOLCHAIN_EXIT_CODE = 127


def toolchain_reason(cmd: str) -> str:
    """The recorded reason for a pod command that exited 127: the image lacks
    the toolchain, never the task's fault."""
    return f"{TOOLCHAIN_MISSING_PREFIX}{cmd}"


def toolchain_failure_in(events: Iterable[Mapping[str, object]]) -> str | None:
    """The toolchain-missing reason a pod command recorded in `events`, if any.

    `events` is an iterable of `tool.call` payloads (newest first is fine — any
    one 127 is enough: the toolchain was missing for the whole attempt). A
    127 from any other tool is the command's own business, and a 127 without
    the recognised reason was not recorded by a fleet tool at all.
    """
    for payload in events:
        if (
            str(payload.get("tool")) in TOOLCHAIN_TOOLS
            and payload.get("exit_code") == TOOLCHAIN_EXIT_CODE
            and str(payload.get("reason") or "").startswith(TOOLCHAIN_MISSING_PREFIX)
        ):
            return str(payload["reason"])
    return None


__all__ = [
    "TOOLCHAIN_EXIT_CODE",
    "TOOLCHAIN_MISSING_PREFIX",
    "TOOLCHAIN_TOOLS",
    "ZERO_TOKEN_STALL_S",
    "classify",
    "fingerprint",
    "looks_like_transport_failure",
    "normalize_error",
    "toolchain_failure_in",
    "toolchain_reason",
]
