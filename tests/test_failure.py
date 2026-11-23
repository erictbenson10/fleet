"""Failure classification. The whole point of the axis is that an infrastructure
failure must never be recorded as a task outcome, so most of these cases are
"things that look like the agent failed but are not"."""

from __future__ import annotations

import pytest

from fleet.failure import ZERO_TOKEN_STALL_S, classify, fingerprint, looks_like_transport_failure, normalize_error
from fleet.model import NON_CONSUMING_FAILURES, FailureClass


class _Resp:
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code


class _HTTPStatusError(Exception):
    def __init__(self, status_code: int) -> None:
        super().__init__(f"HTTP {status_code}")
        self.response = _Resp(status_code)


# ------------------------------------------------------------------ infra


@pytest.mark.parametrize(
    "exc",
    [
        ConnectionError("connection refused"),
        ConnectionResetError("connection reset by peer"),
        TimeoutError("read timed out"),
        OSError("No space left on device"),
        RuntimeError("fatal: unable to access 'https://git.example.internal/…': Could not resolve host"),
        RuntimeError("502 Bad Gateway from the model plane"),
        _HTTPStatusError(503),
    ],
)
def test_the_world_breaking_is_infra(exc: BaseException):
    assert classify(exc=exc) is FailureClass.INFRA


@pytest.mark.parametrize("code", [-9, -15, 137, 143])
def test_signals_are_infra(code: int):
    """A SIGKILLed pod is an outage, not a failed task — it must not burn an attempt."""
    assert classify(exit_code=code, tokens=500_000, produced_commits=True) is FailureClass.INFRA


def test_infra_and_harness_never_consume_an_attempt():
    assert {FailureClass.INFRA, FailureClass.HARNESS} == set(NON_CONSUMING_FAILURES)


# ---------------------------------------------------------------- harness


def test_nonzero_exit_is_harness():
    assert classify(exit_code=1, tokens=1000, produced_commits=True) is FailureClass.HARNESS


def test_zero_tokens_after_a_long_run_is_harness():
    """The 65K incident's shape: the runner burned wall time without a model call."""
    assert classify(exit_code=0, tokens=0, duration_s=ZERO_TOKEN_STALL_S + 1) is FailureClass.HARNESS


def test_zero_tokens_but_quick_is_not_harness():
    assert classify(exit_code=0, tokens=0, duration_s=1, produced_commits=True) is None


def test_zero_tokens_with_work_to_show_is_not_harness():
    """fleet-testbed#34: dsh has no usage envelope, so a *finished* turn reports
    zero tokens. Judging that as a crashed runner re-queued the same attempt at
    the same `n` six times over."""
    long_run = ZERO_TOKEN_STALL_S + 100
    assert classify(exit_code=0, tokens=0, duration_s=long_run, produced_commits=True, produced_output=True) is None
    # Commits alone are enough, even if nothing was said.
    assert classify(exit_code=0, tokens=0, duration_s=long_run, produced_commits=True) is None
    # A final message with no commits is a *task* failure — the run happened.
    assert classify(exit_code=0, tokens=0, duration_s=long_run, produced_output=True) is FailureClass.TASK
    # Nothing at all still reads as a dead harness.
    assert classify(exit_code=0, tokens=0, duration_s=long_run) is FailureClass.HARNESS


def test_an_unrecognised_exception_is_harness_not_task():
    """Withhold on uncertainty: an unplaceable crash must not consume an attempt."""
    assert classify(exc=ValueError("something odd in the adapter")) is FailureClass.HARNESS


# ------------------------------------------------------------------ model


@pytest.mark.parametrize(
    "exc",
    [
        RuntimeError("This model's maximum context length is 65536 tokens"),
        RuntimeError("invalid_request_error: unsupported parameter"),
        _HTTPStatusError(400),
        _HTTPStatusError(404),
    ],
)
def test_model_refusals_are_model(exc: BaseException):
    assert classify(exc=exc) is FailureClass.MODEL


def test_context_overflow_beats_a_generic_timeout_word_in_the_message():
    exc = RuntimeError("context length exceeded after the request timed out upstream")
    assert classify(exc=exc) is FailureClass.MODEL


# ------------------------------------------------------------------- task


def test_clean_run_with_no_commits_is_task():
    assert classify(exit_code=0, tokens=50_000, duration_s=120, produced_commits=False) is FailureClass.TASK


def test_a_reasoned_decline_is_not_a_failure():
    assert classify(exit_code=0, tokens=50_000, duration_s=120, produced_commits=False, declined=True) is None


def test_success_is_not_a_failure():
    assert classify(exit_code=0, tokens=50_000, duration_s=120, produced_commits=True) is None


def test_the_default_shape_is_task():
    """No exception, no exit code, nothing produced — the agent simply did not act."""
    assert classify() is FailureClass.TASK


# ------------------------------------------------------------ fingerprints


def test_fingerprint_is_stable_and_16_hex():
    fp = fingerprint(FailureClass.INFRA, "fatal: unable to access repo")
    assert len(fp) == 16
    int(fp, 16)
    assert fp == fingerprint(FailureClass.INFRA, "fatal: unable to access repo")


def test_fingerprint_ignores_the_parts_that_always_differ():
    """The same failure twice must fingerprint the same, or it never parks."""
    a = "Traceback in /tmp/fleet-9182/work: connection to 10.0.3.31 failed after 30s (req 8f3ac91)"
    b = "Traceback in /tmp/fleet-4471/work: connection to 10.0.3.31 failed after 31s (req 1bcd220)"
    assert fingerprint(FailureClass.INFRA, a) == fingerprint(FailureClass.INFRA, b)


def test_fingerprint_separates_classes_and_distinct_errors():
    text = "boom"
    assert fingerprint(FailureClass.INFRA, text) != fingerprint(FailureClass.TASK, text)
    assert fingerprint(FailureClass.TASK, "no changes") != fingerprint(FailureClass.TASK, "tests still red")


def test_fingerprint_only_reads_the_first_200_normalized_chars():
    head = "the same opening line, repeated until it fills the window. " * 4  # > 200 chars
    assert fingerprint(FailureClass.MODEL, head + "x" * 400) == fingerprint(FailureClass.MODEL, head + "y" * 400)
    assert fingerprint(FailureClass.MODEL, head) != fingerprint(FailureClass.MODEL, "a different opening line")


def test_normalize_error_strips_ansi_case_and_whitespace():
    assert normalize_error("\x1b[31mERROR\x1b[0m:   Two   spaces") == "error: two spaces"


# ------------------------------------------------- the transport / settings split


def test_transport_markers_are_the_transport_not_the_settings():
    """The one distinction an operator needs at a `dsh rc=1` (fleet#359): the
    same exit code is a stopped deployment and a bad harness.effort, and only
    the first names the transport."""
    assert looks_like_transport_failure("dsh: TRANSPORT: connect ECONNREFUSED 10.0.3.31:8002")
    assert looks_like_transport_failure("TIMEOUT: request to /v1/chat/completions timed out after 30000ms")
    assert looks_like_transport_failure("Error: fetch failed (ETIMEDOUT)")
    assert looks_like_transport_failure("socket hang up")
    assert not looks_like_transport_failure('NO_ADAPTER: no adapter registered for provider "local"')
    assert not looks_like_transport_failure(
        'UNSUPPORTED_REASONING_EFFORT: pi-ai provider "local" model "Qwen3.8-27B-FP8" '
        'does not support reasoning effort "high"'
    )
    assert not looks_like_transport_failure('INVALID_REQUEST: 400: {"message": "Unexpected reasoning effort high"}')
    assert not looks_like_transport_failure("")
