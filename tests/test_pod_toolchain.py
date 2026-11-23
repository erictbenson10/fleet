"""A 127 from a repo's own test/build command is a missing pod toolchain (#90).

The first real sandboxed attempt (6de5.2, bugfix-testbed#30) hit exit 127 in
both of its `tests.run` calls — the image had no `python3` — and ended `task:
no changes produced`, burning the attempt on the image's defect. A 127 is now
recorded as `harness` at the moment it happens, and a no-commit run that hit
one is reclassified from `task` to `harness` so a missing binary never
consumes an attempt.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from test_sentinel import sentinel_env as _sentinel_env

from fleet.config import Config, SandboxConfig
from fleet.failure import (
    TOOLCHAIN_EXIT_CODE,
    TOOLCHAIN_MISSING_PREFIX,
    toolchain_failure_in,
    toolchain_reason,
)
from fleet.harness.fake import FakeHarness
from fleet.mcp_tools import exec_ops
from fleet.mcp_tools.context import CmdResult
from fleet.model import EventKind, FailureClass, Outcome
from fleet.sandbox import DockerSandbox
from fleet.sentinel import Sentinel

# The fixture lives with the other sentinel tests; the alias is how it is
# re-exported (test_workspace_resume does the same).
sentinel_env = _sentinel_env

CMD = "python3 -m pytest test_calc.py -v"


# ------------------------------------------------------- tests.run / build.run


@pytest.fixture
def ctx(tmp_path):
    return SimpleNamespace(
        attempt_id="abcd.1",
        store=SimpleNamespace(list_events=AsyncMock(return_value=[])),
        cmd_timeout_s=30,
        readonly_workspace=False,
        run_cmd=AsyncMock(return_value=CmdResult(code=0, out="passed", err="")),
        artifact_path=lambda name: tmp_path / name,
        note=Mock(),
        record_evidence=AsyncMock(),
    )


@pytest.mark.asyncio
async def test_tests_run_127_records_harness_failure_on_event_and_result(ctx):
    ctx.run_cmd.return_value = CmdResult(code=127, out="", err="sh: 1: python3: not found")
    result = await exec_ops.tests_run(ctx, {"cmd": CMD})

    # The tool result carries the class and reason, for the pod to see.
    assert result["passed"] is False
    assert result["exit_code"] == TOOLCHAIN_EXIT_CODE
    assert result["failure_class"] == str(FailureClass.HARNESS)
    assert result["reason"] == toolchain_reason(CMD)
    # And the same keys go onto the tool.call event, for the ledger (the
    # sentinel re-reads them to reclassify the attempt).
    noted = ctx.note.call_args.kwargs
    assert noted["exit_code"] == TOOLCHAIN_EXIT_CODE
    assert noted["failure_class"] == str(FailureClass.HARNESS)
    assert noted["reason"] == f"{TOOLCHAIN_MISSING_PREFIX}{CMD}"


@pytest.mark.asyncio
async def test_tests_run_genuine_red_records_no_failure_class(ctx):
    ctx.run_cmd.return_value = CmdResult(code=1, out="1 failed", err="")
    result = await exec_ops.tests_run(ctx, {"cmd": CMD})
    assert result["passed"] is False
    assert result["exit_code"] == 1
    assert result["failure_class"] is None
    assert result["reason"] is None
    assert ctx.note.call_args.kwargs["failure_class"] is None
    assert ctx.note.call_args.kwargs["reason"] is None


@pytest.mark.asyncio
async def test_build_run_127_records_harness_failure(ctx):
    ctx.run_cmd.return_value = CmdResult(code=127, out="", err="sh: 1: uv: not found")
    result = await exec_ops.build_run(ctx, {"cmd": "uv run ruff check ."})
    assert result["exit_code"] == TOOLCHAIN_EXIT_CODE
    assert result["failure_class"] == str(FailureClass.HARNESS)
    assert result["reason"] == toolchain_reason("uv run ruff check .")
    assert ctx.note.call_args.kwargs["failure_class"] == str(FailureClass.HARNESS)


@pytest.mark.asyncio
async def test_build_run_genuine_failure_records_no_failure_class(ctx):
    ctx.run_cmd.return_value = CmdResult(code=2, out="error: could not compile", err="")
    result = await exec_ops.build_run(ctx, {"cmd": "make"})
    assert result["failure_class"] is None
    assert result["reason"] is None
    assert ctx.note.call_args.kwargs["failure_class"] is None
    assert ctx.note.call_args.kwargs["reason"] is None


# ------------------------------------------------------------- the pure finder


@pytest.mark.parametrize(
    "payloads,expected",
    [
        # The recorded shape: a 127 from a fleet tool, with the recognised reason.
        ([{"tool": "tests.run", "exit_code": 127, "reason": toolchain_reason(CMD)}], toolchain_reason(CMD)),
        ([{"tool": "build.run", "exit_code": 127, "reason": toolchain_reason("make")}], toolchain_reason("make")),
        # A 127 from any other tool is the command's own business.
        ([{"tool": "git.push", "exit_code": 127, "reason": toolchain_reason(CMD)}], None),
        # A 127 without the recognised reason was not recorded by a fleet tool.
        ([{"tool": "tests.run", "exit_code": 127, "reason": "some other failure"}], None),
        ([{"tool": "tests.run", "exit_code": 127}], None),
        # A genuine red suite is never a toolchain failure.
        ([{"tool": "tests.run", "exit_code": 1, "reason": toolchain_reason(CMD)}], None),
        ([], None),
    ],
)
def test_toolchain_failure_in_reads_only_recognised_reasons(payloads, expected):
    assert toolchain_failure_in(payloads) == expected


# ----------------------------------------------------------- per-repo image


def test_pod_image_per_repo_override_and_base_fallback(tmp_path):
    (tmp_path / "deploy" / "pod").mkdir(parents=True)
    (tmp_path / "deploy" / "pod" / "VERSION").write_text("7\n", encoding="utf-8")

    pinned = Config(
        repos=[
            {"name": "cornerstone/corner", "image": "fleet-pod-corner:1"},
            "cornerstone/bugfix-testbed",
        ],
        sandbox={"mode": "docker", "image": "fleet-pod:pinned"},
    )
    assert pinned.pod_image("cornerstone/corner") == "fleet-pod-corner:1"
    # No declared image: the base tag exactly as `sandbox` resolves it.
    assert pinned.pod_image("cornerstone/bugfix-testbed") == "fleet-pod:pinned"
    assert pinned.pod_image("other/repo") == "fleet-pod:pinned"

    # No pin: the tag derives from the deployed tree's VERSION.
    unpinned = Config(repos=[{"name": "cornerstone/corner", "smoke_cmd": "make check"}], sandbox={"mode": "docker"})
    assert unpinned.pod_image("cornerstone/corner", root=tmp_path) == "fleet-pod:7"
    assert unpinned.pod_image("other/repo", root=tmp_path) == "fleet-pod:7"


def _box(tmp_path: Path, image: str | None = None) -> DockerSandbox:
    return DockerSandbox(
        SandboxConfig(mode="docker", image="fleet-pod:base"),
        attempt_id="abcd.1",
        workspace=tmp_path / "ws",
        dsh_home=tmp_path / "ws.dsh",
        uid=999,
        gid=991,
        image=image,
    )


def test_docker_sandbox_run_args_carries_declared_image(tmp_path):
    box = _box(tmp_path, image="fleet-pod-corner:1")
    args = box._run_args()
    assert "fleet-pod-corner:1" in args
    assert "fleet-pod:base" not in args


def test_docker_sandbox_defaults_to_the_base_image(tmp_path):
    box = _box(tmp_path)
    assert box.image == "fleet-pod:base"
    assert "fleet-pod:base" in box._run_args()


# ------------------------------------------------- the attempt-level verdict


async def _no_commit_run(sentinel_env, *, seed_127: bool):
    """A pod that produced no commits and ended exit 0, with (or without) a
    recorded 127 on its own test command."""
    store = sentinel_env["store"]
    attempt = sentinel_env["attempt"]
    if seed_127:
        await store.add_event(
            attempt.id,
            EventKind.TOOL_CALL,
            {
                "tool": "tests.run",
                "ok": True,
                "against": "branch",
                "passed": False,
                "exit_code": TOOLCHAIN_EXIT_CODE,
                "failure_class": str(FailureClass.HARNESS),
                "reason": toolchain_reason(CMD),
            },
        )
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness([("exit", "done", "no changes produced")])
    return await s.run_attempt(sentinel_env["run"], attempt, model=sentinel_env["model"], harness=harness)


@pytest.mark.asyncio
async def test_no_commit_run_with_recorded_127_is_harness_not_task(sentinel_env):
    result = await _no_commit_run(sentinel_env, seed_127=True)
    assert result.outcome is Outcome.ERROR
    assert result.commits == 0
    # `harness`, not `task`: this never consumes an attempt.
    assert result.failure_class is FailureClass.HARNESS
    assert result.reason == toolchain_reason(CMD)


@pytest.mark.asyncio
async def test_no_commit_run_without_a_127_stays_task(sentinel_env):
    result = await _no_commit_run(sentinel_env, seed_127=False)
    assert result.outcome is Outcome.ERROR
    assert result.commits == 0
    assert result.failure_class is FailureClass.TASK
    assert "toolchain" not in (result.reason or "")
