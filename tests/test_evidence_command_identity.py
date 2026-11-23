"""Red/green evidence pairs must execute the same complete command."""

from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from fleet.mcp_tools import exec_ops
from fleet.mcp_tools.context import CmdResult


def digest(cmd):
    return sha256(cmd.encode()).hexdigest()


def base_event(source_cmd, **overrides):
    payload = {
        "tool": "tests.run",
        "ok": True,
        "against": "base",
        "passed": False,
        "cmd_sha256": digest(source_cmd),
    }
    payload.update(overrides)
    return SimpleNamespace(payload=payload)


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
async def test_exact_command_red_then_green_records_evidence(ctx):
    cmd = "python -m pytest tests/test_regression.py"
    ctx.store.list_events.return_value = [base_event(cmd)]
    result = await exec_ops.tests_run(ctx, {"cmd": cmd})
    assert result["evidence"] == "tests-red-green"
    ctx.record_evidence.assert_awaited_once()
    assert ctx.note.call_args.kwargs["cmd_sha256"] == digest(cmd)
    assert ctx.note.call_args.kwargs["cmd"] == cmd


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "base_cmd,branch_cmd", [("false", "true"), ("echo " + "x" * 220 + "; false", "echo " + "x" * 220 + "; true")]
)
async def test_different_commands_never_form_a_pair_even_after_clipped_prefix(ctx, base_cmd, branch_cmd):
    ctx.store.list_events.return_value = [base_event(base_cmd)]
    result = await exec_ops.tests_run(ctx, {"cmd": branch_cmd})
    assert result["passed"] is True
    assert result["evidence"] is None
    ctx.record_evidence.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"cmd_sha256": None},
        {"ok": False},
        {"passed": True},
        {"passed": "false"},
        {"exit_code": 2},
        {"exit_code": 126},
        {"exit_code": 127},
        {"failure_class": "harness"},
    ],
)
async def test_legacy_unsuccessful_or_non_red_base_is_not_evidence(ctx, overrides):
    ctx.store.list_events.return_value = [base_event("true", **overrides)]
    assert (await exec_ops.tests_run(ctx, {"cmd": "true"}))["evidence"] is None
    ctx.record_evidence.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "latest",
    [base_event("other"), SimpleNamespace(payload={"tool": "tests.run", "ok": False, "args": {"against": "base"}})],
)
async def test_newer_base_attempt_invalidates_older_matching_red(ctx, latest):
    ctx.store.list_events.return_value = [latest, base_event("true")]
    assert (await exec_ops.tests_run(ctx, {"cmd": "true"}))["evidence"] is None
    ctx.record_evidence.assert_not_awaited()


@pytest.mark.asyncio
async def test_base_run_records_digest_of_complete_executed_command(ctx, monkeypatch):
    cmd = "echo " + "x" * 250 + "; false"
    run_base = AsyncMock(return_value=CmdResult(code=1, out="failed", err=""))
    monkeypatch.setattr(exec_ops, "_run_against_base", run_base)
    result = await exec_ops.tests_run(ctx, {"cmd": "  " + cmd + "  ", "against": "base"})
    assert result["passed"] is False
    run_base.assert_awaited_once_with(ctx, cmd, 30.0)
    assert ctx.note.call_args.kwargs["cmd_sha256"] == digest(cmd)
    assert ctx.note.call_args.kwargs["cmd"] == cmd
    ctx.record_evidence.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code,output",
    [
        (2, "ERROR collecting tests/test_docx.py\nImportError: cannot import name 'DOCX_CONTENT_TYPE'"),
        (2, "Interrupted: 1 error during collection"),
        (126, "Permission denied"),
        (127, "pytest: command not found"),
        (1, "npm warn tar TAR_ENTRY_ERROR ENOSPC: no space left on device, write"),
        (1, "cp: cannot create regular file 'tree/a': No space left on device"),
    ],
)
async def test_setup_failure_followed_by_green_never_establishes_regression(ctx, monkeypatch, code, output):
    cmd = "python -m pytest tests/test_docx.py"
    monkeypatch.setattr(exec_ops, "_run_against_base", AsyncMock(return_value=CmdResult(code, output, "")))
    red = await exec_ops.tests_run(ctx, {"cmd": cmd, "against": "base"})
    assert red["passed"] is False
    assert red["counts_as_red"] is False
    assert red["red_excluded_reason"]
    # Carry exactly what the dispatcher records into the following branch call.
    ctx.store.list_events.return_value = [base_event(cmd, **ctx.note.call_args.kwargs)]
    green = await exec_ops.tests_run(ctx, {"cmd": cmd, "against": "branch"})
    assert green["passed"] is True
    assert green["evidence"] is None
    ctx.record_evidence.assert_not_awaited()


@pytest.mark.asyncio
async def test_actual_assertion_failure_still_pairs_with_green(ctx, monkeypatch):
    cmd = "python -m pytest tests/test_docx.py"
    monkeypatch.setattr(exec_ops, "_run_against_base", AsyncMock(return_value=CmdResult(1, "AssertionError", "")))
    red = await exec_ops.tests_run(ctx, {"cmd": cmd, "against": "base"})
    assert red["counts_as_red"] is True
    ctx.store.list_events.return_value = [base_event(cmd, **ctx.note.call_args.kwargs)]
    assert (await exec_ops.tests_run(ctx, {"cmd": cmd}))["evidence"] == "tests-red-green"
    ctx.record_evidence.assert_awaited_once()
