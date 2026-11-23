"""Native tools cannot bypass the reviewer's read-only MCP role."""

from pathlib import Path

import pytest

from fleet.config import ClaudeCodeConfig
from fleet.harness.claude_code import ClaudeCodeHarness
from fleet.model import ModelRef


def command(tmp_path, args=(), *, interactive=False):
    model = ModelRef(name="critic@a", group_name="critic", endpoint="https://api.anthropic.com/v1")
    return ClaudeCodeHarness(ClaudeCodeConfig(args=list(args)), interactive=interactive).command(
        tmp_path / "CONTEXT.md",
        model,
        tmp_path / "mcp.json",
    )


@pytest.mark.parametrize("interactive", [False, True])
def test_claude_native_readonly_tools_and_only_policy_enforced_mcp(tmp_path: Path, interactive):
    cmd = command(tmp_path, interactive=interactive)
    assert cmd[cmd.index("--tools") + 1].split(",") == ["Read", "Glob", "Grep"]
    assert cmd[cmd.index("--allowedTools") + 1] == "Read,Glob,Grep,mcp__fleet__*"
    assert cmd[cmd.index("--permission-mode") + 1] == "dontAsk"
    assert "--restricted" in cmd and "--strict-mcp-config" in cmd
    assert "--disable-slash-commands" in cmd
    assert cmd[cmd.index("--setting-sources") + 1] == ""
    assert not {"bypassPermissions", "Bash", "Write", "Edit", "Agent", "Task"}.intersection(cmd)
    assert cmd[cmd.index("--model") + 1] == "critic"


@pytest.mark.parametrize(
    "args",
    [
        ["--tools", "default"],
        ["--tools=Bash,Write"],
        ["--allowedTools", "Bash"],
        ["--allowed-tools", "Bash"],
        ["--permission-mode", "bypassPermissions"],
        ["--dangerously-skip-permissions"],
        ["--settings", "unsafe.json"],
        ["--setting-sources", "project"],
        ["--plugin-dir", "./plugin"],
        ["--mcp-config", "other.json"],
        ["--agents", "{}"],
        ["--agent", "writer"],
        ["--resume", "unrestricted-session"],
        ["--continue"],
        ["--model", "unbudgeted-model"],
        ["--fallback-model", "unbudgeted-model"],
        ["--add-dir", "/"],
        ["--debug-file"],
        ["--effort", "--tools=default"],
    ],
)
def test_extra_arguments_cannot_reenable_writes_or_replace_bounded_session(tmp_path, args):
    with pytest.raises(ValueError, match="read-only Claude argument|missing value"):
        command(tmp_path, args)


def test_safe_cost_and_effort_tuning_remains_available(tmp_path):
    args = ["--effort", "low", "--max-budget-usd=1.50", "--max-turns", "8"]
    cmd = command(tmp_path, args)
    assert cmd[-len(args) - 1 : -1] == args


async def test_preflight_missing_binary_never_starts_a_process(monkeypatch):
    from unittest.mock import AsyncMock

    start = AsyncMock()
    monkeypatch.setattr("fleet.harness.claude_code.shutil.which", lambda _: None)
    monkeypatch.setattr("fleet.harness.claude_code.asyncio.create_subprocess_exec", start)
    ok, reason = await ClaudeCodeHarness().preflight()
    assert ok is False and "executable is unavailable" in reason
    start.assert_not_awaited()


async def test_preflight_only_asks_help_and_caches_by_executable_revision(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    binary = tmp_path / "claude"
    binary.write_text("version one")
    monkeypatch.setattr("fleet.harness.claude_code.shutil.which", lambda _: str(binary))
    flags = (
        b"--restricted --tools --allowedTools --strict-mcp-config "
        b"--permission-mode --setting-sources --disable-slash-commands"
    )
    proc = SimpleNamespace(returncode=0, communicate=AsyncMock(return_value=(flags, None)))
    start = AsyncMock(return_value=proc)
    monkeypatch.setattr("fleet.harness.claude_code.asyncio.create_subprocess_exec", start)
    harness = ClaudeCodeHarness()
    assert await harness.preflight() == (True, "")
    assert await harness.preflight() == (True, "")
    assert start.await_count == 1
    assert start.await_args.args == (str(binary), "--help")
    binary.write_text("version two with different length")
    assert await harness.preflight() == (True, "")
    assert start.await_count == 2


async def test_preflight_old_cli_missing_role_controls_fails_closed(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    binary = tmp_path / "claude-old"
    binary.write_text("old version")
    monkeypatch.setattr("fleet.harness.claude_code.shutil.which", lambda _: str(binary))
    proc = SimpleNamespace(returncode=0, communicate=AsyncMock(return_value=(b"--tools --permission-mode", None)))
    monkeypatch.setattr("fleet.harness.claude_code.asyncio.create_subprocess_exec", AsyncMock(return_value=proc))
    ok, reason = await ClaudeCodeHarness().preflight()
    assert ok is False
    assert "--restricted" in reason and "--strict-mcp-config" in reason


async def test_preflight_invalid_configuration_does_not_even_probe_binary(monkeypatch):
    from unittest.mock import Mock

    lookup = Mock()
    monkeypatch.setattr("fleet.harness.claude_code.shutil.which", lookup)
    ok, reason = await ClaudeCodeHarness(ClaudeCodeConfig(args=["--tools", "Bash"])).preflight()
    assert ok is False and "read-only Claude argument" in reason
    lookup.assert_not_called()


@pytest.mark.parametrize("tool", ["Bash", "Write", "Edit", "NotebookEdit", "WebFetch", "default", "Agent,Bash"])
def test_native_tools_cannot_bypass_readonly_even_without_workflow_validation(tool):
    with pytest.raises(ValueError, match="native_tools"):
        ClaudeCodeHarness(native_tools=[tool])
