"""Subprocess lifecycle regressions for bounded premium calls."""

import asyncio
import sys
from unittest.mock import AsyncMock

from fleet.harness.claude_code import ClaudeCodeHarness


async def test_normal_stdout_eof_does_not_kill_successful_critic():
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "import os,time; print('done',flush=True); os.close(1); time.sleep(0.05)",
        stdout=asyncio.subprocess.PIPE,
    )
    text, stalled = await ClaudeCodeHarness()._pump(proc, 2, AsyncMock())
    assert text == "done\n"
    assert not stalled
    assert proc.returncode == 0


async def test_stalled_critic_is_killed_after_stdout_closes():
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "import os,time; os.close(1); time.sleep(30)",
        stdout=asyncio.subprocess.PIPE,
    )
    _, stalled = await ClaudeCodeHarness()._pump(proc, 0.05, AsyncMock())
    assert stalled
    assert proc.returncode is not None and proc.returncode != 0
