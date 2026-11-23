"""Evidence must retain failed test/build exits when output is filtered."""

import shlex
import sys

import pytest

from fleet.mcp_tools.context import ToolContext


@pytest.mark.parametrize("sandboxed", [False, True])
@pytest.mark.parametrize("exit_code", [0, 7])
async def test_filtered_command_keeps_producer_exit(tmp_path, sandboxed, exit_code):
    docker = tmp_path / "docker"
    docker.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        "assert sys.argv[1:3] == ['exec', '--workdir']\n"
        "os.chdir(sys.argv[3])\n"
        "os.execvp(sys.argv[5], sys.argv[5:])\n"
    )
    docker.chmod(0o755)
    ctx = ToolContext(
        store=None,
        attempt_id="pipeline.1",
        workdir=tmp_path,
        sandbox_container="test-pod" if sandboxed else "",
        sandbox_docker=str(docker),
    )
    producer = f"import sys; print('test output'); sys.exit({exit_code})"
    cmd = f"{shlex.quote(sys.executable)} -c {shlex.quote(producer)} 2>&1 | tail -n 1"
    result = await ctx.run_cmd(cmd)
    assert result.out.strip() == "test output"
    assert result.code == exit_code
    assert result.ok is (exit_code == 0)
