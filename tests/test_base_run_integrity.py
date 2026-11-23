"""`tests.run against=base` must not be able to forge a red base (fleet#51).

Measured on CT 100 while the fleet was live: 16 `against=base` runs, every one
`exit_code 127`, and 8 `tests-red-green` evidences recorded off the back of them.
Not one of those base runs executed a test.

The mechanism: `_run_against_base` built its throwaway worktree with a host
`mkdtemp`, then `run_cmd` routed the command into the pod. `/tmp` inside a pod
is its own tmpfs, so the directory did not exist there, and

    docker exec --workdir /tmp/fleet-base-xxx/tree <pod> sh -c 'pytest -q'
    OCI runtime exec failed: ... chdir to cwd (...) failed: no such file or directory
    exit=127

is a *non-zero exit*, which `tests.run` reads as "the tests failed" — the red
half of the pair, for free, on every attempt. `tests-red-green` is the one piece
of evidence a merge gate consumes.

Two independent guards, because either alone would have left the gate forgeable:
the base tree now lives where the pod can see it, and a command that never
started raises instead of being reported as a result.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from fleet.mcp_tools.context import CmdResult, ToolContext, ToolError, _exec_never_started

pytestmark = pytest.mark.anyio


def _result(code: int, err: str = "") -> CmdResult:
    return CmdResult(code=code, out="", err=err)


OCI_CHDIR = (
    'OCI runtime exec failed: exec failed: unable to start container process: '
    'chdir to cwd ("/tmp/fleet-base-abc/tree") set in config.json failed: '
    "no such file or directory: unknown"
)


def test_a_missing_workdir_is_not_a_test_result() -> None:
    """The exact failure that forged 8 red-green pairs."""
    assert _exec_never_started(_result(127, OCI_CHDIR))


def test_a_dead_container_is_not_a_test_result() -> None:
    assert _exec_never_started(_result(126, "Error response from daemon: Container abc is not running"))


def test_a_real_127_from_the_suite_is_still_a_result() -> None:
    """A suite that genuinely exits 127 while running says so on its own terms.

    Treating *every* 127 as infrastructure would hide real `command not found`
    failures inside the repo's own test command — which is the bug #91 fixed,
    and it must stay visible.
    """
    assert not _exec_never_started(_result(127, "bash: line 1: pytest: command not found"))
    assert not _exec_never_started(_result(1, OCI_CHDIR)), "only 126/127 are start failures"
    assert not _exec_never_started(_result(0, ""))


async def test_run_cmd_raises_rather_than_returning_a_forged_failure(monkeypatch, tmp_path: Path) -> None:
    """End of the chain: the tool errors out instead of reporting a red run."""
    ctx = ToolContext(
        store=None,  # type: ignore[arg-type]
        attempt_id="a.1",
        workdir=tmp_path,
        sandbox_container="fleet-a.1",
        sandbox_docker="/bin/echo",  # must exist: the spawn is real, only _collect is faked
    )

    async def _collect(proc, cmd, limit):  # noqa: ANN001, ANN202
        # The transport is real even though this result models a Docker
        # startup failure. Reap it before the fixture's event loop closes.
        await proc.communicate()
        assert proc.returncode == 0  # /bin/echo itself completed successfully
        return _result(127, OCI_CHDIR)

    monkeypatch.setattr(ToolContext, "_collect", staticmethod(_collect))
    with pytest.raises(ToolError, match="could not start"):
        await ctx.run_cmd("pytest -q")


def test_the_base_tree_lives_where_the_pod_can_see_it(tmp_path: Path) -> None:
    """A sandbox bind-mounts the *workspace*, at the same path on both sides.

    Anything a tool needs to run in has to be under it; a host temp dir is
    invisible to the pod no matter how correct it looks from here.
    """
    ctx = ToolContext(store=None, attempt_id="a.1", workdir=tmp_path)  # type: ignore[arg-type]
    scratch = ctx.scratch_path("base", "1700000000000")
    assert scratch.is_dir()
    assert scratch.is_relative_to(tmp_path), "the base tree must be inside the workspace"
    assert ".fleet" in scratch.parts, "and under .fleet/, which is git-excluded"


def test_the_base_tree_is_not_a_host_temp_dir() -> None:
    """Pins the actual regression: no `mkdtemp` in the base-run path."""
    import inspect

    from fleet.mcp_tools import exec_ops

    # Comments stripped: the function *documents* why mkdtemp is wrong, and a
    # check that cannot tell code from a sentence about it would forbid saying so.
    src = inspect.getsource(exec_ops._run_against_base)
    code = "\n".join(ln for ln in src.splitlines() if not ln.lstrip().startswith("#"))
    assert "mkdtemp" not in code, "a host temp dir does not exist inside the pod"
    assert "scratch_path" in code


# ---------------------------------------------- only the runtime's own words
#
# Every string below was captured from a live pod on CT 100, not invented:
#
#   docker exec --workdir /nope/tree <pod> sh -c 'echo x'
#   docker exec <pod> definitely-not-a-binary
#   docker exec fleet-does-not-exist sh -c 'echo x'
#   docker exec <pod> sh -c 'cat /nope 2>&1; exit 127'

OCI_MISSING_WORKDIR = (
    'OCI runtime exec failed: exec failed: unable to start container process: '
    'chdir to cwd ("/nope/tree") set in config.json failed: no such file or directory'
)
OCI_MISSING_BINARY = (
    "OCI runtime exec failed: exec failed: unable to start container process: "
    'exec: "definitely-not-a-binary": executable file not found in $PATH'
)
DAEMON_NO_CONTAINER = "Error response from daemon: No such container: fleet-does-not-exist"
SUITE_REAL_FAILURE = "cat: /nope: No such file or directory"


def test_both_exec_failures_are_caught_by_the_oci_prefix() -> None:
    """Docker prefixes every exec-level failure the same way, so one anchor
    covers the missing-workdir and missing-binary cases both."""
    assert _exec_never_started(_result(127, OCI_MISSING_WORKDIR))
    assert _exec_never_started(_result(126, OCI_MISSING_BINARY))


def test_daemon_level_failures_still_count() -> None:
    assert _exec_never_started(_result(127, DAEMON_NO_CONTAINER))
    assert _exec_never_started(_result(126, "Error response from daemon: Container abc is not running"))


def test_a_suite_saying_no_such_file_is_still_a_result() -> None:
    """The trap. A real command failure emits that English too, and the old
    guard matched on the bare phrase — separated from this only by
    capitalisation, i.e. one `.lower()` from converting real failures into
    infrastructure errors."""
    assert not _exec_never_started(_result(127, SUITE_REAL_FAILURE))
    assert not _exec_never_started(_result(127, SUITE_REAL_FAILURE.lower()))
    assert not _exec_never_started(_result(127, "sh: 1: x: executable file not found"))


def test_daemon_phrases_alone_are_not_enough() -> None:
    """`is not running` is ordinary English; it needs the daemon's own preamble."""
    assert not _exec_never_started(_result(127, "FAILED test_server.py: the service is not running"))
