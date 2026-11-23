"""`tests.run against=base`: the base tree must be writable by the pod's uid (#270).

Run 6669 (pod-6669.1, fixing #257) hit the split: `git worktree add` runs on the
host as the fleet-mcp uid (root — git is the governed surface, #51) while the
agent's command runs in the pod as the pod's uid. Every file the checkout
created was therefore `rw-r--r--` root: the pod's `cp … tests/test_mcp.py`
failed `Permission denied`, `uv run pytest` failed creating
`…/tree/.venv` (os error 13). The worktree is built *for the pod* — inside the
workspace precisely so a base tree exists on the pod's side of the mount — and
the pod could only read it.

The fix hands the throwaway base tree to the pod's uid:gid, the same handover
the sentinel does for the workspace at start (#51), using the identity it
already passes to fleet-mcp for this very ownership split (`safe.directory`
exists because of it). The handover is recursive — the pod's command creates
files and directories all over the checkout — and must happen strictly before
the command runs.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from fleet.mcp_tools import exec_ops
from fleet.mcp_tools.context import CmdResult, ToolContext, ToolError

POD_UID = 12345  # a foreign uid: not the test's, and not a user on most boxes


def _git(path: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-c", "safe.directory=*", *args], cwd=str(path), capture_output=True, text=True
    )
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc.stdout


def _init_repo(path: Path) -> Path:
    """A one-commit repo: `master` exists locally, so `merge_base` resolves."""
    path.mkdir(parents=True)
    _git(path, "init", "-b", "master")
    _git(path, "config", "user.email", "t@fleet.test")
    _git(path, "config", "user.name", "t")
    (path / "README.md").write_text("# t\n", encoding="utf-8")
    (path / "src").mkdir()
    (path / "src" / "app.py").write_text("X = 1\n", encoding="utf-8")
    _git(path, "add", "-A")
    _git(path, "commit", "-m", "seed")
    return path


def _is_root() -> bool:
    return hasattr(os, "geteuid") and os.geteuid() == 0


def test_the_suite_runs_async_tests(request: pytest.FixtureRequest) -> None:
    """The red/green pair is only valid if the async half actually ran.

    This file doubles as a copied test run outside the repo (the #270 evidence
    command), where the pyproject's `asyncio_mode = "auto"` only arrives via
    `-c`. If it is missing, the async tests below skip silently and a green
    exit would be a fake green.
    """
    assert request.config.getini("asyncio_mode") == "auto"


async def test_sandboxed_base_tree_is_handed_to_the_pod_uid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The host makes the tree, the pod writes in it: the handover sits between.

    `_run_against_base` must chown the exact tree the command will cd into, to
    the pod's uid *and* gid, and only before the command runs. On the pre-fix
    tree this fails: there is no `_chown_tree` for the monkeypatch to attach
    to, and no handover step to observe.
    """
    ws = _init_repo(tmp_path / "ws")
    ctx = ToolContext(
        store=None,  # type: ignore[arg-type]
        attempt_id="abcd.1",
        workdir=ws,
        base="master",
        sandbox_container="fleet-abcd.1",
        sandbox_uid=4242,
        sandbox_gid=4243,
    )
    seq: list[str] = []
    hands: list[tuple[Path, int, int]] = []

    def _fake_chown(tree: Path, uid: int, gid: int | None) -> None:
        # Sync, like the real handover: `_run_against_base` runs it in a
        # thread so the walk over the checkout does not hold the event loop.
        hands.append((Path(tree), uid, gid))
        seq.append("chown")

    monkeypatch.setattr(exec_ops, "_chown_tree", _fake_chown)

    async def _pod_cmd(self, cmd, *, cwd=None, timeout_s=None, on_host=False):  # noqa: ANN001
        seq.append("run")
        # The pod's side of the boundary: a write into the tree. Without the
        # handover this is exactly the `Permission denied` of run 6669.
        (Path(cwd) / "probe").write_text("pod wrote this\n", encoding="utf-8")
        return CmdResult(code=0, out="ok", err="")

    monkeypatch.setattr(ToolContext, "run_cmd", _pod_cmd)

    result = await exec_ops._run_against_base(ctx, "cp x tests/", None)
    assert result.ok
    assert seq == ["chown", "run"], "the tree must be handed over before the command runs"
    assert len(hands) == 1
    tree, uid, gid = hands[0]
    assert (uid, gid) == (4242, 4243), "the handover must use the pod's uid and gid"
    assert tree.is_absolute()
    assert ".fleet" in tree.parts and "base" in tree.parts, "the base tree lives in the workspace"


async def test_unsandboxed_base_tree_is_left_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No pod, no split: a node run must not chown (the pre-#51 behaviour).

    Green on both sides of the fix — it guards that the handover does not
    leak into attempts that run on the host, where the tree's uid is already
    the command's.
    """
    ws = _init_repo(tmp_path / "ws")
    ctx = ToolContext(store=None, attempt_id="abcd.1", workdir=ws, base="master")  # type: ignore[arg-type]
    hands: list[tuple[Path, int, int]] = []

    def _fake_chown(tree: Path, uid: int, gid: int | None) -> None:
        hands.append((Path(tree), uid, gid))

    monkeypatch.setattr(exec_ops, "_chown_tree", _fake_chown, raising=False)

    ran: list[Path] = []

    async def _host_cmd(self, cmd, *, cwd=None, timeout_s=None, on_host=False):  # noqa: ANN001
        ran.append(Path(cwd))
        return CmdResult(code=0, out="ok", err="")

    monkeypatch.setattr(ToolContext, "run_cmd", _host_cmd)

    result = await exec_ops._run_against_base(ctx, "true", None)
    assert result.ok
    assert hands == [], "no pod, nothing to hand over"
    assert len(ran) == 1 and ".fleet" in ran[0].parts


async def test_sandboxed_without_a_known_pod_uid_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sandboxed but uid unknown: refuse, don't manufacture an EACCES red.

    Proceeding here would recreate the reported defect — a root-owned tree the
    pod cannot write — and report the pod's `Permission denied` as a red base,
    which is the one verdict a broken environment must never get to cast.
    """
    ws = _init_repo(tmp_path / "ws")
    ctx = ToolContext(
        store=None,  # type: ignore[arg-type]
        attempt_id="abcd.1",
        workdir=ws,
        base="master",
        sandbox_container="fleet-abcd.1",
        # sandbox_uid left at None: the sentinel never passed it
    )
    # No monkeypatch: if the code reaches for the handover anyway, a chown with
    # an unknown uid raises (and is not a ToolError), so the test still fails.

    with pytest.raises(ToolError, match="pod's uid is unknown"):
        await exec_ops._run_against_base(ctx, "true", None)


@pytest.mark.skipif(not _is_root(), reason="chown to a foreign uid needs root")
@pytest.mark.skipif(shutil.which("setpriv") is None, reason="setpriv not available")
async def test_a_foreign_pod_uid_can_write_the_base_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The defect as reported: a host-made tree, a pod-uid writer, EACCES.

    The pod's side of the boundary is faked with `setpriv`: the command runs
    as the pod's uid exactly as `docker exec --user <uid>:<gid>` does. The
    probe writes into the tree *and* a subdirectory — a handover that stops at
    the top directory leaves the first `mkdir` in a subdirectory on EACCES.
    Pre-fix, the tree is the test's uid and the probe fails with
    `Permission denied`; post-fix, the recursive chown makes both writes land.
    """
    ws = _init_repo(tmp_path / "ws")
    ctx = ToolContext(
        store=None,  # type: ignore[arg-type]
        attempt_id="abcd.1",
        workdir=ws,
        base="master",
        sandbox_container="fleet-abcd.1",
        sandbox_uid=POD_UID,
        sandbox_gid=POD_UID,
    )

    async def _pod_cmd(self, cmd, *, cwd=None, timeout_s=None, on_host=False):  # noqa: ANN001
        proc = await asyncio.create_subprocess_exec(
            "setpriv",
            "--reuid",
            str(POD_UID),
            "--regid",
            str(POD_UID),
            "--clear-groups",
            "bash",
            "-o",
            "pipefail",
            "-c",
            cmd,
            cwd=str(cwd),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await proc.communicate()
        return CmdResult(
            code=proc.returncode if proc.returncode is not None else 0,
            out=out.decode(errors="replace"),
            err=err.decode(errors="replace"),
        )

    monkeypatch.setattr(ToolContext, "run_cmd", _pod_cmd)
    probe = "id -u > .probe && mkdir .sub && id -u > .sub/p && rm -rf .probe .sub"
    result = await exec_ops._run_against_base(ctx, probe, None)
    assert result.ok, f"the pod's uid could not write the base tree: {result.text}"
