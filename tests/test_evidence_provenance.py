"""cornerstone/fleet#243 — provenance must fail closed and read across the uid seam.

The production bug: `provenance()` shells out to git from the host (fleetd, root)
into a workspace owned by the sandbox user (uid 999). Git answers "dubious
ownership", the `git()` wrapper turns the non-zero exit into `""`, `dirty` reads
false, so a record is written `clean:true` with *blank* shas — a binding that can
never match the PR head, so the merge gate discards every kind and withholds the
merge. The record fails *open*, and `fleet status` never shows that it happened.

These tests pin the three behaviours the fix must carry:

1. a workspace git cannot read is **not clean** (a blank sha is never `clean`);
2. a workspace owned by another uid **is** read once git is given
   `-c safe.directory=<path>` (the host-side uid seam, same as #64/#115);
3. a required kind whose recorded evidence carries a blank provenance is reported
   as `evidence unbound`, not `missing evidence`.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from wp2_support import REPO, make_attempt, make_config, make_reconcile

from fleet.evidence import provenance
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State
from fleet.workflow import Stage


@pytest.fixture
async def ci_world(store, tmp_path):
    """A run in CI_WAIT with a PR open, wired to the local bare origin (cf. test_ci_recovery)."""
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Regression", labels=["bug"])
    run, attempt = await make_attempt(store, state=State.CI_WAIT)
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    await store.add_event(attempt.id, EventKind.PUSH, {"pr": pr.number})
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    return SimpleNamespace(cfg=cfg, store=store, gitea=gitea, run=run, attempt=attempt, pr=pr, loop=loop)


def _git(cwd: Path, *args: str) -> str:
    proc = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True)
    assert proc.returncode == 0, f"git {' '.join(args)} failed: {proc.stderr}"
    return proc.stdout


def _init_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-b", "master")
    _git(path, "config", "user.email", "seed@fleet.test")
    _git(path, "config", "user.name", "seed")
    (path / "README.md").write_text("# testbed\n", encoding="utf-8")
    (path / "src").mkdir()
    (path / "src" / "thing.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(path, "add", "-A")
    _git(path, "commit", "-m", "seed")
    return path


def _is_root() -> bool:
    return hasattr(os, "geteuid") and os.geteuid() == 0


# --------------------------------------------------------------- fail closed


def test_provenance_fails_closed_when_git_cannot_read_the_workspace(tmp_path):
    """A directory git cannot resolve is not clean — a blank sha is never `clean`."""
    bare = tmp_path / "not-a-repo"
    bare.mkdir()
    prov = provenance(bare, "master")
    assert prov["head_sha"] == ""
    assert prov["tree_sha"] == ""
    # The bug: this was `clean: True` with the blank shas above, a record that
    # could never bind. It must fail closed.
    assert prov["clean"] is False


def test_provenance_is_clean_on_a_normal_workspace(tmp_path):
    """The fail-closed path must not flip a genuine clean tree to unclean."""
    ws = _init_repo(tmp_path / "ws")
    prov = provenance(ws, "master")
    assert prov["head_sha"]
    assert prov["base_sha"]
    assert prov["tree_sha"]
    assert prov["clean"] is True


# ---------------------------------------------------- host-side uid seam (#243)


@pytest.mark.skipif(not _is_root(), reason="chown to a foreign uid needs root")
def test_provenance_reads_a_workspace_owned_by_another_uid(tmp_path):
    """fleetd (root) must read an agent-owned workspace without a global safe.directory.

    Without `-c safe.directory=<path>` git answers "dubious ownership" and the
    shas come back blank; with it, the workspace reads clean with real shas.
    """
    ws = _init_repo(tmp_path / "foreign")
    other = 12345
    subprocess.run(["chown", "-R", f"{other}:{other}", str(ws)], check=True)
    prov = provenance(ws, "master")
    # rev-parse must have succeeded despite the ownership mismatch.
    assert prov["head_sha"] != "", f"dubious ownership not bypassed: {prov}"
    assert prov["clean"] is True


# ------------------------------------------------- gate says unbound, not missing


async def test_gate_reports_unbound_not_missing(ci_world, tmp_path):
    """A required kind with a blank provenance is `evidence unbound`, not `missing`."""
    w = ci_world
    artifact = tmp_path / "tests.log"
    artifact.write_text("base failed; branch passed")
    # The exact shape the host wrote before the fix: clean:true, every sha blank.
    blank = {"clean": True, "base_sha": "", "head_sha": "", "tree_sha": "", "environment": "0" * 64}
    await w.store.add_event(
        w.attempt.id,
        EventKind.EVIDENCE,
        {"type": "tests-red-green", "ok": True, "cmd": "pytest", "artifact_path": str(artifact), "provenance": blank},
    )
    stage = Stage(id="verify", gates=["tests-red-green"])
    assert await w.loop.verify_gates(w.attempt, None, None, stage) == (False, "evidence unbound: tests-red-green")


def test_ignored_generated_context_does_not_break_provenance(tmp_path):
    repo = _init_repo(tmp_path / "checkout")
    (repo / ".git/info/exclude").write_text("/CONTEXT.md\n")
    (repo / "CONTEXT.md").write_text("Generated instructions\n")
    result = provenance(repo, "master")
    assert result["clean"] is True
    assert result["tree_sha"] == _git(repo, "rev-parse", "HEAD^{tree}").strip()
