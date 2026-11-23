"""`_local_ignore` must actually land `.fleet/` in `.git/info/exclude`.

Measured on f136.2 (issue #97, attempt 2): after five evidence writes through
`tests.run` / `build.run` — each of which calls `ToolContext.artifact_path` →
`_local_ignore(".fleet/")` — the workspace's `.git/info/exclude` was untouched:
mtime at workspace-creation time, content still the default template, and
`.fleet/` untracked in `git status`, where a pathless `git add -A` could sweep
it into a commit.

The exact call works from inside the pod, so the failure is host-side. fleetd
runs as root while a sandboxed workspace is chowned to the pod's uid (#51), and
git refuses such a repo with `fatal: detected dubious ownership` — which is
precisely why every governed host-side git call in this codebase carries
`safe.directory` (see `sentinel.SAFE_DIRECTORY_ARGS`). `_local_ignore` was the
one host-side git call that did not, and its silent `return` on a failed
`rev-parse` plus bare `except: pass` made the refusal invisible.

The uid split cannot be built inside a pod (no root, no capabilities), so the
refusal is modelled: the `subprocess.run` below answers with exactly what git
emits when the argv does not carry a `safe.directory` flag, and defers to the
real git when it does.
"""

from __future__ import annotations

import logging
import subprocess
from pathlib import Path

import pytest

from fleet.mcp_tools import context as context_mod
from fleet.mcp_tools.context import ToolContext


def git(where: Path, *args: str) -> str:
    """Run git in `where`, failing the test loudly on a non-zero exit."""
    done = subprocess.run(["git", *args], cwd=where, capture_output=True, text=True, check=True)
    return done.stdout.strip()


def _make_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "ws"
    repo.mkdir()
    git(repo, "init", "-q")
    return repo


def _dubious_refusal(workdir: Path) -> subprocess.CompletedProcess:
    """What the host's git answers when the repo's owner is not the daemon's uid."""
    return subprocess.CompletedProcess(
        args=["git", "rev-parse", "--git-path", "info/exclude"],
        returncode=128,
        stdout="",
        stderr=f"fatal: detected dubious ownership in repository at '{workdir}'\n",
    )


def _host_git(workdir: Path):
    """A `subprocess.run` as seen from a root daemon over a chowned workspace.

    The exclude lookup is refused without a `safe.directory` flag, as git
    refuses it on the host; with the flag the real git runs, and it accepts.
    """
    real = subprocess.run

    def fake_run(args, *a, **kw):
        argv = [str(x) for x in args]
        if "rev-parse" in argv and "--git-path" in argv and not any(x.startswith("safe.directory") for x in argv):
            return _dubious_refusal(workdir)
        return real(list(args), *a, **kw)

    return fake_run


def test_a_chowned_workspace_still_gets_the_exclude(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The f136.2 failure, end to end: the host git refuses, `.fleet/` never lands.

    Carrying the same `safe.directory` flag the governed git surface already
    carries, the same lookup succeeds and the entry reaches `info/exclude`.
    """
    repo = _make_repo(tmp_path)
    ctx = ToolContext(store=None, attempt_id="a.1", workdir=repo)  # type: ignore[arg-type]
    monkeypatch.setattr(context_mod.subprocess, "run", _host_git(repo))

    ctx.artifact_path("evidence.log")

    entries = (repo / ".git" / "info" / "exclude").read_text(encoding="utf-8").split()
    assert ".fleet/" in entries, "the exclusion never reached .git/info/exclude"
    assert ".fleet" not in git(repo, "status", "--porcelain"), "a pathless `git add -A` would sweep the artifacts in"


def test_a_refused_lookup_is_not_silent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The issue's ask: log on failure, never a bare `except: pass`."""
    repo = _make_repo(tmp_path)
    ctx = ToolContext(store=None, attempt_id="a.1", workdir=repo)  # type: ignore[arg-type]
    monkeypatch.setattr(context_mod.subprocess, "run", lambda args, *a, **kw: _dubious_refusal(repo))

    with caplog.at_level(logging.WARNING, logger="fleet.mcp.context"):
        ctx._local_ignore(".fleet/")

    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert any("dubious ownership" in m for m in warnings), f"the refusal was swallowed: {warnings}"


def test_a_non_repo_workdir_stays_a_quiet_noop(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A workspace without a repo is a legitimate no-op, not a fault to warn about."""
    ctx = ToolContext(store=None, attempt_id="a.1", workdir=tmp_path)  # type: ignore[arg-type]

    with caplog.at_level(logging.DEBUG, logger="fleet.mcp.context"):
        path = ctx.artifact_path("evidence.log")

    assert path.parent.is_dir()
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert not warnings, f"a non-repo workdir is not a fault: {warnings}"


def test_the_entry_is_written_once_and_worktrees_share_the_exclude(tmp_path: Path) -> None:
    """Idempotency, and the worktree shape (`.git` a file) the rev-parse lookup exists for."""
    repo = _make_repo(tmp_path)
    git(repo, "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q", "--allow-empty", "-m", "init")
    ctx = ToolContext(store=None, attempt_id="a.1", workdir=repo)  # type: ignore[arg-type]
    ctx.artifact_path("a.log")
    ctx.artifact_path("b.log")

    entries = (repo / ".git" / "info" / "exclude").read_text(encoding="utf-8").split()
    assert entries.count(".fleet/") == 1

    wt = tmp_path / "wt"
    git(repo, "worktree", "add", "-q", str(wt), "HEAD")
    assert (wt / ".git").is_file(), "a linked worktree keeps `.git` as a file"
    ToolContext(store=None, attempt_id="a.2", workdir=wt).artifact_path("c.log")  # type: ignore[arg-type]

    entries = (repo / ".git" / "info" / "exclude").read_text(encoding="utf-8").split()
    assert entries.count(".fleet/") == 1, "the worktree writes through the shared gitdir"
