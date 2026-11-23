"""`tests.run against=base` carries the branch's tests into the base tree.

Measured on CT 100, 2026-09-11 06:00–16:00Z: 491 `tests.run` calls, 29
`tests-red-green` evidences. Of 197 green branch runs, 87 had a base run under
a *different* command — the pod had seeded its new test module into the base
worktree with a `cp …&&` prefix, because the base tree did not have it — and
`_last_base_result` pairs on the command digest, so no pair formed, verify
recorded a `tests-red-green` gap, the critic held on "evidence only" twice, and
the run parked. 37 parked-held runs at the time of writing, every one with the
code called correct.

The base tree now carries the branch's new and changed test files itself, so
the identical command runs on both sides.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from fleet.mcp_tools.context import ToolContext
from fleet.mcp_tools.exec_ops import _run_readonly_tests, overlay_branch_tests, overlay_test_paths

pytestmark = pytest.mark.anyio


def test_only_test_paths_are_overlaid() -> None:
    changed = [
        "mcp/tests/test_template_lift.py",
        "mcp/tests/conftest.py",
        "client/__tests__/features/Foo.test.tsx",
        "client/e2e/layout.spec.ts",
        "ingest/tests/fixtures/pprbd_eval/labels.yaml",
        "mcp/templates/fills.py",
        "client/src/features/Foo.tsx",
        "docs/plan.md",
        "",
    ]
    assert overlay_test_paths(changed) == [
        "client/__tests__/features/Foo.test.tsx",
        "client/e2e/layout.spec.ts",
        "ingest/tests/fixtures/pprbd_eval/labels.yaml",
        "mcp/tests/conftest.py",
        "mcp/tests/test_template_lift.py",
    ]


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


async def test_the_base_tree_gets_the_branch_tests_and_nothing_else(tmp_path: Path) -> None:
    repo = tmp_path / "ws"
    repo.mkdir()
    _git("init", "-q", "-b", "master", cwd=repo)
    _git("config", "user.email", "t@t", cwd=repo)
    _git("config", "user.name", "t", cwd=repo)
    (repo / "pkg").mkdir()
    (repo / "pkg" / "mod.py").write_text("def f():\n    return 1\n")
    (repo / "tests").mkdir()
    (repo / "tests" / "test_old.py").write_text("def test_old():\n    assert True\n")
    _git("add", "-A", cwd=repo)
    _git("commit", "-qm", "base", cwd=repo)
    base = _git("rev-parse", "HEAD", cwd=repo).strip()

    # The branch: a source change, a NEW test module, a MODIFIED old test, and
    # an uncommitted edit to the new test (the pod may not have committed yet).
    _git("checkout", "-qb", "fix/x", cwd=repo)
    (repo / "pkg" / "mod.py").write_text("def f():\n    return 2\n")
    (repo / "tests" / "test_new.py").write_text("from pkg.mod import f\n\ndef test_new():\n    assert f() == 2\n")
    (repo / "tests" / "test_old.py").write_text("def test_old():\n    assert 1 == 1\n")
    _git("add", "-A", cwd=repo)
    _git("commit", "-qm", "fix", cwd=repo)
    (repo / "tests" / "test_new.py").write_text(
        "from pkg.mod import f\n\ndef test_new():\n    assert f() == 2  # edited\n"
    )

    tree = tmp_path / "base-tree"
    _git("worktree", "add", "--detach", "-q", str(tree), base, cwd=repo)
    ctx = ToolContext(store=None, attempt_id="a.1", workdir=repo)  # type: ignore[arg-type]

    copied = await overlay_branch_tests(ctx, tree, base)

    assert copied == ["tests/test_new.py", "tests/test_old.py"]
    assert "# edited" in (tree / "tests" / "test_new.py").read_text(), "the working tree wins, not the last commit"
    assert (tree / "tests" / "test_old.py").read_text() == "def test_old():\n    assert 1 == 1\n"
    assert (tree / "pkg" / "mod.py").read_text() == "def f():\n    return 1\n", (
        "source stays at base: the red must be real"
    )


async def test_readonly_base_runs_new_branch_tests_with_identical_command(tmp_path: Path) -> None:
    """The actual container script must run new tests on old code, not old tests."""
    import sys

    repo = tmp_path / "review ' copy"
    repo.mkdir()
    _git("init", "-q", "-b", "master", cwd=repo)
    _git("config", "user.email", "t@t", cwd=repo)
    _git("config", "user.name", "t", cwd=repo)
    (repo / "answer.py").write_text("value = 1\n")
    (repo / "tests").mkdir()
    (repo / "tests/test_old.py").write_text("assert True\n")
    _git("add", ".", cwd=repo)
    _git("commit", "-qm", "base", cwd=repo)
    base = _git("rev-parse", "HEAD", cwd=repo).strip()
    _git("update-ref", "refs/remotes/origin/master", base, cwd=repo)
    _git("checkout", "-qb", "fix/x", cwd=repo)
    (repo / "answer.py").write_text("value = 2\n")
    (repo / "tests/test new's.py").write_text("from answer import value\nassert value == 2\n")
    _git("add", ".", cwd=repo)
    _git("commit", "-qm", "fix", cwd=repo)
    head = _git("rev-parse", "HEAD", cwd=repo)
    ctx = ToolContext(
        store=None,
        attempt_id="a.1",
        workdir=repo,
        base="master",
        sandbox_container="container",
        readonly_workspace=True,
    )

    async def local_transport(cmd, **kwargs):
        return await ctx._run_on_host(cmd, where=str(repo), limit=kwargs.get("timeout_s", 30))

    ctx.run_cmd = local_transport
    import shlex

    # A suite discovering tests would falsely pass on base without the overlay.
    command = shlex.join(
        [
            sys.executable,
            "-c",
            "import runpy; from pathlib import Path; [runpy.run_path(str(p)) for p in Path('tests').glob('*.py')]",
        ]
    )
    red = await _run_readonly_tests(ctx, command, "base", 30)
    green = await _run_readonly_tests(ctx, command, "branch", 30)
    assert red.code == 1 and "AssertionError" in red.err, red.text
    assert green.ok, green.text
    assert _git("rev-parse", "HEAD", cwd=repo) == head
    assert not _git("status", "--porcelain", cwd=repo)
    assert (repo / "answer.py").read_text() == "value = 2\n"
