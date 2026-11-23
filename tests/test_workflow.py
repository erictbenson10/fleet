"""Where `workflows/` lives, and that an installed package finds its copy.

The fallback in `workflows_dir()` has to work both ways the package gets
imported: an editable src-layout checkout (the workflows live at the repo root,
one level above `src/`) and an installed wheel (the workflows are force-included
next to `fleet/`, see pyproject.toml). Before #182 only the checkout shape
existed, so a non-editable install — the shape a pod's test run takes — fell
back to a directory that does not exist, loaded zero workflows, and silently
disarmed trigger labels, the fix-stage tool allowlist and the prompt-version
stamp. The four reconcile/queue tests that rely on the packaged workflow are
the red end of this; these tests pin the load path itself, in both shapes.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import fleet.workflow as workflow
from fleet.workflow import WORKFLOWS_DIR_ENV

REPO = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("field", ["wall_s", "tokens", "stall_s"])
@pytest.mark.parametrize("value", [0, -1])
def test_workflow_budget_cannot_disable_a_guard(field, value):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        workflow.WorkflowSpec(name="test", pod_budget={field: value})


def test_shipped_extraction_has_an_explicit_wall_budget_only():
    from fleet.config import Config
    from fleet.model import Limits

    spec = workflow.load_workflow(REPO / "workflows/extract.yaml", Config())
    limits = spec.pod_budget.limits(Limits(wall_s=3600, tokens=1234, stall_s=900))
    assert (limits.wall_s, limits.tokens, limits.stall_s) == (10800, 1234, 900)


@pytest.fixture(autouse=True)
def _no_env_dir(monkeypatch):
    monkeypatch.delenv(WORKFLOWS_DIR_ENV, raising=False)


def _point_at(monkeypatch, package_file: Path) -> None:
    """Make `workflows_dir()` resolve as if `fleet/` lived at `package_file`'s parent."""
    monkeypatch.setattr(workflow, "__file__", str(package_file))


def test_workflows_dir_falls_back_to_the_bundled_copy_in_an_installed_package(monkeypatch, tmp_path) -> None:
    """A wheel ships `workflows/` next to `fleet/`, so the fallback finds it there."""
    pkg = tmp_path / "site-packages" / "fleet"
    (pkg / "workflows").mkdir(parents=True)
    (pkg / "workflow.py").write_text("", encoding="utf-8")
    _point_at(monkeypatch, pkg / "workflow.py")
    assert workflow.workflows_dir() == pkg / "workflows"


def test_workflows_dir_falls_back_to_the_checkout_root_in_an_editable_install(monkeypatch, tmp_path) -> None:
    """A src-layout checkout has no in-package copy; the repo root is one up from `src/`."""
    root = tmp_path / "repo"
    pkg = root / "src" / "fleet"
    pkg.mkdir(parents=True)
    (root / "workflows").mkdir()
    (pkg / "workflow.py").write_text("", encoding="utf-8")
    _point_at(monkeypatch, pkg / "workflow.py")
    assert workflow.workflows_dir() == root / "workflows"


def test_workflows_dir_keeps_the_operator_and_config_precedence(monkeypatch, tmp_path) -> None:
    """The env var and the config's neighbour still beat the bundled copy."""
    pkg = tmp_path / "site-packages" / "fleet"
    (pkg / "workflows").mkdir(parents=True)
    (pkg / "workflow.py").write_text("", encoding="utf-8")
    _point_at(monkeypatch, pkg / "workflow.py")

    deploy = tmp_path / "deploy"
    deploy.mkdir()
    (deploy / "config.yaml").write_text("name: t\n", encoding="utf-8")
    (deploy / "workflows").mkdir()
    assert workflow.workflows_dir(str(deploy / "config.yaml")) == deploy / "workflows"

    env_dir = tmp_path / "env-workflows"
    env_dir.mkdir()
    monkeypatch.setenv(WORKFLOWS_DIR_ENV, str(env_dir))
    assert workflow.workflows_dir(str(deploy / "config.yaml")) == env_dir
    assert workflow.workflows_dir(None) == env_dir


def test_an_installed_wheel_finds_its_own_workflows(tmp_path) -> None:
    """The shape the pod suite (and every non-editable install) runs in.

    Build the wheel, install it into a throwaway venv, and ask the installed
    package where its workflows are. Before #182 this returned a directory that
    does not exist, `load_workflows` gave up with `{}`, and the reconcile/queue
    tests hit `KeyError: 'bugfix'` with no prompt version on the attempts.
    """
    if shutil.which("uv") is None:
        pytest.skip("uv is not on PATH; the wheel cannot be built here")
    dist = tmp_path / "dist"
    subprocess.run(["uv", "build", "--wheel", "-o", str(dist)], cwd=REPO, check=True, capture_output=True)
    wheel = next(dist.glob("*.whl"))

    venv = tmp_path / "venv"
    subprocess.run(
        ["uv", "venv", str(venv), "--python", sys.executable], cwd=REPO, check=True, capture_output=True
    )
    subprocess.run(
        ["uv", "pip", "install", "--python", str(venv / "bin" / "python"), str(wheel)],
        cwd=REPO,
        check=True,
        capture_output=True,
    )

    check = (
        "import json\n"
        "from fleet import workflow\n"
        "from fleet.originators.uitest import suite_path, load_suite\n"
        "from fleet.config import Config\n"
        "cfg = Config()\n"
        "wfs = workflow.load_workflows(None, cfg)\n"
        "fix = wfs['bugfix'].stage('fix')\n"
        "prompt = wfs['bugfix'].resolve_prompt(fix)\n"
        "print(json.dumps({\n"
        "    'dir': str(workflow.workflows_dir()),\n"
        "    'names': sorted(wfs),\n"
        "    'tools': fix.pod.tools,\n"
        "    'prompt': str(prompt),\n"
        "    'prompt_exists': bool(prompt and prompt.exists()),\n"
        "    'suite_exists': bool(suite_path().is_file() and load_suite()),\n"
        "}))\n"
    )
    out = subprocess.run(
        [str(venv / "bin" / "python"), "-c", check], capture_output=True, text=True, check=True, cwd=tmp_path
    )
    doc = json.loads(out.stdout)
    from fleet.config import Config

    expected = workflow.load_workflows(REPO / "workflows", Config())
    assert doc["names"] == sorted(expected)
    assert {"bugfix", "feature", "full-stack", "meeting", "plan-extract"} <= set(doc["names"])
    assert doc["suite_exists"], "browser scenarios must survive wheel installation"
    assert doc["tools"], "the fix stage's allowlist must survive the install"
    assert doc["prompt"].endswith("prompts/fix.md")
    assert doc["prompt_exists"]
