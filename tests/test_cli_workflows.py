"""`fleet workflows` (issue #7): lists every file in the workflows dir with its
name and trigger labels, and validates each one with `fleet.workflow.load_workflow`.
A broken file — a missing required field or a bad `${...}` reference — names the
file and the problem, and the command exits non-zero."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from wp2_support import make_config

from fleet.cli import cli

VALID = (
    "name: bugfix\n"
    "trigger:\n"
    "  labels: [bug]\n"
    "stages:\n"
    "  - id: fix\n"
    "    pod: { harness: fake, model: \"${models.ic}\" }\n"
)


@pytest.fixture
def runner():
    return CliRunner()


def write_config(tmp_path: Path) -> Path:
    cfg = make_config(tmp_path)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(json.loads(cfg.model_dump_json())), encoding="utf-8")
    return path


def write_workflows(tmp_path: Path, name: str, text: str) -> None:
    d = tmp_path / "workflows"
    d.mkdir(exist_ok=True)
    (d / name).write_text(text, encoding="utf-8")


def invoke(runner: CliRunner, tmp_path: Path, *args: str):
    return runner.invoke(cli, ["workflows", "--config", str(tmp_path / "config.yaml"), *args], catch_exceptions=False)


def test_workflows_lists_a_valid_file(runner, tmp_path):
    write_config(tmp_path)
    write_workflows(tmp_path, "bugfix.yaml", VALID)
    result = invoke(runner, tmp_path)
    assert result.exit_code == 0
    assert "bugfix.yaml" in result.output
    assert "name=bugfix" in result.output
    assert "trigger.labels=[bug]" in result.output


def test_workflows_json_reports_status(runner, tmp_path):
    write_config(tmp_path)
    write_workflows(tmp_path, "bugfix.yaml", VALID)
    result = invoke(runner, tmp_path, "--json")
    assert result.exit_code == 0
    document = json.loads(result.output)
    assert document["workflows"] == [
        {"file": "bugfix.yaml", "status": "ok", "name": "bugfix", "trigger.labels": ["bug"]}
    ]


def test_workflows_names_a_missing_required_field(runner, tmp_path):
    write_config(tmp_path)
    write_workflows(tmp_path, "broken.yaml", "trigger: { labels: [bug] }\nstages:\n  - id: fix\n")
    result = invoke(runner, tmp_path)
    assert result.exit_code == 1
    assert "broken.yaml" in result.output
    assert "INVALID" in result.output
    assert "name" in result.output  # the missing required field, named


def test_workflows_names_a_bad_reference(runner, tmp_path):
    write_config(tmp_path)
    write_workflows(tmp_path, "broken.yaml", VALID.replace("${models.ic}", "${models.nope}"))
    result = invoke(runner, tmp_path)
    assert result.exit_code == 1
    assert "broken.yaml" in result.output
    assert "models.nope" in result.output


def test_workflows_keeps_going_when_one_of_many_is_broken(runner, tmp_path):
    write_config(tmp_path)
    write_workflows(tmp_path, "bugfix.yaml", VALID)
    write_workflows(tmp_path, "broken.yaml", "not even yaml: [")
    result = invoke(runner, tmp_path)
    assert result.exit_code == 1
    assert "OK" in next(line for line in result.output.splitlines() if "bugfix.yaml" in line)
    assert "INVALID" in next(line for line in result.output.splitlines() if "broken.yaml" in line)
