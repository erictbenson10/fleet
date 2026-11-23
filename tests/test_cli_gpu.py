"""`fleet gpu up|down N` (issues #2, #98): ssh + systemctl + curl readiness.

Every remote call goes through :func:`fleet.cli.gpu.ssh`, so these tests patch
that one function and drive the real click group — no box, no network. The
host, units and ports come from `gpu:` in config.yaml: PR #50 hardcoded the
Mac ssh alias `hypervisor-host`, which resolves neither in the CI runner nor on the
fleet CT, and that is what these tests hold down.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
import yaml
from click.testing import CliRunner
from wp2_support import make_config

from fleet.cli import cli, gpu


def completed(returncode: int = 0, stdout: str = "", stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(args=["ssh"], returncode=returncode, stdout=stdout, stderr=stderr)


def ssh_side_effects(*steps: subprocess.CompletedProcess[str]):
    return list(steps)


def commands_of(ssh_mock: Any) -> list[str]:
    """The remote command of each call — `ssh(cfg, cmd)`, so argument 1."""
    return [call.args[1] for call in ssh_mock.call_args_list]


@pytest.fixture
def runner():
    return CliRunner()


@pytest.fixture
def config(tmp_path: Path, monkeypatch) -> Path:
    """A config file with the default `gpu:` block, and no ambient overrides."""
    monkeypatch.delenv(gpu.HOST_ENV, raising=False)
    cfg = make_config(tmp_path)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(json.loads(cfg.model_dump_json())), encoding="utf-8")
    return path


def invoke(runner: CliRunner, config: Path, *args: str):
    return runner.invoke(cli, ["gpu", *args, "--config", str(config)], catch_exceptions=False)


# ------------------------------------------------------------------ the config


def test_the_host_comes_from_the_config_not_a_laptop_alias(config: Path) -> None:
    cfg = gpu.gpu_config(str(config))
    assert cfg.host == "root@10.0.1.10"
    with mock.patch.object(subprocess, "run") as run_mock:
        run_mock.return_value = completed(stdout="active\n")
        assert gpu.ssh(cfg, "echo hi") is run_mock.return_value
    argv = run_mock.call_args.args[0]
    assert argv[0] == "ssh" and argv[-2] == "root@10.0.1.10" and argv[-1] == "echo hi"


def test_the_host_env_overrides_the_config(config: Path, monkeypatch) -> None:
    monkeypatch.setenv(gpu.HOST_ENV, "root@10.9.9.9")
    assert gpu.gpu_config(str(config)).host == "root@10.9.9.9"


def test_units_and_ports_come_from_the_config(runner: CliRunner, config: Path, tmp_path: Path) -> None:
    """A fleet that renames its units does not need a code change."""
    doc = yaml.safe_load(config.read_text(encoding="utf-8"))
    doc["gpu"] = {"host": "root@10.9.9.9", "units": {3: "vllm-other@3"}, "ports": {3: 9100}, "resident": []}
    other = tmp_path / "other.yaml"
    other.write_text(yaml.safe_dump(doc), encoding="utf-8")

    steps = ssh_side_effects(
        completed(stdout="inactive\n"), completed(), completed(stdout="200\n"), completed(stdout="active\n")
    )
    with mock.patch.object(gpu, "ssh", side_effect=steps) as ssh_mock, mock.patch.object(gpu.time, "sleep"):
        result = invoke(runner, other, "up", "3")

    assert result.exit_code == 0, result.output
    commands = commands_of(ssh_mock)
    assert commands[1] == "systemctl start vllm-other@3"
    assert "http://127.0.0.1:9100/v1/models" in commands[2]


# ------------------------------------------------------------------- up / down


def test_gpu_up_success(runner: CliRunner, config: Path) -> None:
    steps = ssh_side_effects(
        completed(stdout="inactive\n"),  # before: systemctl is-active
        completed(),  # systemctl start vllm-qwen@1
        completed(stdout="503\n"),  # poll 1: not serving yet
        completed(stdout="200\n"),  # poll 2: reachable
        completed(stdout="active\n"),  # after: systemctl is-active
    )
    with mock.patch.object(gpu, "ssh", side_effect=steps) as ssh_mock, mock.patch.object(gpu.time, "sleep"):
        result = invoke(runner, config, "up", "1")

    assert result.exit_code == 0, result.output
    assert "before vllm-qwen@1 on root@10.0.1.10: inactive" in result.output
    assert "vllm-qwen@1: active" in result.output
    assert "reachable" in result.output
    commands = commands_of(ssh_mock)
    assert commands[0] == "systemctl is-active vllm-qwen@1"
    assert commands[1] == "systemctl start vllm-qwen@1"
    assert commands[2] == "curl -sS -o /dev/null -m 8 -w '%{http_code}' http://127.0.0.1:8002/v1/models"


def test_gpu_down_systemctl_failure(runner: CliRunner, config: Path) -> None:
    steps = ssh_side_effects(
        completed(stdout="active\n"),
        completed(returncode=1, stderr="Job for vllm-qwen@1.service failed. See 'systemctl status'.\n"),
        completed(stdout="failed\n"),
    )
    with mock.patch.object(gpu, "ssh", side_effect=steps), mock.patch.object(gpu.time, "sleep") as sleep_mock:
        result = invoke(runner, config, "down", "1")

    assert result.exit_code == 1
    assert "stop failed" in result.output
    assert "Job for vllm-qwen@1.service failed" in result.output
    assert "after vllm-qwen@1: failed" in result.output
    sleep_mock.assert_not_called()  # readiness polling never starts after a systemctl failure


def test_gpu_up_readiness_timeout(runner: CliRunner, config: Path) -> None:
    class FakeClock:
        def __init__(self) -> None:
            self.now = 0.0

        def monotonic(self) -> float:
            self.now += 0.5  # two probes per simulated second
            return self.now

        def sleep(self, _s: float) -> None:
            pass

    steps = ssh_side_effects(completed(stdout="inactive\n"), completed()) + [completed(stdout="503\n")] * 300
    with mock.patch.object(gpu, "ssh", side_effect=steps), mock.patch.object(gpu, "time", FakeClock()):
        result = invoke(runner, config, "up", "1")

    assert result.exit_code == 1
    assert "timed out after 90s" in result.output
    assert "before vllm-qwen@1 on root@10.0.1.10: inactive" in result.output
    assert ":8002 unreachable" in result.output


# ---------------------------------------------------------------- the refusals


def test_gpu_down_refuses_the_resident_card(runner: CliRunner, config: Path) -> None:
    """Stopping GPU 0 is a fleet-wide outage, not a GPU operation."""
    with mock.patch.object(gpu, "ssh") as ssh_mock:
        result = invoke(runner, config, "down", "0")

    assert result.exit_code == 2
    assert "resident" in result.output and "--force" in result.output
    ssh_mock.assert_not_called()


def test_force_stops_the_resident_card(runner: CliRunner, config: Path) -> None:
    steps = ssh_side_effects(
        completed(stdout="active\n"), completed(), completed(stdout="000\n"), completed(stdout="inactive\n")
    )
    with mock.patch.object(gpu, "ssh", side_effect=steps) as ssh_mock, mock.patch.object(gpu.time, "sleep"):
        result = invoke(runner, config, "down", "0", "--force")

    assert result.exit_code == 0, result.output
    assert commands_of(ssh_mock)[1] == "systemctl stop vllm-qwen@0"


def test_gpu_up_is_not_gated(runner: CliRunner, config: Path) -> None:
    """Only `down` is dangerous; bringing the resident card back needs no flag."""
    steps = ssh_side_effects(
        completed(stdout="inactive\n"), completed(), completed(stdout="200\n"), completed(stdout="active\n")
    )
    with mock.patch.object(gpu, "ssh", side_effect=steps), mock.patch.object(gpu.time, "sleep"):
        assert invoke(runner, config, "up", "0").exit_code == 0


def test_gpu_rejects_a_gpu_the_fleet_has_no_unit_for(runner: CliRunner, config: Path) -> None:
    with mock.patch.object(gpu, "ssh") as ssh_mock:
        result = invoke(runner, config, "up", "2")

    assert result.exit_code == 2
    assert "no unit for it" in result.output and "0, 1" in result.output
    ssh_mock.assert_not_called()
