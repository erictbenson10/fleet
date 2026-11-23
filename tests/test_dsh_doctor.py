"""Configuration diagnostics expose effective routing without leaking credentials."""

from __future__ import annotations

import json
import sys
from types import SimpleNamespace

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError
from wp2_support import make_config

from fleet.cli import cli
from fleet.config import DshTelemetryConfig
from fleet.dsh_doctor import OTEL_INSTANCE, OTEL_PACKAGE, inspect_dsh, render_report, write_telemetry_patch
from fleet.sentinel import CORDIS_PATCH_NAME, MCP_CLIENT_PACKAGE


@pytest.fixture
def installation(tmp_path, monkeypatch):
    home = tmp_path / "home"
    root = home / "profiles" / "headless"
    root.mkdir(parents=True)
    for package in (MCP_CLIENT_PACKAGE, OTEL_PACKAGE):
        installed = root / "node_modules" / package
        installed.mkdir(parents=True)
        (installed / "package.json").write_text(json.dumps({"name": package, "version": "0.1.2"}))
    cfg = make_config(tmp_path)
    cfg.harness.dsh.node = sys.executable
    cfg.harness.dsh.bin = sys.executable
    cfg.harness.dsh.template_home = str(home)
    (home / "settings.yaml").write_text(
        yaml.safe_dump(
            {
                "agent-default-model": {"provider": "local", "model": "qwen"},
                "llm-pi-ai": {
                    "providers": {
                        "local": {
                            "apiKey": "secret-model-key",
                            "reasoning": "medium",
                            "models": [{"id": "qwen", "reasoningEfforts": {"medium": {}}}],
                        }
                    }
                },
            }
        )
    )
    patch = [
        {
            "insert": [
                {
                    "id": "mcp-fleet",
                    "name": MCP_CLIENT_PACKAGE,
                    "config": {
                        "transport": "streamable-http",
                        "serverName": "fleet",
                        "url": "http://localhost:9000/mcp",
                        "headers": {"Authorization": "Bearer secret-pod-token"},
                    },
                }
            ]
        }
    ]
    (root / CORDIS_PATCH_NAME).write_text(yaml.safe_dump(patch))
    monkeypatch.setattr("fleet.dsh_doctor.subprocess.run", lambda *a, **k: SimpleNamespace(stdout="v22.1.0"))
    return cfg, home, root


def test_installed_telemetry_is_disabled_without_an_enabled_entry(installation):
    cfg, home, root = installation
    report = inspect_dsh(cfg, home=home)
    assert report["ok"] is True
    assert report["telemetry"]["installed"] is True
    assert report["telemetry"]["enabled"] is False
    assert report["telemetry"]["mode"] == "DISABLED"
    assert report["telemetry"]["signal"] == "OTLP logs"
    assert "secret-model-key" not in render_report(report)
    assert "secret-pod-token" not in render_report(report)


def test_native_exporter_wiring_is_opt_in_idempotent_and_redacted(installation):
    cfg, home, root = installation
    config = DshTelemetryConfig(mode="FULL", endpoint="https://user:secret@collector.test/v1/logs?token=hidden")
    write_telemetry_patch(home, "headless", config)
    write_telemetry_patch(home, "headless", config)
    patch = yaml.safe_load((root / CORDIS_PATCH_NAME).read_text())
    entries = [e for op in patch for e in op["insert"]]
    assert sum(e["id"] == OTEL_INSTANCE for e in entries) == 1
    assert sum(e["id"] == "mcp-fleet" for e in entries) == 1
    report = inspect_dsh(cfg, home=home)
    assert report["telemetry"]["ready"] is True
    assert report["telemetry"]["mode"] == "FULL"
    assert report["telemetry"]["exporter"] == "https://collector.test/v1/logs"
    assert "secret" not in render_report(report) and "hidden" not in render_report(report)
    write_telemetry_patch(home, "headless", DshTelemetryConfig())
    assert inspect_dsh(cfg, home=home)["telemetry"]["enabled"] is False


@pytest.mark.parametrize("endpoint", ["", "file:///tmp/logs", "https://collector.test/v1/traces"])
def test_enabled_telemetry_requires_an_explicit_otlp_logs_collector(endpoint):
    with pytest.raises(ValidationError, match="/v1/logs"):
        DshTelemetryConfig(mode="FULL", endpoint=endpoint)


def test_full_plugin_entry_without_mode_does_not_imply_export(installation):
    cfg, home, root = installation
    (root / "cordis.yml").write_text(
        yaml.safe_dump(
            [
                {
                    "id": OTEL_INSTANCE,
                    "name": OTEL_PACKAGE,
                    "config": {"exporter": {"url": "http://collector.test/v1/logs"}},
                }
            ]
        )
    )
    assert inspect_dsh(cfg, home=home)["telemetry"]["enabled"] is False


def test_invalid_effort_and_mcp_permissions_are_visible(installation):
    cfg, home, root = installation
    settings = yaml.safe_load((home / "settings.yaml").read_text())
    settings["llm-pi-ai"]["providers"]["local"]["reasoning"] = "xhigh"
    (home / "settings.yaml").write_text(yaml.safe_dump(settings))
    (root / CORDIS_PATCH_NAME).write_text("[]")
    report = inspect_dsh(cfg, home=home)
    assert report["ok"] is False
    assert report["checks"]["effort_supported"] is False
    assert report["checks"]["mcp_route"] is False


def test_template_report_does_not_claim_a_pod_route_is_already_configured(installation):
    cfg, home, root = installation
    (home / "settings.yaml").unlink()
    report = inspect_dsh(cfg)
    assert report["scope"] == "template"
    assert report["ok"] is True
    assert "default_provider_registered" not in report["checks"]


def test_doctor_cli_needs_no_ledger(installation, monkeypatch):
    cfg, home, root = installation
    monkeypatch.setattr("fleet.cli.doctor.load", lambda _: cfg)
    result = CliRunner().invoke(cli, ["dsh-doctor", "--home", str(home)])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["model"] == "qwen"


def test_read_only_worker_requires_enforced_sandbox(installation):
    cfg, home, root = installation
    cfg.sandbox.mode = "none"
    report = inspect_dsh(cfg, home=home, role="advisor")
    assert report["ok"] is False
    assert report["checks"]["read_only_sandbox"] is False
    cfg.sandbox.mode = "docker"
    assert inspect_dsh(cfg, home=home, role="advisor")["checks"]["read_only_sandbox"] is True


def test_telemetry_package_can_be_installed_in_shared_dsh_home(installation):
    cfg, home, root = installation
    source = root / "node_modules" / OTEL_PACKAGE / "package.json"
    destination = home / "node_modules" / OTEL_PACKAGE / "package.json"
    destination.parent.mkdir(parents=True)
    source.rename(destination)
    assert inspect_dsh(cfg, home=home)["telemetry"]["installed"] is True
