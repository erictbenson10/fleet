"""Read-only, credential-free diagnosis of the installed dsh profile.

A plugin being installed does not mean it is enabled, and native dsh session
telemetry exports OTLP logs; it does not establish the presence of trace spans.
No collector is contacted and no model is started by this inspection.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

from fleet.config import Config, DshTelemetryConfig
from fleet.sentinel import (
    CORDIS_PATCH_NAME,
    DSH_DEFAULT_MODEL_PLUGIN,
    DSH_LLM_PLUGIN,
    MCP_CLIENT_PACKAGE,
    MCP_INSTANCE_ID,
)

OTEL_PACKAGE = "@deepseek-ai/dsh-session-telemetry-otel"
OTEL_INSTANCE = "sessionTelemetry-otel"


def _read(path: Path) -> Any:
    if not path.is_file():
        return None
    try:
        return yaml.safe_load(path.read_text())
    except (OSError, ValueError, yaml.YAMLError):
        # Parser errors often contain the offending line and its credentials.
        return None


def _endpoint(value: Any) -> str:
    """Show only collector origin/path; never user info, query, or fragment."""
    try:
        url = urlsplit(str(value or ""))
        if url.scheme not in {"http", "https"} or not url.hostname:
            return ""
        port = f":{url.port}" if url.port else ""
        return f"{url.scheme}://{url.hostname}{port}{url.path}"
    except ValueError:
        return ""


def _binary(value: str) -> Path | None:
    found = shutil.which(value)
    return Path(found).resolve() if found else None


def _installed(profile: Path, package: str, binary: Path | None) -> bool:
    roots = [profile, profile.parent.parent]
    if binary:
        roots += list(binary.parents)[:6]
    return any((root / "node_modules" / package / "package.json").is_file() for root in roots)


def _version(binary: Path | None) -> str:
    if binary is None:
        return "missing"
    for parent in list(binary.parents)[:5]:
        manifest = _read(parent / "package.json")
        if isinstance(manifest, dict) and manifest.get("name") in {"@deepseek-ai/dsh", "dsh"}:
            return str(manifest.get("version") or "unknown")
    return "unknown"


def _entries(raw: Any) -> list[dict[str, Any]]:
    """Flatten Cordis groups without interpreting any plugin configuration."""
    if isinstance(raw, list):
        return [entry for item in raw for entry in _entries(item)]
    if not isinstance(raw, dict):
        return []
    found = [raw] if "id" in raw else []
    for key in ("entries", "plugins", "children", "group"):
        if key in raw:
            found += _entries(raw[key])
    return found


def _effective_entries(home: Path, profile: str) -> tuple[dict[str, dict[str, Any]], bool]:
    root = home / "profiles" / profile
    entries = {str(e["id"]): e for e in _entries(_read(root / "cordis.yml"))}
    patch = _read(root / CORDIS_PATCH_NAME)
    understood = patch is None or isinstance(patch, list)
    for op in patch if isinstance(patch, list) else []:
        if not isinstance(op, dict):
            understood = False
            continue
        if "insert" in op:
            for entry in _entries(op["insert"]):
                entries[str(entry["id"])] = entry
        elif "id" in op and isinstance(op.get("config"), dict):
            identity = str(op["id"])
            entries[identity] = {**entries.get(identity, {}), **op}
        else:
            understood = False
    return entries, understood


def inspect_dsh(
    cfg: Config, *, home: Path | None = None, profile: str = "headless", role: str = "fix"
) -> dict[str, Any]:
    """Inspect a generated pod home, or report template readiness separately."""
    pod_home = home is not None
    headless = profile == "headless"
    home = home or Path((cfg.harness.dsh.headless_template_home if headless else "") or cfg.harness.dsh.template_home)
    root = home / "profiles" / profile
    binary = _binary((cfg.harness.dsh.headless_bin if headless else "") or cfg.harness.dsh.bin)
    node = _binary(cfg.harness.dsh.node)
    node_version = "missing"
    if node:
        try:
            output = subprocess.run([str(node), "--version"], capture_output=True, text=True, timeout=5)
            match = re.search(r"v\d+\.\d+\.\d+", output.stdout)
            node_version = match.group() if match else "unknown"
        except (OSError, subprocess.SubprocessError):
            node_version = "unavailable"
    settings = _read(home / "settings.yaml")
    settings = settings if isinstance(settings, dict) else {}
    default = settings.get(DSH_DEFAULT_MODEL_PLUGIN) or {}
    providers = (settings.get(DSH_LLM_PLUGIN) or {}).get("providers") or {}
    route = str(default.get("provider") or "")
    provider = providers.get(route) or {}
    selected = str(default.get("model") or "")
    offered = next((m for m in provider.get("models", []) if m.get("id") == selected), {})
    effort = str(provider.get("reasoning") or "")
    entries, understood = _effective_entries(home, profile)
    mcp = entries.get(MCP_INSTANCE_ID, {})
    mcp_config = mcp.get("config") or {}
    mcp_installed = _installed(root, MCP_CLIENT_PACKAGE, binary)
    otel = entries.get(OTEL_INSTANCE, {})
    otel_config = otel.get("config") or {}
    telemetry_installed = _installed(root, OTEL_PACKAGE, binary)
    url = _endpoint((otel_config.get("exporter") or {}).get("url"))
    telemetry_mode = str(otel_config.get("mode") or "DISABLED")
    telemetry_enabled = bool(otel and not otel.get("disabled", False) and telemetry_mode in {"FULL", "FEEDBACK_ONLY"})
    checks = {
        "dsh_binary": binary is not None,
        "node_binary": node is not None and node_version not in {"missing", "unknown", "unavailable"},
        "profile": root.is_dir(),
        "mcp_package_installed": mcp_installed,
    }
    if role in {"review", "advisor"}:
        checks["read_only_sandbox"] = cfg.sandbox.mode == "docker" and profile == "headless"
    if pod_home:
        checks.update(
            {
                "default_provider_registered": bool(route and provider),
                "default_model_registered": bool(selected and offered),
                "effort_supported": not effort or effort in (offered.get("reasoningEfforts") or {}),
                "mcp_route": bool(
                    mcp
                    and not mcp.get("disabled")
                    and mcp_config.get("transport") in {"stdio", "streamable-http"}
                    and mcp_config.get("serverName") == "fleet"
                    and understood
                ),
            }
        )
    return {
        "ok": all(checks.values()),
        "checks": checks,
        "scope": "pod" if pod_home else "template",
        "profile": profile,
        "role": role,
        "dsh_version": _version(binary),
        "node_version": node_version,
        "provider": route,
        "model": selected,
        "effort": effort or ("generated per pod" if not pod_home else "provider default"),
        "telemetry": {
            "installed": telemetry_installed,
            "mode": telemetry_mode,
            "enabled": telemetry_enabled if understood else None,
            "exporter": url,
            "ready": telemetry_installed and telemetry_enabled and understood and url.endswith("/v1/logs"),
            "signal": "OTLP logs",
            "trace_spans": "not established by the native logs exporter",
        },
        "note": "Template provider and MCP connection are generated per pod."
        if not pod_home
        else "Static configuration inspection; collector delivery and model quality need measured runs.",
    }


def render_report(report: dict[str, Any]) -> str:
    """Machine-readable output without dumping raw settings or exporter headers."""
    return json.dumps(report, indent=2, sort_keys=True)


def write_telemetry_patch(home: Path, profile: str, config: DshTelemetryConfig) -> None:
    """Use dsh's native optional log exporter; never invent an external collector.

    Replace only our telemetry instance, retaining the Fleet MCP route and other
    plugins. Disabled configuration also removes a previously enabled entry.
    """
    path = home / "profiles" / profile / CORDIS_PATCH_NAME
    patch = _read(path)
    patch = patch if isinstance(patch, list) else []
    retained = []
    for op in patch:
        if isinstance(op, dict) and isinstance(op.get("insert"), list):
            remaining = [e for e in op["insert"] if not isinstance(e, dict) or e.get("id") != OTEL_INSTANCE]
            if remaining:
                retained.append({**op, "insert": remaining})
        elif not isinstance(op, dict) or op.get("id") != OTEL_INSTANCE:
            retained.append(op)
    if config.mode != "DISABLED":
        retained.append(
            {
                "insert": [
                    {
                        "id": OTEL_INSTANCE,
                        "name": OTEL_PACKAGE,
                        "config": {
                            "mode": config.mode,
                            "shutdownTimeoutMillis": config.shutdown_timeout_ms,
                            "exporter": {"url": config.endpoint},
                            "processor": {},
                        },
                    }
                ]
            }
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(retained, sort_keys=False))
