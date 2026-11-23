"""Provision a dedicated native Gitea status hook without touching other hooks.

Run the inspect action first. Prepare the private shared secret, restart the
already deployed Fleet daemon to load it, then install. Never prints tokens,
secrets, existing hook configuration or payloads.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import secrets
import shlex
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from fleet.config import load


def env_values(path: Path) -> dict[str, str]:
    result = {}
    for line in path.read_text().splitlines() if path.exists() else []:
        key, sep, value = line.partition("=")
        key = key.strip().removeprefix("export ")
        if not sep or key.startswith("#"):
            continue
        try:
            parsed = shlex.split(value, comments=True)
        except ValueError:
            continue
        result[key] = parsed[0] if len(parsed) == 1 else ""
    return result


def prepare_secret(path: Path, key: str) -> bool:
    """Append a cryptographically random secret once, retaining all other values."""
    with path.open("a+") as stream:
        os.fchmod(stream.fileno(), 0o600)
        fcntl.flock(stream, fcntl.LOCK_EX)
        if env_values(path).get(key):
            return False
        stream.write(f"\n{key}={secrets.token_hex(32)}\n")
        stream.flush()
        os.fsync(stream.fileno())
    return True


def hook_plan(hooks: list[dict[str, Any]], endpoint: str, secret: str) -> tuple[int | None, dict[str, Any]]:
    """Exact destination identifies our hook; unrelated destinations stay untouched."""
    existing = [h for h in hooks if h.get("type") == "gitea" and h.get("config", {}).get("url") == endpoint]
    if len(existing) > 1:
        raise ValueError("multiple hooks target Fleet; inspect their IDs before installing")
    hook = existing[0] if existing else None
    events = sorted(set((hook or {}).get("events", [])) | {"status"})
    config = {**(hook or {}).get("config", {}), "url": endpoint, "content_type": "json", "secret": secret}
    return (int(hook["id"]) if hook else None), {"type": "gitea", "active": True, "events": events, "config": config}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("Gitea redirected the hook request; verify the configured API origin")


def request(base: str, token: str, method: str, path: str, payload: Any = None) -> Any:
    body = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        f"{base.rstrip('/')}/api/v1/{path}",
        data=body,
        method=method,
        headers={"Authorization": f"token {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=30) as response:
            data = response.read()
            return json.loads(data) if data else None
    except urllib.error.HTTPError as exc:
        # Error bodies can echo the supplied hook secret. Return only status.
        raise RuntimeError(f"Gitea {method} failed with HTTP {exc.code}") from None
    except urllib.error.URLError:
        raise RuntimeError("Gitea connection failed") from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("inspect", "prepare-secret", "install"), default="inspect")
    parser.add_argument("--config", type=Path, default=Path("/opt/fleet/config.yaml"))
    parser.add_argument("--env-file", type=Path, default=Path("/opt/fleet/.env"))
    parser.add_argument("--fleet-url", default="")
    args = parser.parse_args(argv)
    cfg = load(args.config)
    if args.action == "prepare-secret":
        created = prepare_secret(args.env_file, cfg.ci_webhook_secret_env)
        print(json.dumps({"secret_created": created, "restart_required": created}))
        return 0
    if not args.fleet_url:
        parser.error("--fleet-url is required for hook inspection/installation")
    values = {**os.environ, **env_values(args.env_file)}
    token = values.get(cfg.gitea.token_env, "")
    if not token:
        parser.error("configured Gitea token is unavailable")
    secret = values.get(cfg.ci_webhook_secret_env, "")
    if args.action == "install" and not secret:
        parser.error("prepare the shared secret and restart deployed Fleet before installation")
    endpoint = f"{args.fleet_url.rstrip('/')}/webhooks/gitea/ci"
    for repo in cfg.repo_names:
        path = f"repos/{repo}/hooks"
        hooks = request(cfg.gitea.url, token, "GET", path)
        identity, payload = hook_plan(hooks, endpoint, secret)
        unrelated = len(hooks) - int(identity is not None)
        if args.action == "install":
            result = request(
                cfg.gitea.url,
                token,
                "PATCH" if identity else "POST",
                f"{path}/{identity}" if identity else path,
                payload,
            )
            identity = result.get("id", identity)
        print(
            json.dumps(
                {
                    "repo": repo,
                    "fleet_hook_id": identity,
                    "action": args.action,
                    "events": payload["events"],
                    "unrelated_hooks_retained": unrelated,
                }
            )
        )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as exc:
        print(str(exc))  # only the credential-free messages constructed above
        raise SystemExit(1) from None
    except Exception as exc:  # noqa: BLE001 - parser tracebacks can contain secret configuration values
        print(f"CI hook setup failed ({type(exc).__name__}); inspect configuration/access locally")
        raise SystemExit(1) from None
