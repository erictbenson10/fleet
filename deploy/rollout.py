"""Serialized, stop-before-update deployment. Run a staged copy outside /opt/fleet.

Uses only the standard library so replacing the Fleet venv cannot break the
deployment supervisor. CI sources .env before invoking this script.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import subprocess
import time
import tomllib
from pathlib import Path


class Rollout:
    def __init__(self, root: Path, units: Path = Path("/etc/systemd/system"),
                 journald: Path = Path("/etc/systemd/journald.conf.d")):
        self.root, self.units, self.journald = root, units, journald

    def run(self, *args: str) -> str:
        return subprocess.check_output(args, cwd=self.root, text=True).strip()

    def install_service(self, unit: str) -> None:
        timeout = int(self.run(
            str(self.root / ".venv/bin/python"), "-c",
            "from fleet.config import load; print(load('config.yaml').drain_timeout_s)",
        ))
        if timeout < 0:
            raise ValueError("drain_timeout_s must be nonnegative")
        (self.units / "fleetd.service").write_text(unit)
        dropins = self.units / "fleetd.service.d"
        dropins.mkdir(parents=True, exist_ok=True)
        (dropins / "drain.conf").write_text(f"[Service]\nTimeoutStopSec={timeout + 60}\n")
        self.run("systemctl", "daemon-reload")

    def install_journald_cap(self) -> None:
        # Box-level artifact (fleet#181): the deploy job, not just bootstrap,
        # applies the journal cap so existing boxes get it on their next deploy.
        # Same idempotent semantics as deploy/bootstrap-ct.sh: install and
        # restart systemd-journald only when the drop-in is missing or stale.
        src = self.root / "deploy/journald-fleet.conf"
        if not src.is_file():
            return  # target release predates the cap; never remove one that exists
        content = src.read_bytes()
        dst = self.journald / "fleet.conf"
        if dst.is_file() and dst.read_bytes() == content:
            return
        self.journald.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(content)
        dst.chmod(0o644)
        self.run("systemctl", "restart", "systemd-journald")

    def checkout(self, sha: str, unit: str) -> None:
        # Only called after systemctl stop has finished draining the old daemon.
        # Never git-clean: config.yaml, .env and the recovery marker are local.
        self.run("git", "reset", "-q", "--hard")
        self.run("git", "checkout", "-q", sha)
        # The host MCP client drives the pod browser over CDP. Retain that
        # driver across deploys; older rollback targets may not declare it.
        project = tomllib.loads((self.root / "pyproject.toml").read_text())
        extras = project.get("project", {}).get("optional-dependencies", {})
        browser = ("--extra", "browser") if "browser" in extras else ()
        self.run("/usr/local/bin/uv", "sync", "--locked", "-q", *browser)
        self.run(str(self.root / ".venv/bin/fleet"), "db", "migrate")
        self.install_service(unit)
        self.install_journald_cap()
        self.install_container_gc()
        version = (self.root / "deploy/pod/VERSION").read_text().strip()
        try:
            self.run("docker", "image", "inspect", f"fleet-pod:{version}")
        except subprocess.CalledProcessError:
            self.run("bash", "deploy/pod/build-pod-image.sh")
        if (self.root / "deploy/pod/source/activate.py").is_file():
            self.run(str(self.root / ".venv/bin/python"), "deploy/pod/source/activate.py",
                     f"fleet-pod:{version}", "--root", str(self.root))
        self.run("systemctl", "start", "fleetd")

    def install_container_gc(self) -> None:
        for name in ("fleet-container-gc.service", "fleet-container-gc.timer"):
            src = self.root / "deploy" / name
            if not src.exists():
                return
            (self.units / name).write_bytes(src.read_bytes())
        self.run("systemctl", "daemon-reload")
        self.run("systemctl", "enable", "--now", "fleet-container-gc.timer")

    def smoke(self) -> None:
        for _ in range(12):
            try:
                status = json.loads(self.run(str(self.root / ".venv/bin/fleet"), "status", "--json"))
                if status.get("ok"):
                    self.run(str(self.root / ".venv/bin/fleet-mcp"), "--selftest")
                    return
            except (subprocess.CalledProcessError, ValueError):
                pass
            time.sleep(5)
        raise RuntimeError("Fleet status/MCP smoke failed after 60s")

    def mark_verified(self, sha: str, cut_release: bool) -> None:
        (self.root / ".last-good-sha").write_text(sha)
        if cut_release:
            self.run(str(self.root / ".venv/bin/fleet"), "release-cut", sha)

    def deploy(self, sha: str, *, cut_release: bool = False) -> None:
        sha = self.run("git", "rev-parse", "--verify", f"{sha}^{{commit}}")
        previous = self.run("git", "rev-parse", "HEAD")
        if sha == previous:
            self.smoke()
            self.mark_verified(sha, cut_release)
            print(f"Already deployed {sha}; no restart", flush=True)
            return
        # CI can finish out of order. An older successful job must not roll a
        # newer deployment back or cause an otherwise unnecessary restart.
        try:
            self.run("git", "merge-base", "--is-ancestor", sha, previous)
        except subprocess.CalledProcessError:
            pass
        else:
            print(f"Skipping superseded deployment {sha}; current is {previous}", flush=True)
            return
        unit = self.run("git", "show", f"{sha}:deploy/fleetd.service") + "\n"
        # Apply mixed signalling and the OLD daemon's configured timeout before
        # its very first stop. No source files or dependencies change yet.
        self.install_service(unit)
        print(f"Draining Fleet before deploying {sha}", flush=True)
        self.run("systemctl", "stop", "fleetd")
        config_path = self.root / "config.yaml"
        previous_config = config_path.read_bytes() if config_path.is_file() else None
        try:
            self.checkout(sha, unit)
            self.smoke()
        except Exception:
            print(f"Deploy failed; draining and restoring {previous}", flush=True)
            self.run("systemctl", "stop", "fleetd")
            if previous_config is not None:
                config_path.write_bytes(previous_config)
            # Keep the corrected stop policy even when rolling back old code.
            self.checkout(previous, unit)
            self.smoke()
            print(f"Rollback verified at {previous}", flush=True)
            raise
        self.mark_verified(sha, cut_release)
        print(f"Deployed and verified {sha}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sha", nargs="?")
    parser.add_argument("--install-service", action="store_true")
    parser.add_argument("--root", type=Path, default=Path("/opt/fleet"))
    parser.add_argument("--cut-release", action="store_true")
    args = parser.parse_args()
    rollout = Rollout(args.root)
    # Hold through smoke, rollback and last-good recording, not just checkout.
    with Path("/run/lock/fleet-deploy.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if args.install_service:
            rollout.install_service((rollout.root / "deploy/fleetd.service").read_text())
        elif args.sha:
            rollout.deploy(args.sha, cut_release=args.cut_release)
        else:
            parser.error("sha or --install-service is required")


if __name__ == "__main__":
    main()
