"""Move containerd onto the dedicated Docker mount without changing its paths.

Run with fleetd stopped and no running containers. The original tree remains
as a rollback copy until --finalize verifies the bind mount and removes it.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
from pathlib import Path

MOUNT_UNIT = """[Unit]
Description=Fleet containerd storage on the dedicated container disk
RequiresMountsFor=/var/lib/docker
Before=containerd.service
ConditionPathIsMountPoint=/var/lib/docker

[Mount]
What=/var/lib/docker/containerd-store
Where=/var/lib/containerd
Type=none
Options=bind

[Install]
WantedBy=multi-user.target
"""
DROPIN = """[Unit]
Requires=var-lib-containerd.mount
After=var-lib-containerd.mount
"""


class Migration:
    def __init__(self, root: Path = Path("/")):
        self.root = root
        self.disk = root / "var/lib/docker"
        self.source = root / "var/lib/containerd"
        self.destination = self.disk / "containerd-store"
        self.backup = root / "var/lib/containerd.before-fleet-storage"
        self.units = root / "etc/systemd/system"

    def run(self, *args: str) -> str:
        return subprocess.check_output(args, text=True).strip()

    def check_mount(self) -> None:
        if not os.path.ismount(self.disk):
            raise RuntimeError("/var/lib/docker is not a dedicated mount; refusing to move data onto root")

    def verify(self) -> None:
        self.check_mount()
        if not os.path.ismount(self.source) or not os.path.samefile(self.source, self.destination):
            raise RuntimeError("containerd is not bound to the dedicated container disk")
        self.run("docker", "info", "--format", "{{.ServerVersion}}")

    def migrate(self) -> None:
        self.check_mount()
        if os.path.ismount(self.source):
            self.verify()
            return
        if self.backup.exists():
            raise RuntimeError("a previous migration has a rollback copy; inspect it before continuing")
        if self.run("systemctl", "show", "fleetd", "--property=ActiveState", "--value") != "inactive":
            raise RuntimeError("stop/drain fleetd before migrating container storage")
        if self.run("docker", "ps", "-q"):
            raise RuntimeError("running containers must finish before migration")
        images = self.run("docker", "image", "ls", "-q", "--no-trunc").splitlines()
        self.run("systemctl", "stop", "docker.socket", "docker", "containerd")
        self.destination.mkdir(parents=True, exist_ok=True)
        self.run("rsync", "-aHAX", "--numeric-ids", f"{self.source}/", f"{self.destination}/")
        differences = self.run("rsync", "-naciHAX", "--numeric-ids", f"{self.source}/", f"{self.destination}/")
        if differences:
            raise RuntimeError("containerd copy verification failed; original tree retained, services stopped")
        self.source.rename(self.backup)
        self.source.mkdir()
        self.units.mkdir(parents=True, exist_ok=True)
        (self.units / "var-lib-containerd.mount").write_text(MOUNT_UNIT)
        dropins = self.units / "containerd.service.d"
        dropins.mkdir(exist_ok=True)
        (dropins / "fleet-storage.conf").write_text(DROPIN)
        self.run("systemctl", "daemon-reload")
        self.run("systemctl", "enable", "--now", "var-lib-containerd.mount")
        self.run("systemctl", "start", "containerd", "docker.socket", "docker")
        self.verify()
        for image in set(images):
            self.run("docker", "image", "inspect", image)
        print("Container storage moved and all image references verified; rollback copy retained.")

    def finalize(self) -> None:
        self.verify()
        if self.backup.is_symlink():
            raise RuntimeError("refusing a symlink rollback path")
        if self.backup.is_dir():
            shutil.rmtree(self.backup)
        print("Verified migration finalized; old root-disk copy released.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--finalize", action="store_true")
    args = parser.parse_args()
    migration = Migration()
    migration.finalize() if args.finalize else migration.migrate()
