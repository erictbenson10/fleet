"""Verify downloaded inputs before extraction or execution (Python 3.13)."""

import hashlib
import json
import tarfile
from pathlib import Path

policy = Path("/tmp/policy")
lock = json.loads((policy / "lock.json").read_text())
for name, key, destination in (
    ("source.tar.gz", "archive_sha256", "/tmp/dsh-source"),
    ("pnpm.tgz", "pnpm_sha256", "/tmp/pnpm-reviewed"),
):
    archive = Path("/tmp/inputs") / name
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == lock[key], name
    with tarfile.open(archive) as tar:
        members = []
        for member in tar.getmembers():
            parts = member.name.split("/", 1)
            if len(parts) == 2 and parts[1]:
                member.name = parts[1]
                members.append(member)
        tar.extractall(destination, members=members, filter="data")
assert hashlib.sha256((policy / "pnpm-lock.yaml").read_bytes()).hexdigest() == lock["lock_sha256"]
