"""Bound disposable container cache; preserve configured and rollback images."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import yaml


def configured_images(value):
    if isinstance(value, dict):
        for key, child in value.items():
            if key == "image" and isinstance(child, str) and child:
                yield child
            yield from configured_images(child)
    elif isinstance(value, list):
        for child in value:
            yield from configured_images(child)


def candidates(rows, protected_ids):
    versions = sorted(
        ((int(row["Tag"]), row) for row in rows
         if row["Repository"] == "fleet-pod" and row["Tag"].isdigit()),
        key=lambda item: item[0], reverse=True,
    )
    # Keep two most recent releases even if they are not in config.yaml yet.
    retained = set(protected_ids) | {row["ID"] for _, row in versions[:2]}
    return [f"fleet-pod:{version}" for version, row in versions[2:] if row["ID"] not in retained]


def main():
    def run(*args):
        return subprocess.check_output(args, text=True).strip()

    config = yaml.safe_load(Path("/opt/fleet/config.yaml").read_text())
    refs = set(configured_images(config))
    refs.add("fleet-pod:" + Path("/opt/fleet/deploy/pod/VERSION").read_text().strip())
    # Resolve every configured digest/tag before doing any cleanup. Missing or
    # unreadable configuration fails closed, including per-repo overrides.
    protected = {run("docker", "image", "inspect", "--format", "{{.Id}}", ref) for ref in refs}
    rows = [json.loads(line) for line in run(
        "docker", "image", "ls", "--no-trunc", "--format", "{{json .}}",
    ).splitlines()]
    for ref in candidates(rows, protected):
        try:
            # No --force: Docker itself protects containers and conflicting refs.
            run("docker", "image", "rm", ref)
        except subprocess.CalledProcessError:
            continue
    print(run("docker", "builder", "prune", "--all", "--force", "--keep-storage", "2GB"))


if __name__ == "__main__":
    main()
