"""Install a verified source artifact while Fleet is stopped, then pin config.

Called by rollout.py inside its drain/rollback transaction. Runtime and profile
paths are versioned; existing attempt homes and the interactive install survive.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import yaml


def verify_runtime(root, lock):
    manifest = json.loads((root / "fleet-build-manifest.json").read_text())
    if manifest["source"] != lock:
        raise RuntimeError("Runtime source lock differs from the deployment policy")
    for name, expected in manifest["files"].items():
        path = root / name
        if not path.resolve().is_relative_to(root.resolve()):
            raise RuntimeError(f"Artifact path escapes release: {name}")
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise RuntimeError(f"Artifact hash mismatch: {name}")
    for name, expected in manifest["symlinks"].items():
        path = root / name
        if not path.is_symlink() or str(path.readlink()) != expected:
            raise RuntimeError(f"Artifact symlink mismatch: {name}")
        if not path.resolve().is_relative_to(root.resolve()):
            raise RuntimeError(f"Artifact symlink escapes release: {name}")


def configure(data, release, image_id, version):
    dsh = data.setdefault("harness", {}).setdefault("dsh", {})
    dsh["headless_bin"] = str(release / "node_modules/.bin/dsh")
    dsh["headless_template_home"] = str(release.parent / (release.name + "-home"))
    dsh["headless_runtime"] = str(release)
    data.setdefault("sandbox", {})["image"] = image_id
    return {
        "name": "fleet-source-headless",
        "private": True,
        "dependencies": {"@deepseek-ai/dsh-mcp-client": version},
        "dsh": {
            "profile": {"bundles": ["@deepseek-ai/dsh-base", "@deepseek-ai/dsh-headless"], "patchReload": "startup"}
        },
    }


def release_path(parent, commit, image_id):
    """Keep rebuilt source overlays separate even at the same upstream commit."""
    digest = image_id.removeprefix("sha256:")
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise RuntimeError("Source runtime requires an immutable sha256 image ID")
    return parent / f"{commit}-{digest}"


def activate(root, tag):
    active = subprocess.run(["systemctl", "is-active", "--quiet", "fleetd"])
    if active.returncode == 0:
        raise RuntimeError("Fleet must finish draining before activation")
    lock = json.loads((Path(__file__).parent / "lock.json").read_text())
    image = json.loads(subprocess.check_output(["docker", "image", "inspect", tag], text=True))[0]
    if image["Config"]["Labels"].get("org.opencontainers.image.revision") != lock["commit"]:
        raise RuntimeError("Image revision differs from pinned source")
    image_id = image["Id"]
    image_release = Path("/opt/fleet/dsh-releases") / lock["commit"]
    release = release_path(image_release.parent, lock["commit"], image_id)
    release.parent.mkdir(parents=True, exist_ok=True)
    if not release.exists():
        with tempfile.TemporaryDirectory(prefix=".source-stage-", dir=release.parent) as staging:
            cid = subprocess.check_output(["docker", "create", image_id], text=True).strip()
            try:
                subprocess.run(["docker", "cp", f"{cid}:{image_release}", staging], check=True)
            finally:
                subprocess.run(["docker", "rm", cid], check=True, stdout=subprocess.DEVNULL)
            staged = Path(staging) / image_release.name
            verify_runtime(staged, lock)
            staged.rename(release)
    verify_runtime(release, lock)
    path = root / "config.yaml"
    data = yaml.safe_load(path.read_text())
    profile = configure(data, release, image_id, lock["version"])
    template = Path(data["harness"]["dsh"]["headless_template_home"]) / "profiles/headless"
    template.mkdir(parents=True, exist_ok=True)
    (template / "package.json").write_text(json.dumps(profile, indent=2) + "\n")
    # Doctor/readiness checks can inspect the exact same installed MCP package.
    modules = template / "node_modules"
    if not modules.exists():
        modules.symlink_to(release / "source/apps/cli/node_modules")
    from fleet.config import Config

    Config.model_validate(data)
    staged_config = path.with_suffix(".yaml.source-new")
    shutil.copy2(path, staged_config)
    staged_config.write_text(yaml.safe_dump(data, sort_keys=False))
    os.replace(staged_config, path)
    print(f"Activated source {lock['commit']} with immutable image {image_id}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--root", type=Path, default=Path("/opt/fleet"))
    args = parser.parse_args()
    activate(args.root, args.tag)
