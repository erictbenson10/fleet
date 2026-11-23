"""Copy the installed production closure without re-resolving the lockfile.

Keep source-relative paths for Cordis configTrees/native assets. Copy only
runtime dependencies/available peers, recreating links inside the artifact.
No package manager, lifecycle script, registry access or version resolution.
"""

import json
import os
import shutil
import sys
from pathlib import Path

source, output = (Path(p).resolve() for p in sys.argv[1:])
seen = set()


def destination(path):
    return output / "source" / path.relative_to(source)


def copy_package(package):
    package = package.resolve()
    if package in seen:
        return
    assert package.is_relative_to(source), f"package outside source: {package}"
    seen.add(package)
    manifest = json.loads((package / "package.json").read_text())
    target = destination(package)
    shutil.copytree(
        package,
        target,
        symlinks=True,
        dirs_exist_ok=True,
        ignore=shutil.ignore_patterns("node_modules", ".git", "tests", "__tests__"),
    )
    required = manifest.get("dependencies", {})
    optional = manifest.get("optionalDependencies", {})
    peers = manifest.get("peerDependencies", {})
    for name in sorted(required.keys() | optional.keys() | peers.keys()):
        dependency = next(
            (
                p / "node_modules" / name
                for p in [package, *package.parents]
                if p.is_relative_to(source) and (p / "node_modules" / name / "package.json").is_file()
            ),
            None,
        )
        if dependency is None:
            assert name not in required or name in optional, f"missing runtime dependency {name} in {package}"
            continue
        # Preserve pnpm's original sibling links as well as JS resolution:
        # native sharp's ELF rpath loads libvips beside its package directory.
        link = destination(dependency)
        dependency = dependency.resolve()
        copy_package(dependency)
        link.parent.mkdir(parents=True, exist_ok=True)
        if not link.exists():
            link.symlink_to(os.path.relpath(destination(dependency), link.parent))


copy_package(source / "apps/cli")
# Cordis imports dynamically configured plugins from its loader's scope. Expose
# the reviewed workspace members there, just as the source workspace does.
for package in sorted(seen):
    if package.is_relative_to(source / "node_modules"):
        continue
    name = json.loads((package / "package.json").read_text())["name"]
    link = output / "source/node_modules" / name
    link.parent.mkdir(parents=True, exist_ok=True)
    if not link.exists():
        link.symlink_to(os.path.relpath(destination(package), link.parent))
# Node's CLI and Cordis resolve packages from the CLI's own dependency scope.
bin_dir = output / "node_modules/.bin"
bin_dir.mkdir(parents=True)
(bin_dir / "dsh").symlink_to("../../source/apps/cli/lib/bin.js")
# Carry source license and policy; every dependency keeps its package/license.
shutil.copy2(source / "LICENSE", output / "LICENSE")
print(f"Assembled {len(seen)} runtime packages without dependency resolution")
