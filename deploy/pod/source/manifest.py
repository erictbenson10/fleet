"""Hash the complete assembled runtime, symlinks and package inventory."""

import hashlib
import json
import sys
from pathlib import Path

root, policy = map(Path, sys.argv[1:])
files, links, packages = {}, {}, []
for path in sorted(root.rglob("*")):
    name = str(path.relative_to(root))
    if path.is_symlink():
        assert path.resolve().is_relative_to(root.resolve()), f"external symlink: {name}"
        links[name] = str(path.readlink())
    elif path.is_file():
        files[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        if path.name == "package.json":
            package = json.loads(path.read_text())
            if "name" in package and "version" in package:
                packages.append({"path": name, "name": package["name"], "version": package["version"]})
result = {
    "source": json.loads((policy / "lock.json").read_text()),
    "files": files,
    "symlinks": links,
    "packages": packages,
    "build_scripts": {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(policy.iterdir()) if p.is_file()
    },
}
(root / "fleet-build-manifest.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
