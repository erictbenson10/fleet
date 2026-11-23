"""Apply the reviewed source overlay; dependency acquisition runs separately."""

import hashlib
import json
import subprocess
import sys
from pathlib import Path

root, policy = map(Path, sys.argv[1:])
lock = json.loads((policy / "lock.json").read_text())
for name, expected in lock.get("patches", {}).items():
    patch = policy / name
    if hashlib.sha256(patch.read_bytes()).hexdigest() != expected:
        raise RuntimeError(f"Source patch checksum mismatch: {name}")
    subprocess.run(["git", "apply", "--check", str(patch.resolve())], cwd=root, check=True)
    subprocess.run(["git", "apply", str(patch.resolve())], cwd=root, check=True)
upstream_lock = root / "pnpm-lock.yaml"
assert hashlib.sha256(upstream_lock.read_bytes()).hexdigest() == lock["upstream_lock_sha256"]
package = root / "package.json"
manifest = json.loads(package.read_text())
manifest["packageManager"] = "pnpm@" + lock["pnpm_version"]
package.write_text(json.dumps(manifest, indent=2) + "\n")
workspace = root / "pnpm-workspace.yaml"
text = workspace.read_text()
overrides = "".join(f"  {json.dumps(k)}: {json.dumps(v)}\n" for k, v in lock["overrides"].items())
assert text.count("overrides:\n") == 1
workspace.write_text(text.replace("overrides:\n", "overrides:\n" + overrides))
# These are upstream's two external telemetry contributors. Fleet can still
# insert its own explicitly configured internal OTLP exporter under its own id.
base = root / "packages/bundle/base/cordis.patch.yml"
text = base.read_text()
for identity in ("session-log-deepseek", "session-telemetry-otel"):
    needle = f"    - id: {identity}\n"
    assert text.count(needle) == 1
    text = text.replace(needle, needle + "      disabled: true\n")
base.write_text(text)
