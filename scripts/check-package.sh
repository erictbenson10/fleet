#!/usr/bin/env bash
# Exercise the wheel outside the source tree, with only locked runtime dependencies.
set -euo pipefail
cd "$(dirname "$0")/.."
package_tmp=$(mktemp -d)
trap 'rm -rf "$package_tmp"' EXIT
uv build --wheel --out-dir "$package_tmp/dist"
uv export --locked --no-dev --no-emit-project --format requirements-txt \
  --output-file "$package_tmp/requirements.txt" >/dev/null
uv venv --python .venv/bin/python "$package_tmp/venv"
uv pip sync --python "$package_tmp/venv/bin/python" "$package_tmp/requirements.txt"
uv pip install --python "$package_tmp/venv/bin/python" --no-deps "$package_tmp"/dist/*.whl
uv pip check --python "$package_tmp/venv/bin/python"
cd "$package_tmp"
for command in fleet fleetd fleet-mcp; do
  "$package_tmp/venv/bin/$command" --help >/dev/null
done
"$package_tmp/venv/bin/python" -I - <<'PY'
import importlib
import pkgutil
from pathlib import Path

import fleet
from fleet.db import SCHEMA_PATH

assert Path(fleet.__file__).resolve().is_relative_to(Path.cwd() / "venv"), fleet.__file__
assert SCHEMA_PATH.is_file(), "wheel is missing database migrations"
assert "CREATE TABLE" in SCHEMA_PATH.read_text(), "packaged schema is empty"
for module in pkgutil.walk_packages(fleet.__path__, prefix="fleet."):
    importlib.import_module(module.name)
print("Wheel smoke passed: CLI entry points, schema, and all Fleet modules")
PY
