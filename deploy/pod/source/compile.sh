#!/usr/bin/env bash
set -euo pipefail
cd /tmp/dsh-source
# Reviewed: compile the host C addon, then host and client libraries. No web,
# desktop, release uploader, lifecycle scripts, hooks or remote installers.
npm run build:native-system
npm run build:lib:host
npm run build:lib:client
node node_modules/vitest/vitest.mjs run \
  packages/llm/llm-pi-ai/tests/fleet-image-limits.spec.ts \
  packages/llm/llm-pi-ai/tests/context.spec.ts \
  packages/llm/llm-pi-ai/tests/config.spec.ts \
  packages/llm/llm-pi-ai/tests/adapter.spec.ts \
  apps/cli/tests/telemetry-switch.spec.ts \
  packages/mcp/mcp-client/tests/load-path.spec.ts \
  packages/mcp/mcp-client/tests/egress.spec.ts --maxWorkers=1
DSH_EXAMPLE_MODE=lib node node_modules/vitest/vitest.mjs run --config vitest.e2e.config.ts \
  apps/cli/tests/headless-shutdown.e2e.ts --maxWorkers=1
python3 /tmp/policy/assemble.py /tmp/dsh-source /tmp/dsh-runtime
python3 /tmp/policy/smoke.py
python3 /tmp/policy/manifest.py /tmp/dsh-runtime /tmp/policy
