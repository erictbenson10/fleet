# Fleet source build review — 2026-09-12

The authoritative source is the official DeepSeek repository, mirrored at
https://git.example.internal/cornerstone/deepseek-harness (pull mirror, every 8h;
Actions disabled). `lock.json` pins commit, archive bytes, upstream and patched
lockfiles, package manager tarball, and the complete existing toolchain image.
An upstream mirror sync never changes a release's pinned inputs.

## Build boundary

`build.py` obtains the private source archive outside Docker. Mirror credentials
never enter the build context. It checks the base image's content ID, assigns a
content-specific local tag, and checks downloaded archive hashes. `unpack.py`
verifies them again before safe extraction. No curl-to-shell installation runs
in the new harness build. `Dockerfile.toolchain` records the historical base
recipe; rebuilding that recipe is NOT sufficient to satisfy its locked image ID.
Export/save the reviewed base when provisioning another node, or independently
review and pin a replacement. Its Node, Python, browser and apt inventory are
inherited from the immutable base; they are not claimed to be newly source built.

`prepare.py` applies the complete source overlay: pinned security dependency
overrides, explicit disablement of both upstream telemetry contributors, and
checksum-pinned source patches from `lock.json`.
The CLI's own opt-out is also forced through Fleet's filtered child environment.
Fleet's separately named, explicitly configured internal OTLP exporter still
works. Model temperature and reasoning effort are not changed by this rollout.

`image-request-count.patch` carries the optional `maxRequestImages` provider
setting through the pi-ai adapter into DSH's existing image offloader. It counts
occurrences, including repeated images and nested tool results, and replaces
the oldest occurrences with accessible attachment handles until both count
and byte limits fit. Durable messages and original attachments remain intact.
Fleet's `harness.dsh.headless_max_request_images` selects verified limits by
deployment name, then model group, for source-built headless runs. Empty means
no additional count bound; the legacy interactive harness retains its settings.

Dependency acquisition uses pnpm 11.11.0, `--frozen-lockfile --ignore-scripts`.
No dependency lifecycle script runs. Reviewed executable build entry points:

- `native/system/scripts/build.ts --host-addon-only`: compile the Linux host C
  system addon using the pinned toolchain; no cross-platform download.
- `build:lib:host`: TypeScript project build and tsdown host library bundles.
- `build:lib:client`: TypeScript project build and tsdown client libraries needed
  by shared headless dependencies; no website/desktop/release uploader.
- The named upstream telemetry/MCP/shutdown tests in `compile.sh`.

These commands, assembly, and the model/MCP smoke run in a Docker build step
with networking disabled. No Fleet source, production credentials, sockets,
workspace mounts or host package caches enter that build.

`assemble.py` copies only dependencies and available runtime peers reachable
from the CLI in the installed, locked tree. It performs no dependency
resolution. It preserves pnpm sibling links needed by native ELF libraries and
exposes workspace plugins for Cordis dynamic imports. Dev packages including
pnpm and extract-zip are absent from the inspected runtime inventory. Third-party
native artifacts (e.g. sharp/libvips) are integrity-pinned dependencies, not all
compiled from source. All runtime files, native artifacts, symlinks, package
versions and build script hashes are recorded in `fleet-build-manifest.json`.

Security overrides include js-yaml 4.3.2, sharp 0.35.4, protobufjs 7.6.5,
hono 4.13.5, @hono/node-server 1.19.15, qs 6.16.0, and other published
advisory fixes. Full workspace audit results include build-only dependencies;
a source build is not a claim that every dependency is vulnerability-free or
that arbitrary generated code is safe. The unpublished extract-zip 2.0.2 fix
was not invented or forced into the lockfile; that package is excluded from the
worker runtime. The container sandbox remains the execution trust boundary.

## Acceptance and deployment

The build must pass both medium and xhigh headless calls through a mock OpenAI
stream and HTTP MCP server on loopback. It checks exit status, tool execution,
wire reasoning effort and V3 compressed logs. A third headless session obtains
six images through HTTP MCP and checks that requests retain at most four,
including after repeated reads of the same attachment. Adapter unit tests
exercise nested occurrences, exact bounds, combined byte/count limits, preserved
history and invalid configuration. Fleet tests verify canonical V3
usage is charged once, cache is normalized to inclusive input, the telemetry
opt-out crosses environment filtering, native dependency links survive assembly,
artifact corruption is rejected, and failed rollout restores configuration.

Build on CT 100 with the source archive preseeded at
`/var/cache/fleet/dsh-source/<commit>.tar.gz`, or set `SOURCE_ARCHIVE`:

```
bash deploy/pod/build-pod-image.sh
```

For authenticated mirror retrieval on the operator machine:

```
tea api repos/cornerstone/deepseek-harness/archive/183f08e9c6dde7e36cd2318eaee70b0da08fb35e.tar.gz -o source.tar.gz
```

The wrapper saves a receipt with the final image content ID under
`/var/cache/fleet/pod/`. Rollout drains Fleet before changing code or config,
verifies/extracts the source runtime to a versioned host path, generates a
matching headless template, and pins `sandbox.image` to the immutable image ID.
Host runtime paths include the image digest as well as the upstream commit,
so an overlay rebuild cannot reuse a different artifact at the same source SHA.
`headless_runtime` exposes that verified directory read-only at the same path
inside worker pods; the command therefore executes the selected release even
when its host path differs from the image's source directory.
The root-owned harness cannot be modified by the worker uid. Existing attempt
homes and the separate legacy interactive TUI install remain intact; this
upstream version no longer ships the old TUI profile. Failed deployment restores
the previous config before restarting the previous Fleet release.
