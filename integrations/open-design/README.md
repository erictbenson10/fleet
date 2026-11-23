# Open Design through Fleet

The studio on CT 107 uses the `deepseek-harness` runtime card. Its `dsh`
executable is this HTTP/stdio transport. Each turn creates an `open-design`
subject run in Fleet on CT 100, admitted through the normal model, lease,
pause and budget checks. The model runs inside Fleet's Docker sandbox.

The native `@open-design/dsh-runtime` profile handles streaming, tools and
session resume. It is compiled from the same Gitea checkout as the studio.
An isolated DSH 0.1.2-rc.1 installation satisfies that companion's published
compatibility contract; Fleet's newer coding runtime remains independently
configured. The API reports the installed runtime's version.

## Install

1. Build the companion in the OpenDesign source build stage:

   ```sh
   pnpm --filter @open-design/dsh-runtime build
   pnpm -C packages/dsh-runtime pack --pack-destination /runtime
   ```

2. Copy the resulting tarball to Fleet and run `install-runtime.sh <tarball>`.
3. Configure Fleet:

   ```yaml
   open_design:
     enabled: true
     admit_while_paused: false
     repo: cornerstone/fleet
     home: /var/lib/fleet/open-design
     template_home: /opt/fleet/open-design-dsh-home
     runtime: /opt/fleet/open-design-dsh-runtime
   ```

   Provision `FLEET_OPEN_DESIGN_TOKEN` in Fleet's environment and the studio's
   environment. This separate key can only use `/api/open-design/*`; it cannot
   administer other Fleet runs. All studio endpoints, including reads, require
   it. Normal Fleet deployment reloads configuration after draining.

4. The infra `open-design` Ansible role installs `client.py`, `dsh`, and
   `src/fleet/open_design_files.py` at `/opt/fleet-transport` in the studio
   image, with Python 3. Set `DSH_BIN=/opt/fleet-transport/dsh`,
   `DSH_HOME=/opt/fleet-transport/dsh-home`, and
   `FLEET_OPEN_DESIGN_URL=http://10.0.3.40:8300`. The transport profile has a
   `profiles/open-design/package.json` so native runtime detection can probe it.
5. Select DeepSeek Harness and the Fleet model in the studio.

## Contract

- Each turn exchanges a disk-backed `tar-v1` project archive in chunks, without
  an aggregate project-size or file-count cap. Git metadata, dependencies,
  `.env` files, symlinks and browser crash dumps (`core`, `core.<pid>`) are excluded.
  The capability response advertises the archive protocol; legacy clients can
  still exchange small JSON snapshots during a rolling upgrade. Update both
  Fleet and the studio transport to support large projects.
- Only the project and private DSH home are writable. The Fleet source
  checkout is mounted read-only. The stable `/workspace/open-design-project`
  mount allows cold resumes in a new pod.
- Native usage frames charge the attempt ledger while it runs. The workflow
  sets a four-hour wall limit so active site-cloning turns can run past 30
  minutes, retains its 300,000-token budget setting, and disables native
  subagents. The context window is 262,144 tokens, matching Fleet's normal
  fix-stage reservation and clamped to the leased model's advertised capacity.
  Existing running turns retain their original context. Normal stall detection
  and operator cancellation still apply.
- A result reaches the studio after Fleet records successful delivery. Only
  changed files are applied; concurrent user edits cause a visible conflict.
  Files are delivered at the end of a turn, not progressively while it works.
  Native results, event streams and project archives persist under
  `open_design.home/requests/<source>/output/<attempt>` independently of workspace
  cleanup. A delivery failure preserves the native result for recovery.
  A native `max-tokens` stop is an interrupted result, never successful completion.
- Cancellation calls Fleet's normal eject path. Paused, exhausted or otherwise
  unavailable Fleet capacity leaves work queued; the transport does not bypass it.
- Operators can set `open_design.admit_while_paused: true` in Fleet's config
  to admit studio turns while keeping the background fleet paused. This is
  disabled by default and applies only to OpenDesign subject runs in its
  configured repository. Deployment draining, individual attempt pauses,
  model probes, disk, capacity and daily budgets still block admission.
  Set it back to `false` to restore the global pause for studio admission too.
- Fleet keeps native sessions under `open_design.home/sessions`; include this
  directory in the host's data backup. Project transport snapshots and native
  session logs are private to the scoped API. External MCP server injection is
  unsupported by this upstream profile and is rejected explicitly.

Validation: `uv run pytest -q tests/test_open_design.py`, `uv run ruff check .`,
and the full Fleet CI suite. For a live smoke, create an HTML file in a temporary
studio project, resume to edit it, and confirm both runs and token usage in Fleet.
