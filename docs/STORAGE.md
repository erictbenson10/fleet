# Fleet storage and admission

The 2026-09-20 outage (#425) was allocation amplification followed by a retry
deadlock. 57 document attempts retained roughly 57 GiB in Git histories,
private Python environments and rendered artifacts. A document used the code
agent's depth-50, all-branch checkout, despite never editing a branch. GPU KV
capacity admitted many documents before their asynchronous provisioning had
consumed the disk. Quota failures and a deployment interruption requeued the
attempts; queued-work protection then kept all their runtimes. At 83.1/100 GiB,
the 80% disk guard prevented those retries from running and completing.

Containerd separately consumed 14 GiB on root while `/var/lib/docker` was a
nearly empty 32 GiB dedicated disk. With Docker's containerd image store,
Docker's data directory does not relocate `/var/lib/containerd`:
<https://docs.docker.com/engine/storage/containerd/>.

## Resource contract

- `node.max_active_pods` defaults to 12; `node.max_extract_pods` defaults to 8.
  Durable leases count across model deployments, including provisioning and
  reviews. GPU capacity remains a separate gate. Queue length allocates no
  runtime. Action workflows running on external CI do not consume local pods.
- `node.workspace_reserve_bytes` defaults to 2 GiB per active or starting pod.
  The final serialized lease check requires used bytes plus the reservations
  to fit below `disk_max` on both the workdir filesystem and every configured
  `storage_paths` filesystem. This is conservative admission headroom, not a
  filesystem quota on a running job; actual job growth still needs monitoring.
- `node.storage_paths` adds independent disk gates, e.g. `/var/lib/docker` on
  CT 100. The 80% guard remains intact. Code and reviews retain node capacity
  while extraction is at its own limit.
  The dedicated container disk is now 64 GiB: retained images and build cache
  used about 21 GiB, and live pod writable layers exhausted a 32 GiB allocation.
  Size each disk for its baseline plus the bounded workers' runtime and reserved
  growth below the guard; the reservations also apply before those layers grow.
- A fresh extraction fetches only one commit on the default branch. On retry,
  `.fleet-extract-source.json` pins the exact original SHA, origin and branch.
  Queued, unleased extraction attempts shed reproducible source/dependencies;
  **all** `.fleet-artifacts` contents remain, including fetched subjects,
  partial model output, logs and rendered pages. Rebuilding publishes `.git`
  last, so an interrupted rebuild is restartable from the same marker.
  Rebuilding also resets the harness profile while archiving its prior sessions,
  preventing stale template symlinks from colliding with the next launch.
- The sweeper never shelves coding-agent workspaces, live leases, unexpected
  source edits or local commits. Existing pre-fix extraction clones migrate
  through the same verified source marker. Downloaded subjects are hash-checked
  and reused even if their presigned URLs have expired.
- The disk-withheld path tries reclamation once per admission pass, rather
  than traversing the same directory tree for every queued job.
- Production retention uses `keep_workspaces: 3`,
  `workdir_max_bytes: 17179869184` (16 GiB retained-workspace budget), and the
  existing 8 GiB session-log cap. Protected work and extraction artifacts are
  not silently deleted to satisfy a byte target. Retention is not durable
  archival storage: consumers must collect completed artifacts promptly.
- Daily container maintenance retains all configured images plus the two
  newest numbered `fleet-pod` versions, drops older unreferenced versions,
  and targets a 2 GB build cache. Docker refuses to remove images still used
  by containers. Other repositories and non-versioned image tags are untouched.

These limits decouple worker count from backlog size and prevent the observed
burst/retry feedback loop. They do not promise infinite artifact capacity.
If retained inputs/results dominate disk, scale an acknowledged artifact
store with expiry/backpressure rather than raising `disk_max` or deleting
uncollected results. An immutable extraction image per source/dependency
revision is the next optimization if repeated dependency installation becomes
material; mutable environments must not be shared between untrusted pods.

## Container storage migration (CT 100)

1. Drain/stop `fleetd`. Confirm `docker ps -q` is empty. Install `rsync`.
2. Run `python3 /opt/fleet/deploy/container-storage.py`. It requires the dedicated
   Docker mount and no live Fleet/containers, stops the container services,
   copies metadata/layers with ownership, hardlinks and xattrs, and verifies
   file checksums. It bind-mounts the new store at the original containerd path
   and verifies every preexisting image reference. The systemd mount and
   containerd dependency persist across reboot and prevent a missing dedicated
   disk from silently falling back to root.
3. Run a disposable smoke container from the configured image, e.g.
   `docker run --rm --network none fleet-pod:7 python3 --version`.
4. Run the same script with `--finalize` only after smoke passes. It verifies
   the mount again and releases `/var/lib/containerd.before-fleet-storage`.
5. Set `node.storage_paths: [/var/lib/docker]`, apply the retention values above,
   start Fleet, and check `fleet status --json`, both filesystems and leases.

Before finalization, rollback is: stop Docker/socket/containerd, stop and
disable `var-lib-containerd.mount`, remove the containerd storage drop-in,
restore the retained original tree to `/var/lib/containerd`, daemon-reload,
then start containerd and Docker. Keep Fleet stopped until image smoke passes.
If copying fails, the original tree remains in place; inspect the failure and
restart the unchanged container services before resuming Fleet. Never run two
containerd processes against the same metadata store.
