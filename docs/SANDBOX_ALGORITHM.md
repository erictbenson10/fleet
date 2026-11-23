# Sandbox algorithm (as-built)

What the per-attempt sandbox actually does, not what #51 asked for. Same
contract as `docs/FLEET_ALGORITHM.md`: every rule cites `path:line`, every
default and limit is named, and where the code and the issue disagree, the code
is what is written down. §9 lists what is *not* built yet.

Design: cornerstone/fleet#51. Image: `deploy/pod/Dockerfile`.

## 0. What problem this solves

Before it, every pod ran directly on CT 100. An attempt got its own worktree
and `DSH_HOME` and shared everything else: one kernel, one filesystem, one
network, one uid, and one environment carrying fleetd's `GITEA_TOKEN`,
`FLEET_PG_URL` and `FLEET_ADMIN_TOKEN`. Worktrees make git correct; they do
nothing about blast radius.

Two things measured on the running node made the case concretely:

* **The pod's environment was fleetd's.** `DshHarness.env` builds from
  `os.environ` (`harness/dsh.py:193`), and fleetd is started with
  `EnvironmentFile=/opt/fleet/.env` (`deploy/fleetd.service:29`). Every pod
  held a merge-capable Gitea token.
* **So was the pod's git config.** `default_origin` embedded the bot token in
  the clone URL, and git writes a clone URL verbatim into `.git/config` —
  inside the workspace, the one directory a sandbox bind-mounts. Fixed
  separately (#64); the sandbox does not depend on it, but without it the
  sandbox would have been theatre.

## 1. The unit

One Docker container per attempt, `fleet-<attempt id>`
(`sandbox.py:163-167`; `fb78.2` → `fleet-fb78.2`, and `.` is legal in a docker
name after the first character). Created at admit, destroyed on every path out.
The container is disposable; the workspace and dsh home on the host are not.

`sandbox.mode` (`config.py:230`) selects the strategy:

| value | class | behaviour |
|---|---|---|
| `none` (default) | `NullSandbox` (`sandbox.py:126`) | the pre-#51 path — `wrap()` is the identity |
| `docker` | `DockerSandbox` (`sandbox.py:204`) | one throwaway container |

`build()` (`sandbox.py:421`) is the only place that chooses.

## 2. Why the paths are identical on both sides

The mounts are `src == dst` (`sandbox.py:250-252`): the host's
`/var/lib/fleet/work/<attempt>` appears at `/var/lib/fleet/work/<attempt>`
inside, same for `<attempt>.dsh`. Everything above the runner therefore keeps
the names it already had — `CONTEXT.md`, `harness.dsh.bin`, the fence's
workspace, and the `.jsonl.zst` session log the stall watchdog tails
(`harness/dsh.py:319-345`, which reads it **on the host** and works unchanged).

This is why the image puts node at `/usr/local/node-22` and dsh at
`/opt/fleet/dsh` (`deploy/pod/Dockerfile`) — the paths `harness.dsh.node` and
`harness.dsh.bin` already name (`config.py:86-87`). No translation anywhere.

## 3. Who gets boxed

`Sentinel.start_sandbox` (`sentinel.py:534-557`) boxes an attempt when **all**
of:

1. `cfg.sandbox.mode == "docker"` (`config.py:252-254`, `SandboxConfig.enabled`);
2. the harness declares `sandboxed = True`;
3. the attempt is not interactive (`attempt.policy.interactive`).

| harness | `sandboxed` | why |
|---|---|---|
| `dsh` | `True` (`harness/dsh.py:139`) | untrusted model, real subprocesses |
| `claude-code` | `False` (`harness/claude_code.py:92`) | the critic — read-only, and it holds the Anthropic credential. Boxing it would move the one secret worth protecting *into* the sandbox |
| `fake` | `False` (`harness/fake.py:45`) | scripted; no subprocesses to isolate |

Interactive pods are exempt because `fleet attach` is a tmux pane a human is
already watching, and `docker exec -it` through tmux is a different plumbing
problem (`harness/dsh.py:223-233`).

Dispatch is on the property, never on the harness name: name-based dispatch
collided with the dsh template-home check and made the lifecycle untestable.

### 3.1 The exec-only pod (the critic's `tests.run`, #88)

The one case where an unsandboxed harness still gets a container. A
**read-only** attempt on a `sandboxed = False` harness — the critic — gets a
`DockerSandbox` with `exec_only=True` (`sentinel.py`, `start_sandbox`), built
from the same pod image over the same read-only `.review` workspace an author
would be boxed in. Nothing *lives* in it:

* no agent loop — the claude process (and its Anthropic credential) stays on
  the node, which is the whole reason the harness is unsandboxed;
* no tool server — `start_mcp_server` returns `None` for an exec-only pod,
  because the critic's fleet-mcp is the stdio child of claude, on the host. It
  is told the container by the harness (`harness/claude_code.py`,
  `_add_exec_pod_to_mcp_env`) through the same `FLEET_SANDBOX_*` env the
  host-side server gets, so `run_cmd`'s existing `docker exec` routing carries
  the command in. It is also told *which attempt it serves*: the sentinel
  passes a harness that spawns its own stdio server the same `pod_env` a dsh
  pod gets from the cordis patch (`sentinel.py`, `mcp_env`), and the harness
  writes it into the mcp config only. Before this the critic's stdio server
  served an empty attempt — its env came from the daemon's, which holds no
  `FLEET_ATTEMPT_ID` — and every tool call died at `get_policy` before it
  could reach `run_cmd` at all;
* no credential — the container is `docker run` without any `--env`, and
  `run_cmd`'s `docker exec` passes no `--env` either, so the only environment
  inside is the image's.

The name is `fleet-<attempt id>.review`, mirroring the `.review` workspace
suffix, so it cannot collide with — or be clobbered while reaping — the
author's pod (or a kept one) of the same attempt. It is removed on **every**
path out, including a failed ending: `DockerSandbox.stop` never applies
`keep_failed` to an exec-only pod, because the command output it ever carried
was already captured into artifacts by the tool that ran it. A critic attempt
leaves no container behind.

## 4. Start, in order

The provisioning order is not the obvious one:

    provision → sandbox → fleet-mcp → dsh home → handover

The sandbox must exist before the tool server, because the server needs the
container name to route `tests.run` back into the pod; the server must exist
before the dsh home, because the home's cordis patch carries its URL and bearer;
and the pod's uid takes ownership *last* (`handover`), because the home is
written after the container came up. Each stage names itself in its failure
event, and all of them are the runner's ground being wrong — never the task's
fault, never a consumed attempt.

`DockerSandbox.start()` (`sandbox.py:233-247`), under `_NETWORK_LOCK`
(`sandbox.py:98`) for the first two steps so concurrent admits do not race:

1. **Network.** `docker network create --driver bridge --subnet <subnet>
   --opt com.docker.network.bridge.name=<network>` (`sandbox.py:285-301`).
   The bridge is *named* rather than left as docker's generated `br-<id>` so
   the egress rules have a stable interface to match.
2. **Egress.** §5.
3. **Chown.** `chown -R <uid>:<gid>` over the workspace and dsh home
   (`sandbox.py:320-330`). fleetd clones as root; the pod runs as `agent`.
   Without this the pod's first `git commit` fails on a read-only tree, which
   would read as a *task* failure and consume an attempt for a provisioning bug.
4. **Reap the name.** `docker rm -f <name>` (`sandbox.py:332`). A container left
   by a killed fleetd owns the name and cannot be reused — its mounts point at
   the pre-restart inode set.
5. **Run.** `docker run --detach … sh -c POD_INIT` (`sandbox.py:249-283`).
   The container's PID 1 is a shell `wait` loop, not `sleep infinity`: it is
   the only thing that reaps the orphans a job teardown leaves behind, and an
   init that never waits leaves each one a zombie until the pids ceiling
   wedges every fork in the pod (#127).

## 5. Egress policy

Built by `egress_rules()` (`sandbox.py:169-202`), a pure function, into the
`FLEET-EGRESS` chain (`sandbox.py:94`), jumped into from `DOCKER-USER`
(`sandbox.py:95`) for the pod subnet only (`sandbox.py:303-318`). The chain is
flushed and refilled on every start rather than patched: it derives wholly from
config, so rebuild is both idempotent and self-healing after a docker restart
flushes its own chains.

**An allowlist is not achievable and pretending otherwise would be the bug.**
`deb.debian.org`, `registry.npmjs.org` and `pypi.org` are CDN names behind
rotating addresses; pinning them to IPs breaks on the mirror's next deploy, not
on ours. So the policy is three rules, and the one carrying the security is the
*deny*:

| # | rule | default | effect |
|---|---|---|---|
| 1 | conntrack | `ESTABLISHED,RELATED` | `RETURN` — replies to what was already allowed |
| 2 | `egress.allow` | `10.0.1.10:3080`, `10.0.3.31:8001`, `10.0.3.32:8002`, `10.0.1.53:53` (`config.py:197-204`) | `RETURN`, tcp **and** udp per entry (DNS is udp) |
| 3 | `egress.private_cidrs` | `10/8`, `172.16/12`, `192.168/16`, `100.64/10` (tailnet), `169.254/16` (link-local + cloud metadata) (`config.py:205-213`) | `DROP` |
| 4 | `egress.public_ports` | `[80, 443]` (`config.py:214`) | `RETURN` — package mirrors |
| 5 | — | — | `DROP` |

Order **is** the policy. All four allowed endpoints live inside `10/8`, so rule
2 must precede rule 3 or the lab drop swallows them; rule 4 must follow rule 3
or "the internet on 443" would re-open the lab. `RETURN` hands the packet back
to `DOCKER-USER`, which falls through to docker's ACCEPT; `DROP` is terminal.

What this reaches: the Gitea relay, the two vLLM deployments, DNS, and the
public internet on 80/443. What it does not: prod (`10.0.3.20`), MinIO
(`.164`), Neo4j (`.167`), staging Postgres (`10.0.4.10`), the Proxmox host,
and every other CT — none is named, and all are inside `10/8`.

A malformed `allow` entry or CIDR raises `SandboxError` at start
(`sandbox.py:186-196`) rather than silently producing a chain with a hole.

### 5.1 Per-workflow grants (`pod.egress`)

A workflow's stage may name extra `host:port` endpoints (`workflow.PodSpec`),
added for the `uitest` suite, which cannot test an app it may not reach.

`FLEET-EGRESS` is one node-wide chain that every pod's start flushes and
rebuilds, so a grant cannot simply be appended — the next pod's rebuild would
drop it mid-run. Live grants are held in `sandbox._POD_EGRESS`
(container → address, endpoints), re-rendered on every rebuild, and every rule
is **scoped to the granting pod's own source address** and placed ahead of the
`private_cidrs` DROP:

```
-s 172.31.240.7 -d 10.0.3.23 -p tcp --dport 443 -j RETURN
```

The address is not known until the container is running, so the sequence is
apply → `docker run` → `docker inspect` for the address → register → re-apply;
`stop()` unregisters and re-applies. A grant whose address cannot be read is a
`SandboxError`: an unreachable target fails one scenario, which is visible, and
a hole for every pod on the node is not.

A grant is registered as **addresses, not names** (`_resolve_grant`, fleet#402).
`iptables -d <name>` would resolve on the node at insert time, and the node's
resolver has answered `app.staging.example.internal` inconsistently — the
AdGuard rewrite `10.0.3.23` one moment, the public `100.64.0.10` the next —
so a chain built from one answer dropped a pod connecting on the other, and the
suite failed at login two nights running. Now every pod is pinned to
`egress.resolver` (`docker run --dns`, default AdGuard `10.0.1.53`), and each
granted name is resolved *by the pod* (`docker exec … getent ahostsv4`) with
every A record it returns granted; the resolved addresses are what the registry
holds, so another pod's rebuild cannot re-resolve a running pod's grant into
something else. A name the pod cannot resolve is a `SandboxError` at pod start,
where the report can say so. Literal `ip:port` entries pass through untouched.

## 6. The environment boundary

`filter_env()` (`sandbox.py:145-161`) is deny-by-default in two passes:

1. keep only names in `ENV_ALLOW` (`sandbox.py:57-84`);
2. of those, drop anything containing `TOKEN`, `SECRET`, `PASSWORD`, `PG_URL`,
   `API_KEY` or `CREDENTIAL` (`sandbox.py:86`).

The second pass exists because the first is a list a human edits and its failure
mode is silent. `FLEET_MODEL_API_KEY` is the one exemption
(`sandbox.py:91`): the vLLM endpoints are keyless on the tailnet so it is
normally empty, but a keyed endpoint must still work.

`ENV_ALLOW` today: `LANG`, `LC_ALL`, `TERM`, `TZ`, `DSH_HOME`,
`DSH_PERMISSION_MODE`, `FLEET_MODEL`, `FLEET_MODEL_ENDPOINT`,
`FLEET_MODEL_API_KEY`, `FLEET_ATTEMPT_ID`, `FLEET_WORKDIR`, `FLEET_MCP_URL`,
`NPM_CONFIG_CACHE`, `UV_CACHE_DIR`, `NODE_OPTIONS`. **Adding a name here is a
security decision.**

### 6.1 Per-workflow grants (`pod.env`)

A workflow's stage may name extra environment variables (`workflow.PodSpec`),
added so the `uitest` suite can sign in. Names, never values: fleetd holds the
values, and a grant in a reviewed file says which of them one workflow's pod
may see. `filter_env(env, extra_allow=…)` lets a granted name through and
**skips pass 2** for it — a password variable is supposed to be called
`…PASSWORD`, so the shape heuristic would refuse exactly the case the grant
exists for.

What a grant may never override is `ENV_NEVER`: `GITEA_TOKEN`, `FLEET_PG_URL`,
`FLEET_ADMIN_TOKEN`, `FLEET_MCP_TOKEN`. A pod holding those can merge its own
PR, rewrite the ledger it is judged by, or drive another pod's tool server — and
a workflow file is editable by a pod working this repo's own backlog, so the
denial has to sit below the grant rather than beside it.

The pod does not have to *read* the value either. The granted names reach the
host-side tool server as `FLEET_POD_ENV`, and `browser.type` substitutes
`$UITEST_PASSWORD` there, recording the placeholder in the `tool.call` event.

`PATH` and `HOME` are deliberately *not* on it. The image is the authority on
both, and passing the host's values overrides it — the host's `HOME=/root` is
unwritable by the pod's uid, and dsh, npm and uv all write to `$HOME`. Measured
on the node: `docker run --user 999:991 fleet-pod:1 sh -c 'echo $HOME'` gives
`/var/lib/agent`, and the override made it `/root`.

The pod's environment is passed as explicit `--env` flags on the `docker exec`
(`sandbox.py:337-358`), never inherited. The docker *client* gets only `PATH`
and `HOME`, so a stray `DOCKER_HOST` in fleetd's environment cannot redirect
the exec somewhere else.

`wrap()` **raises** if the sandbox is not started (`sandbox.py:347`). Failing
open there would run the pod's command on the node, which is the one bug this
whole file exists to prevent.

## 7. Limits

All per pod, all on the `docker run` (`sandbox.py:249-283`):

| flag | config | default | why |
|---|---|---|---|
| `--cpus` | `sandbox.cpus` | `2.0` (`config.py:236`) | fractional; the node has 8 |
| `--memory` | `sandbox.memory_mb` | `4096` (`config.py:237`) | node must hold `max_pods x` this alongside fleetd + Postgres |
| `--pids-limit` | `sandbox.pids` | `512` (`config.py:239`) | a fork bomb must not take the node down |
| `--tmpfs /tmp` | `sandbox.tmpfs_mb` | `1024` (`config.py:242`) | `rw,nosuid,nodev,exec`; dsh's spill plugin mkdtemps here on every boot, and scratch dies with the pod |
| `--security-opt` | — | `no-new-privileges` | nothing in a pod needs to gain privilege |
| `--cap-drop` | — | `ALL` | — |
| `--user` | — | `agent` uid/gid, read from the host via `pwd`/`grp` with fallback `999:991` (`sandbox.py:375-391`) | must match the image, or the bind mount is unwritable |

Admission does **not** know about these (§9): they are sized against the node,
not negotiated per attempt.

## 8. Teardown and resume

`stop()` is `docker stop --timeout <stop_timeout_s>` (default `10`) and then,
for a clean ending, `docker rm -f`. It is idempotent.

**A failed pod is stopped but kept**, up to `sandbox.keep_failed` (default `3`,
newest first). This is not tidiness — it is the single change that would have
saved the most time in this feature's history. A pod that dies during plugin
boot prints its reason *to the container*, and nothing reaches the harness pipe,
so removing it on teardown destroyed the only copy: a `421 Invalid Host header`
stayed invisible through 284 failures, and a `127` through another 57, both
reported upward as a bare `dsh rc=1`. The stdout tail reaches the failure event
either way; the container is what answers "what did its environment actually
look like". Retention is capped because unbounded retention would fill the node,
which is why removing them looked reasonable in the first place.

It is also the cheapest change available, not merely the most debuggable: each
attempt that hit the exit-127 wall burned roughly **500k input tokens** before
giving up, because every retry re-sent the whole context. An invisible boot
failure costs half a million input tokens to learn nothing. A kept container
costs a few hundred megabytes on a 60G disk.

`Sentinel.stop_sandbox` (`sentinel.py:559-567`) runs on **every** path out of an
attempt — done, declined, budget kill, harness explosion, and daemon shutdown —
and swallows its own errors so a teardown failure cannot change the attempt's
outcome. One test per path (`tests/test_sentinel.py`), because a pod created and
not destroyed is invisible until the node runs out of memory.

Shutdown is the interesting one. `asyncio.CancelledError` is re-raised so the
attempt row stays `running`, its lease expires, and `expire_leases` re-queues it
at the same `n` — but the container still goes first: a pod nobody is renewing a
lease for must not keep burning cpu.

**Resume** therefore has no special case. The workspace and dsh home are on the
host and survive; the next admit of the same attempt id re-provisions over the
same paths and gets a *fresh* container. `reap_orphans` (`sandbox.py:430-448`)
runs at daemon startup (`daemon.py:109`) and removes every `fleet-*` container
no live attempt owns, which is what makes that true after a `SIGKILL` rather
than merely intended.

Note the stall path: killing a `docker exec` client does not signal the process
inside the pod (`harness/dsh.py:336-344`). The container teardown is what stops
it, which is why teardown is unconditional rather than only on the happy path.

## 9. The tool server

`fleet-mcp` used to be a *child of the pod*, spawned over stdio with
`FLEET_PG_URL` and the bot's Gitea token in its config env. That cannot work in
a container at all — the image carries no fleet source — and it is the reason
`mode: docker` was unusable until now.

A sandboxed attempt gets its own server **on the host** instead
(`Sentinel.start_mcp_server`), and the pod is handed a URL and a bearer:

| | stdio (unsandboxed) | streamable-http (sandboxed) |
|---|---|---|
| where it runs | inside the pod | on the node |
| pod holds | `FLEET_PG_URL`, `GITEA_TOKEN` | a URL and one bearer token |
| patch keys | `command`, `args`, `env`, `cwd` | `url`, `headers` |

`transport` is the **discriminator of a union**, and the two arms accept
disjoint keys — mixing them fails validation, and omitting it makes the plugin
load, register nothing, and report no error. The schema was read off the
installed package on the node, not inferred.

**The bearer never reaches the database.** It is minted per attempt, lives in
the sentinel's memory and in the patch file the pod must be able to read, and
dies when the process does. There is nothing in the ledger to leak and nothing
to rotate. It is not optional: every pod shares the bridge, so without it pod A
could drive pod B's tool server — commit to B's branch, answer B's questions,
spend B's budget.

The server binds to the pod bridge's gateway (`gateway_of(subnet)`, the first
usable address, which is what docker assigns the bridge itself), on a
per-attempt port from `MCP_PORT_BASE`. Never `0.0.0.0`: this surface can commit,
push and comment as the bot. `wait_for_port` gives it `MCP_READY_TIMEOUT_S`
(20s) to accept a connection, and a server that died on the way reports its
stderr — "connection refused" would say nothing.

### 9.1 Why `run_cmd` had to move too

Once the server is host-side, `tests.run` and `build.run` execute wherever the
*server* is — and they are an agent-chosen command line. Unrouted, that is a
shell on the fleet node as the daemon's uid, handed to every attempt. It is a
sharper edge than any environment variable, because it needs nobody to go
looking for anything.

`ToolContext.run_cmd` therefore routes through `docker exec` when the attempt
has a container. Bind mounts use identical host and container paths, so `cwd`
needs no translation.

`ctx.git` is the deliberate exception and the only caller of `on_host=True`.
Git is the *governed* surface: the fence is evaluated on the index, `closes #N`
is rewritten before a push, and the Gitea credential is held host-side on
purpose (#64). Running it in the pod would either move the credential in or
simply fail. An agent cannot reach that flag — it is not a tool argument.

### 9.2 `sandbox.require`

One key (`config.py`, default `false`) closes the root-shell edge without Docker
being on everywhere: with it, an attempt that has no pod gets `code=126` and a
refusal from `tests.run`/`build.run` rather than a command running on the node.

It used to be the critic's problem (§10, before #88): the critic has no pod, so
the key either refused its `tests.run` — verdicts with no test evidence, which
the merge gate reads as advisory/held — or, off, left it a shell on the node.
The exec-only pod (§3.1) closes that gap: with `sandbox.mode: docker` the
critic's command execution runs in the container and records evidence like any
pod's, and the refusal now only fires for what it was built for — an attempt
that has no pod at all.

## 10. Still not built

* **Per-attempt Gitea tokens.** Largely obviated: with the server host-side the
  credential never leaves the host, so the pod needs none at all.
* **No admission accounting.** Nothing checks node memory against
  `max_pods x memory_mb` before admitting.
* **The image is not distributed.** Built in place on each node by
  `deploy/pod/build-pod-image.sh`; there is no registry.

## 11. Building the image

```bash
bash deploy/pod/build-pod-image.sh          # tag from deploy/pod/VERSION
VERIFY_ONLY=1 bash deploy/pod/build-pod-image.sh
```

Bump `deploy/pod/VERSION` in the same commit as any Dockerfile change: pods are
recreated per attempt, so a new tag rolls out on the next admit with no restart,
and an unchanged tag means an unchanged pod. `sandbox.image` must name it.

The verify pass asserts the *contract* — the two paths, the uid, the toolchain,
and that no fleet credential or source is in the image — not that the build
exited 0. A build that succeeds and puts node somewhere else fails at admit with
a useless "no such file".

Two gotchas the build already cost:

* **`/usr/sbin` must be on `PATH`.** `groupadd` lives there; an explicit `PATH`
  without it fails the agent-user layer with exit 127 (#63).
* **The agent-user layer sits above node/dsh/uv on purpose.** `npm i dsh` is
  ~12 minutes and single-threaded; the uid is the most likely thing to change
  (a rebuilt CT renumbers the user, and the build script reads it from
  `id -u agent`). Below it, a one-character edit costs a full rebuild.

## 12. Node prerequisites

CT 100 is an unprivileged LXC. Docker needs:

```bash
pct set 100 --features nesting=1,keyctl=1 --mp0 local:32,mp=/var/lib/docker
```

The mountpoint is **not optional**. `/var/lib` in the CT is ZFS, where
`overlay2` cannot run; docker then falls back to `vfs`, which copies the whole
image per container. A `dir`-type Proxmox storage creates a raw **ext4** image,
which is what overlay2 wants. `local` needs `rootdir` in its content types first
(`pvesm set local --content backup,vztmpl,iso,rootdir`).

Verified:

```
# docker info --format 'storage-driver={{.Driver}} cgroup={{.CgroupVersion}}'
storage-driver=overlayfs cgroup=2
```
