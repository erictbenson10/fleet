"""Per-attempt sandboxes (cornerstone/fleet#51).

Before this, every pod ran directly on the node: separate worktree and
`DSH_HOME`, but one kernel, one filesystem, one network, one uid, and one
environment carrying fleetd's own `GITEA_TOKEN` / `FLEET_PG_URL`. Worktrees
solve git correctness. They do nothing about blast radius — an attempt could
read or wreck another attempt's tree, and it held credentials that could merge
its own PR.

A sandbox is the OpenHands model, cut down to what fleet needs: one throwaway
container per attempt, built from `deploy/pod/Dockerfile`, with the workspace
and dsh home bind-mounted at **the same absolute paths** as on the host. Same
paths is the whole trick — `CONTEXT.md`, `harness.dsh.bin`, the session log the
sentinel tails and the workspace the fence guards all keep the names they
already had, so nothing above this file needs to translate a path.

Three rules shape it:

* **The container is disposable, the dirs are not.** Workspace and dsh home live
  on the host and survive a `fleetd` restart, so resume recreates a *fresh*
  container over the *same* directories, at the same attempt `n`.
* **The environment is deny-by-default.** The harness builds its env from
  `os.environ`, which on the node includes every secret in `/opt/fleet/.env`.
  A pod gets `ENV_ALLOW` and nothing else — that, not the filesystem, was the
  real credential leak.
* **Egress is stated as a policy, not a list.** An IP allowlist cannot express
  "package mirrors" (CDN names, rotating addresses). What carries the security
  is the *deny*: the lab is unreachable except for the handful of endpoints
  named in config.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import shlex
from collections.abc import Iterable, Mapping, Sequence
from ipaddress import ip_address, ip_network
from pathlib import Path
from typing import Protocol, runtime_checkable

from fleet.config import SandboxConfig

log = logging.getLogger("fleet.sandbox")

#: Container names are `fleet-<attempt id>`. Attempt ids are `<run>.<n>` plus an
#: optional suffix, and `.` is legal in a docker name after the first character.
NAME_PREFIX = "fleet-"

#: The only environment variables that cross into a pod.
#:
#: Everything else is dropped, including anything `/opt/fleet/.env` put in
#: fleetd's own environment. Adding to this list is a security decision: each
#: name here is something the pod genuinely cannot work without.
#: `PATH` and `HOME` are deliberately absent. The *image* is the authority on
#: both, and passing the host's values overrides it: the host's `HOME=/root` is
#: unwritable by the pod's uid, and dsh, npm and uv all write to `$HOME`; the
#: host's `PATH` lacks `/usr/local/node-22/bin`. Measured on CT 100 —
#: `docker run --user 999:991 fleet-pod:1 sh -c 'echo $HOME'` is
#: `/var/lib/agent`, and the override made it `/root`.
ENV_ALLOW = frozenset(
    {
        "LANG",
        "LC_ALL",
        "TERM",
        "TZ",
        # dsh's own knobs (fleet.harness.dsh.env)
        "DSH_HOME",
        "DSH_PERMISSION_MODE",
        # Which model this pod is on — for its crash log, and for anything that
        # puts $FLEET_MODEL in a request body.
        "FLEET_MODEL",
        "FLEET_MODEL_ENDPOINT",
        "FLEET_MODEL_API_KEY",
        # Identity of the attempt, and where fleet-mcp is (host-side, over http).
        "FLEET_ATTEMPT_ID",
        "FLEET_WORKDIR",
        "FLEET_MCP_URL",
        # npm/uv behave badly without a writable cache location.
        "NPM_CONFIG_CACHE",
        "UV_CACHE_DIR",
        "NODE_OPTIONS",
    }
)

#: What a *harness* may add to the allowlist for its own pods, declared on the
#: adapter as `Harness.env_allow` and passed through `build(env_allow=…)`.
#:
#: This exists because `ENV_ALLOW` is global and the `runner` harness (#222)
#: needs eleven variables that no other pod has any business seeing —
#: `MODEL_ENDPOINT`, `EFFORT` and friends are generic enough that putting them
#: on the global list would hand a dsh pod whatever fleetd's own environment
#: happens to hold under those names. A per-harness list keeps the widening
#: exactly as wide as the harness that needs it.
#:
#: `ENV_DENY_SUBSTRINGS` is applied to these too: a harness may widen the
#: allowlist, never the credential rule.

#: Names that must never reach a pod even if someone adds them to `ENV_ALLOW`
#: by accident. Belt and braces: this is checked *after* the allowlist.
ENV_DENY_SUBSTRINGS = ("TOKEN", "SECRET", "PASSWORD", "PG_URL", "API_KEY", "CREDENTIAL")

#: `FLEET_MODEL_API_KEY` is an allowed name that trips `ENV_DENY_SUBSTRINGS`.
#: The endpoints are keyless vLLM on the tailnet, so the variable is normally
#: empty; it is exempted rather than removed so a keyed endpoint still works.
ENV_DENY_EXEMPT = frozenset({"FLEET_MODEL_API_KEY"})

#: Names no workflow may request, whatever its `pod.env` says.
#:
#: `pod.env` (workflow.PodSpec) is a *deliberate* grant — a UI suite cannot sign
#: in without `UITEST_PASSWORD`, and `ENV_DENY_SUBSTRINGS` would refuse exactly
#: that name — so a grant overrides the credential-shape heuristic. This set is
#: what the grant may not override: fleetd's own identity. A pod holding
#: `GITEA_TOKEN` can merge its own PR; one holding `FLEET_PG_URL` can rewrite
#: the ledger it is judged by; one holding `FLEET_ADMIN_TOKEN` or
#: `FLEET_MCP_TOKEN` can drive the control plane and another pod's tool server.
#: Those are the four the sandbox exists for, and a workflow file — which a pod
#: on this repo's own backlog can edit — must not be able to hand them out.
ENV_NEVER = frozenset(
    {
        "GITEA_TOKEN",
        "FLEET_PG_URL",
        "FLEET_ADMIN_TOKEN",
        "FLEET_MCP_TOKEN",
    }
)

#: Credential-shaped names a workflow's `pod.env` grant MAY hand a pod. A
#: grant skips the shape heuristic — a password variable is supposed to be
#: called `…PASSWORD` — but that made `ENV_NEVER`'s four literals the only
#: thing between a workflow file and every other token in fleetd's environment
#: (`MEETINGS_GITEA_TOKEN` is a real Gitea token, and it is not on that list).
#: So the rule is shape-based with a named exception list, not a denylist:
#: a granted name matching `ENV_DENY_SUBSTRINGS` is refused unless it is here.
ENV_GRANTABLE_CREDENTIALS = frozenset(
    {
        # uitest signs in as the test user; `browser.type` substitutes the
        # value host-side, so the model never holds it (workflows/uitest.yaml).
        "UITEST_PASSWORD",
    }
)

#: Chain the egress policy lives in, and the jump into it from docker's own hook.
EGRESS_CHAIN = "FLEET-EGRESS"
DOCKER_USER_CHAIN = "DOCKER-USER"

#: Serialises network/iptables setup across concurrently starting pods.
_NETWORK_LOCK = asyncio.Lock()

#: Per-pod egress grants that are live *right now*: container name ->
#: (the pod's address on the bridge, the `host:port` endpoints it was granted).
#:
#: `FLEET-EGRESS` is one node-wide chain that every pod's start flushes and
#: rebuilds, so a grant cannot simply be appended when a pod starts — the next
#: pod's rebuild would drop it mid-run. It is held here instead and re-rendered
#: into the chain on every rebuild, and every rule it renders is scoped to the
#: granted pod's own source address, so a `uitest` pod's reach into the lab is
#: not also a `bugfix` pod's.
_POD_EGRESS: dict[str, tuple[str, tuple[str, ...]]] = {}

#: The command the runner passes as the pod's PID 1, in place of the old
#: `sleep infinity` (cornerstone/fleet#127).
#:
#: The container's init is the only process that ever waits for orphans. A
#: child that dies after its parent is killed — a `git` subprocess still
#: running when a background job's process group is torn down — reparents to
#: PID 1, and if PID 1 never calls `wait()` it stays a zombie *forever*,
#: burning one slot out of the pod's `pids` ceiling for the rest of the run.
#: `sleep infinity` never waits: pod f136.1 ended with 496 zombies pinning
#: pids.current at 512 until every fork in the pod failed with EAGAIN, and
#: the ceiling is unrecoverable from inside.
#:
#: A POSIX shell in a `wait` loop is the smallest init that does wait: the
#: shell reaps every dead child, orphan or not, and the loop keeps the
#: container alive. The trap exists so `docker stop` does not pay the full
#: `stop_timeout_s` — the kernel ignores an *unhandled* SIGTERM for PID 1.
#: The trap kills the loop's `sleep` child by the pid the loop recorded in
#: `$child`: `$(jobs -p)` inside command substitution is empty in dash (the
#: subshell does not inherit the job table), and `kill 0` also signals the
#: shell a second time, which dash segfaults on.
#:
#: The trap must also *reap* the child before exiting, not merely kill it:
#: `kill` only posts the SIGTERM — the child is still alive for a moment
#: after, and if the shell exits first the child reparents to whatever init
#: is above the container (which, in a live pod, may well be the old-style
#: `sleep infinity` that does not reap), and it becomes exactly the zombie
#: this init exists to prevent. `wait $child` inside the trap blocks until
#: the child is collected, so `docker stop` never leaves a child behind.
POD_INIT = (
    "trap 'kill $child 2>/dev/null; wait $child 2>/dev/null; exit 143' TERM; "
    "while :; do sleep 3600 & child=$!; wait $child 2>/dev/null; done"
)


class SandboxError(RuntimeError):
    """The sandbox could not be created or driven.

    Raised where the sentinel classifies it as `infra`/`harness`, never as the
    attempt's fault: a pod that could not be built is the runner's ground being
    wrong, and it must not consume an attempt.
    """


@runtime_checkable
class Sandbox(Protocol):
    """What the sentinel and the harness need from an isolation strategy."""

    #: Container id, or "" when there is no container (mode `none`).
    id: str

    async def start(self) -> None: ...

    def wrap(
        self, cmd: Sequence[str], *, cwd: Path, env: Mapping[str, str], stdin: bool = False
    ) -> tuple[list[str], dict[str, str], Path]: ...

    async def stop(self, *, failed: bool = False) -> None: ...

    async def logs(self, lines: int = 40) -> str:
        """The last lines the pod printed. Empty when there is no pod."""
        return ""


class NullSandbox:
    """`sandbox.mode: none` — the pre-#51 path, kept so a node without a built
    image still runs. Every method is the identity."""

    id = ""
    name = "none"
    exec_only = False

    async def start(self) -> None:
        return None

    def wrap(
        self, cmd: Sequence[str], *, cwd: Path, env: Mapping[str, str], stdin: bool = False
    ) -> tuple[list[str], dict[str, str], Path]:
        return list(cmd), dict(env), cwd

    async def handover(self) -> None:
        return None

    async def logs(self, lines: int = 40) -> str:
        """There is no container, so there is nothing the pipe did not already see."""
        return ""

    async def stop(self, *, failed: bool = False) -> None:
        return None


def filter_env(
    env: Mapping[str, str], extra_allow: Iterable[str] = (), *, workflow_allow: Iterable[str] = ()
) -> dict[str, str]:
    """Reduce an environment to what a pod is allowed to see.

    Deny-by-default, then a second pass that refuses anything *shaped* like a
    credential. The second pass exists because the first is a list a human
    edits, and the failure mode of that list is silent.

    `extra_allow` is one workflow's `pod.env` grant (docs/AUTOMATIONS.md §5.4):
    names, not values, declared in a reviewed file, for a stage that genuinely
    cannot work without them. A granted name skips the shape heuristic — a
    password variable is *supposed* to be called `…PASSWORD` — but never
    `ENV_NEVER`, which is fleetd's own identity and is not a workflow's to give
    away. Nothing is granted by default, so every other pod is unchanged.
    """
    allowed = ENV_ALLOW | set(extra_allow)
    granted = {str(name) for name in workflow_allow}
    refused = granted & ENV_NEVER
    if refused:
        log.warning("sandbox: pod.env may not grant %s — that is fleetd's own credential", ", ".join(sorted(refused)))
    granted -= ENV_NEVER
    # The shape heuristic applies to grants too, with a named exception list
    # (`ENV_GRANTABLE_CREDENTIALS`): four literals cannot enumerate every
    # token fleetd's environment will ever hold, and a workflow file is
    # something a pod on this repo's own backlog can edit.
    shaped = {
        name
        for name in granted
        if name not in ENV_GRANTABLE_CREDENTIALS and any(bad in name.upper() for bad in ENV_DENY_SUBSTRINGS)
    }
    if shaped:
        log.warning(
            "sandbox: pod.env may not grant %s — credential-shaped and not in ENV_GRANTABLE_CREDENTIALS",
            ", ".join(sorted(shaped)),
        )
    granted -= shaped
    out: dict[str, str] = {}
    for key, value in env.items():
        if key in granted:
            out[key] = value
            continue
        if key not in allowed or key in ENV_NEVER:
            continue
        if key not in ENV_DENY_EXEMPT and any(bad in key.upper() for bad in ENV_DENY_SUBSTRINGS):
            log.warning("sandbox: refusing to pass %s into a pod (matches a credential pattern)", key)
            continue
        out[key] = value
    return out


def container_name(attempt_id: str) -> str:
    """`fleet-<attempt id>`, sanitised to what docker accepts as a name."""
    safe = "".join(ch if (ch.isalnum() or ch in "_.-") else "-" for ch in attempt_id)
    return f"{NAME_PREFIX}{safe}"


def _endpoint(entry: str, *, source: str = "sandbox.egress.allow") -> tuple[str, str]:
    """`host:port`, split and checked. Anything else is an operator error."""
    host, _, port = str(entry).rpartition(":")
    if not host or not port.isdigit():
        raise SandboxError(f"{source} entry must be host:port, got {entry!r}")
    return host, port


def egress_rules(cfg: SandboxConfig, *, pods: Mapping[str, tuple[str, Sequence[str]]] | None = None) -> list[list[str]]:
    """The `FLEET-EGRESS` chain, in order. Pure, so the policy is testable.

    Order is the policy:

    1. established/related — replies to what we already allowed;
    2. per-pod grants — one workflow's `pod.egress`, scoped to that pod's own
       source address so the hole exists for that pod and no other;
    3. the named endpoints — Gitea relay, both vLLM deployments, DNS;
    4. the lab — dropped, and this is the rule that does the actual work;
    5. the public internet on `public_ports` — package mirrors;
    6. everything else — dropped.

    `pods` maps a container name to `(source address, endpoints)`. It is passed
    in rather than read from the module registry so the policy stays a pure
    function of its arguments. The grants come *before* the `private_cidrs`
    DROP, which is the point: the app a UI suite drives lives in the lab.

    `RETURN` hands the packet back to `DOCKER-USER`, which falls through to
    docker's own ACCEPT. `DROP` is terminal.
    """
    rules: list[list[str]] = [
        ["-m", "conntrack", "--ctstate", "ESTABLISHED,RELATED", "-j", "RETURN"],
    ]
    for container, (address, endpoints) in sorted((pods or {}).items()):
        if not address:  # a pod whose address we never learned grants nothing
            continue
        for entry in endpoints:
            host, port = _endpoint(entry, source=f"pod.egress ({container})")
            for proto in ("tcp", "udp"):
                rules.append(["-s", address, "-d", host, "-p", proto, "--dport", port, "-j", "RETURN"])
    for endpoint in cfg.egress.allow:
        host, port = _endpoint(endpoint)
        for proto in ("tcp", "udp"):
            rules.append(["-d", host, "-p", proto, "--dport", port, "-j", "RETURN"])
    for cidr in cfg.egress.private_cidrs:
        try:
            ip_network(cidr, strict=False)
        except ValueError as exc:
            raise SandboxError(f"sandbox.egress.private_cidrs entry {cidr!r} is not a network: {exc}") from exc
        rules.append(["-d", cidr, "-j", "DROP"])
    for port in cfg.egress.public_ports:
        rules.append(["-p", "tcp", "--dport", str(int(port)), "-j", "RETURN"])
    rules.append(["-j", "DROP"])
    return rules


class DockerSandbox:
    """One throwaway container for one attempt.

    `exec_only=True` is the critic's shape (#88): the container exists so that
    the host-side tool server can `docker exec` commands into it
    (`tests.run` / `build.run`), and *nothing else* — no agent loop, no tool
    server, no credential-holding process ever runs in it. It is created when
    the attempt starts and removed when the attempt ends, even a failed one,
    because the command output it ever carried was already captured into
    artifacts by the tool that ran it.
    """

    name = "docker"

    def __init__(
        self,
        cfg: SandboxConfig,
        *,
        attempt_id: str,
        workspace: Path,
        dsh_home: Path,
        uid: int | None = None,
        gid: int | None = None,
        extra_mounts: Iterable[tuple[Path, Path, str]] = (),
        read_only: bool = False,
        #: The running harness's `env_allow`, unioned onto `ENV_ALLOW` for this
        #: pod only (#222).
        env_allow: Iterable[str] = (),
        workflow_allow: Iterable[str] = (),
        #: Per-repo pod image (#90): `repos[].image` for this attempt's repo.
        #: `None` runs the base image `cfg.image_tag()` resolves.
        image: str | None = None,
        egress_allow: Iterable[str] = (),
        #: Exec-only pod (#88): a place to run commands, never to live.
        exec_only: bool = False,
    ) -> None:
        self.cfg = cfg
        self.attempt_id = attempt_id
        self.workspace = Path(workspace)
        self.dsh_home = Path(dsh_home)
        self.container = container_name(attempt_id)
        self.id = ""
        self.image = image or cfg.image_tag()

        #: This stage's `pod.env` / `pod.egress` grants (workflow.PodSpec).
        #: Empty for every workflow that does not ask, which is all of them but
        #: `uitest` — so the default pod is bit-for-bit what it was.
        self.egress_allow = tuple(dict.fromkeys(str(e) for e in egress_allow))
        # Must match the image's `agent` user or the bind mount is unwritable.
        self.uid = uid if uid is not None else _lookup_uid("agent", 999)
        self.gid = gid if gid is not None else _lookup_gid("agent", 991)
        self.extra_mounts = list(extra_mounts)
        self.read_only = read_only
        self.exec_only = exec_only
        if read_only:
            protected = self.workspace.resolve()
            home = self.dsh_home.resolve()
            if home == protected or home.is_relative_to(protected) or protected.is_relative_to(home):
                raise SandboxError("read-only workspace and writable dsh home must be separate directories")
            for source, destination, mode in self.extra_mounts:
                source, destination = Path(source).resolve(), Path(destination).resolve()
                if mode != "ro" and (
                    source == protected
                    or source.is_relative_to(protected)
                    or protected.is_relative_to(source)
                    or destination == protected
                    or destination.is_relative_to(protected)
                ):
                    raise SandboxError("extra writable mount would bypass the read-only workspace")
        self.env_allow = frozenset(str(name) for name in env_allow)
        self.workflow_allow = frozenset(str(name) for name in workflow_allow)

    # ------------------------------------------------------------------ start

    async def start(self) -> None:
        """Create the network, apply egress, hand the dirs over, run the pod."""
        async with _NETWORK_LOCK:
            await self._ensure_network()
            await self._apply_egress()
        await self._chown_workspace()
        # A container left behind by a killed fleetd owns the name we want. It
        # cannot be reused: its mounts point at the pre-restart inode set.
        await self._remove_stale()
        args = self._run_args()
        log.info("sandbox start %s image=%s", self.container, self.image)
        out = await self._docker(*args)
        self.id = out.strip().splitlines()[-1][:12] if out.strip() else ""
        if not self.id:
            raise SandboxError(f"docker run for {self.container} printed no container id")
        await self._grant_egress()

    async def _grant_egress(self) -> None:
        """Render this pod's `pod.egress` grant into the chain, scoped to its IP.

        Second pass on purpose: the rules name the pod's *source address*, and
        a container has no address until it is running. A grant that could not
        be scoped is refused rather than widened to every pod — an unreachable
        target fails the scenario it belongs to, which is visible; a hole for
        every pod on the node is not.
        """
        if not self.egress_allow:
            return
        address = await self._address()
        if not address:
            raise SandboxError(
                f"{self.container} was granted egress to {', '.join(self.egress_allow)} but has no address "
                f"on {self.cfg.network}, so the grant cannot be scoped to it"
            )
        endpoints = await self._resolve_grant()
        async with _NETWORK_LOCK:
            _POD_EGRESS[self.container] = (address, endpoints)
            await self._apply_egress()
        log.info("sandbox: %s (%s) granted egress to %s", self.container, address, ", ".join(endpoints))

    async def _resolve_grant(self) -> tuple[str, ...]:
        """The grant as addresses, resolved by the pod that will use them (fleet#402).

        `iptables -d <name>` resolves on the node, once, with the node's libc —
        and that answer has disagreed with the pod's own (the node's resolver
        flips `app.staging.example.internal` between the AdGuard rewrite and the
        public record). The grant is therefore resolved *inside the pod*, via
        the resolver it is pinned to, and every A record the name has is
        granted. Addresses, not names, go into the registry: the chain is
        rebuilt on every pod start on the node, and a rebuild must not
        re-resolve a running pod's grant into something else mid-run.

        A name the pod cannot resolve is an error here, at pod start, where
        the report can say so — not fifteen blocked scenarios later.
        """
        resolved: list[str] = []
        for entry in self.egress_allow:
            host, port = _endpoint(entry, source=f"pod.egress ({self.container})")
            try:
                ip_address(host)
            except ValueError:
                pass
            else:
                resolved.append(f"{host}:{port}")
                continue
            out = await self._docker("exec", self.container, "getent", "ahostsv4", host, check=False)
            addresses = tuple(dict.fromkeys(line.split()[0] for line in (out or "").splitlines() if line.split()))
            if not addresses:
                raise SandboxError(
                    f"{self.container} was granted egress to {host} but cannot resolve it "
                    f"(resolver {self.cfg.egress.resolver or 'node default'}); the grant would be a hole to nowhere"
                )
            log.info("sandbox: %s resolves %s -> %s", self.container, host, ", ".join(addresses))
            resolved.extend(f"{addr}:{port}" for addr in addresses)
        return tuple(dict.fromkeys(resolved))

    async def _address(self) -> str:
        """The pod's address on the bridge, per `docker inspect`."""
        fmt = "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}"
        out = await self._docker("inspect", "-f", fmt, self.container, check=False)
        return next((part for part in (out or "").split() if part), "")

    async def _revoke_egress(self) -> None:
        """Drop this pod's grant and re-render the chain without it."""
        if self.container not in _POD_EGRESS:
            return
        async with _NETWORK_LOCK:
            _POD_EGRESS.pop(self.container, None)
            with contextlib.suppress(Exception):  # teardown must never raise into a result
                await self._apply_egress()

    def _run_args(self) -> list[str]:
        mounts = [
            (self.workspace, self.workspace, "ro" if self.read_only else "rw"),
            (self.dsh_home, self.dsh_home, "rw"),
        ]
        mounts += [(Path(s), Path(d), m) for s, d, m in self.extra_mounts]
        args = [
            "run",
            "--detach",
            "--name",
            self.container,
            "--hostname",
            f"pod-{self.attempt_id}",
            "--network",
            self.cfg.network,
            "--user",
            f"{self.uid}:{self.gid}",
            # Resource ceilings: a pod must not be able to take the node down.
            "--cpus",
            str(self.cfg.cpus),
            "--memory",
            f"{int(self.cfg.memory_mb)}m",
            "--pids-limit",
            str(int(self.cfg.pids)),
            # dsh's spill plugin mkdtemps here on every boot; scratch dies with
            # the pod rather than accumulating on the node.
            "--tmpfs",
            f"/tmp:rw,nosuid,nodev,exec,size={int(self.cfg.tmpfs_mb)}m",
            # Nothing in a pod ever needs to gain privilege.
            "--security-opt",
            "no-new-privileges",
            "--cap-drop",
            "ALL",
        ]
        # fleet#402: the pod and its egress grant must resolve names the same
        # way, so the pod is pinned to one nameserver rather than inheriting
        # the node's resolv.conf (see EgressConfig.resolver).
        if self.cfg.egress.resolver:
            args += ["--dns", self.cfg.egress.resolver]
        for src, dst, mode in mounts:
            args += ["--mount", f"type=bind,src={src},dst={dst}" + (",readonly" if mode == "ro" else "")]
        # PID 1 must reap its orphans; see POD_INIT.
        args += [self.image, "sh", "-c", POD_INIT]
        return args

    async def _ensure_network(self) -> None:
        """Create the pod bridge, naming the interface so egress can match it."""
        existing = await self._docker("network", "ls", "--format", "{{.Name}}", check=False)
        if self.cfg.network in existing.split():
            return
        log.info("sandbox: creating network %s (%s)", self.cfg.network, self.cfg.subnet)
        await self._docker(
            "network",
            "create",
            "--driver",
            "bridge",
            "--subnet",
            self.cfg.subnet,
            "--opt",
            f"com.docker.network.bridge.name={self.cfg.network}",
            self.cfg.network,
        )

    async def _apply_egress(self) -> None:
        """(Re)build `FLEET-EGRESS` and make sure `DOCKER-USER` jumps into it.

        Rebuilt rather than patched: the chain is derived wholly from config, so
        flush-and-refill is both idempotent and self-healing after a docker
        restart flushes its own chains.
        """
        subnet = self.cfg.subnet
        await _iptables("-N", EGRESS_CHAIN, check=False)  # exists → rc 1, fine
        await _iptables("-F", EGRESS_CHAIN)
        for rule in egress_rules(self.cfg, pods=_POD_EGRESS):
            await _iptables("-A", EGRESS_CHAIN, *rule)
        # One jump, at the top, only for traffic leaving the pod subnet.
        jump = ["-s", subnet, "-j", EGRESS_CHAIN]
        if (await _iptables("-C", DOCKER_USER_CHAIN, *jump, check=False)) is None:
            await _iptables("-I", DOCKER_USER_CHAIN, "1", *jump)

    async def _chown_workspace(self) -> None:
        """Hand the bind-mounted dirs to the pod's uid.

        fleetd clones as root; the pod runs as `agent`. Without this the very
        first `git commit` inside the pod fails on a read-only tree, which reads
        as a task failure and consumes an attempt for a provisioning bug.
        """
        for path in (self.workspace, self.dsh_home):
            if not path.exists():
                raise SandboxError(f"sandbox: {path} does not exist; provision it before starting the pod")
            await _run("chown", "-R", f"{self.uid}:{self.gid}", str(path))

    async def handover(self) -> None:
        """Re-chown the mounts after the sentinel has written into them.

        The dsh home is populated *after* the container comes up — its cordis
        patch carries the tool server's URL, which does not exist until the
        sandbox does. Those files are written as the daemon's uid, so without
        this the pod cannot read its own profile.
        """
        await self._chown_workspace()

    async def _remove_stale(self) -> None:
        await self._docker("rm", "-f", self.container, check=False)

    # ------------------------------------------------------------------- wrap

    def wrap(
        self, cmd: Sequence[str], *, cwd: Path, env: Mapping[str, str], stdin: bool = False
    ) -> tuple[list[str], dict[str, str], Path]:
        """Turn a host command into the `docker exec` that runs it in the pod.

        The returned env is for the *docker client*, not the pod — the pod's
        environment is passed as explicit `-e` flags, filtered by `filter_env`,
        so nothing leaks in from fleetd's own process.
        """
        if not self.id:
            raise SandboxError(f"sandbox {self.container} is not started")
        inner = filter_env(env, self.env_allow, workflow_allow=self.workflow_allow)
        args = [self.cfg.docker_bin, "exec", "--user", f"{self.uid}:{self.gid}", "--workdir", str(cwd)]
        if stdin:
            # Docker otherwise gives the runtime EOF even when the host-side
            # process has a pipe. Native stdio protocols need an open channel.
            args.append("--interactive")
        for key, value in sorted(inner.items()):
            args += ["--env", f"{key}={value}"]
        args += [self.container, *cmd]
        # The docker CLI itself needs almost nothing; give it a clean environment
        # so a stray DOCKER_HOST in fleetd's env cannot redirect the exec.
        client_env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": os.environ.get("HOME", "/root")}
        return args, client_env, cwd

    # ------------------------------------------------------------------- stop

    async def logs(self, lines: int = 40) -> str:
        """`docker logs --tail` for this pod — read it before `stop` removes it.

        When a pod dies during plugin boot it prints its reason to the
        container and nothing reaches the harness pipe, so without this the
        failure event says `dsh rc=1` and nothing else.
        """
        if not self.id:
            return ""
        try:
            return await self._docker("logs", "--tail", str(lines), self.container, check=False)
        except Exception as exc:  # noqa: BLE001 - diagnostics must never fail an attempt
            log.warning("could not read logs for %s: %s", self.container, exc)
            return ""

    async def stop(self, *, failed: bool = False) -> None:
        """Stop the pod, and remove it unless it is worth keeping as evidence.

        `failed` pods are kept — up to `sandbox.keep_failed`, newest first — so
        `docker logs` and `docker inspect` still work after the attempt is over.
        A pod that dies during plugin boot prints its reason to the container
        and nothing reaches the harness pipe, so removing it on teardown
        destroyed the only copy. The tail is in the failure event either way;
        the container is what answers "what did its environment look like".

        A kept pod is stopped, never left running: it must not hold cpu, memory
        or a pids slot after the attempt has ended.

        An exec-only pod is never kept (#88): a critic attempt leaves no
        container behind, because it held nothing the host did not already
        capture — the command output, the transcript, the evidence artifacts.
        """
        if not self.container:
            return
        # Before the container goes: a grant outlives its pod only as a hole in
        # the chain, and a *kept* failed pod keeps its address, so the rule
        # would still name something.
        await self._revoke_egress()
        keep = failed and int(self.cfg.keep_failed) > 0 and not self.exec_only
        log.info("sandbox stop %s%s", self.container, " (kept for inspection)" if keep else "")
        await self._docker("stop", "--timeout", str(int(self.cfg.stop_timeout_s)), self.container, check=False)
        if keep:
            await self._prune_kept()
        else:
            await self._docker("rm", "-f", self.container, check=False)
        self.id = ""

    async def _prune_kept(self) -> None:
        """Keep the newest `keep_failed` stopped pods; remove the rest.

        Unbounded retention would fill the node with dead containers, which is
        the reason removing them looked reasonable in the first place.
        """
        listed = await self._docker(
            "ps",
            "-a",
            "--filter",
            f"name={NAME_PREFIX}",
            "--filter",
            "status=exited",
            "--format",
            "{{.Names}}",
            check=False,
        )
        names = listed.split()
        for name in names[int(self.cfg.keep_failed) :]:
            await self._docker("rm", "-f", name, check=False)

    # --------------------------------------------------------------- plumbing

    async def _docker(self, *args: str, check: bool = True) -> str:
        return await _run(self.cfg.docker_bin, *args, check=check) or ""


def _lookup_uid(name: str, default: int) -> int:
    try:
        import pwd  # noqa: PLC0415 - posix-only, imported where used

        return pwd.getpwnam(name).pw_uid
    except (ImportError, KeyError):
        return default


def _lookup_gid(name: str, default: int) -> int:
    try:
        import grp  # noqa: PLC0415 - posix-only, imported where used

        return grp.getgrnam(name).gr_gid
    except (ImportError, KeyError):
        return default


async def _iptables(*args: str, check: bool = True) -> str | None:
    """`iptables` with the wait lock held, so concurrent pods do not collide."""
    return await _run("iptables", "--wait", "5", *args, check=check)


async def _run(*cmd: str, check: bool = True, timeout_s: float = 120.0) -> str | None:
    """Run a command; return stdout, or None when it failed and `check` is off."""
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except (TimeoutError, asyncio.CancelledError) as exc:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        if isinstance(exc, asyncio.CancelledError):
            raise
        raise SandboxError(f"{cmd[0]} {' '.join(cmd[1:3])} timed out after {timeout_s}s") from None
    if proc.returncode != 0:
        if not check:
            return None
        err = (stderr or b"").decode(errors="replace").strip() or (stdout or b"").decode(errors="replace").strip()
        raise SandboxError(f"{shlex.join(cmd[:4])} failed ({proc.returncode}): {err[:400]}")
    return (stdout or b"").decode(errors="replace")


def build(cfg: SandboxConfig, *, attempt_id: str, workspace: Path, dsh_home: Path, **kwargs: object) -> Sandbox:
    """The sandbox for one attempt, per `sandbox.mode`."""
    if not cfg.enabled:
        if kwargs.get("read_only"):
            raise SandboxError("read-only agent requires an enabled container sandbox")
        return NullSandbox()
    return DockerSandbox(cfg, attempt_id=attempt_id, workspace=workspace, dsh_home=dsh_home, **kwargs)  # type: ignore[arg-type]


async def reap_orphans(cfg: SandboxConfig, *, keep: Iterable[str] = ()) -> list[str]:
    """Remove `fleet-*` containers that no live attempt owns.

    A `SIGKILL`ed fleetd leaves its pods running: they hold cpu, memory and a
    lease-less claim on a workspace. The daemon calls this at startup, so a
    restart cleans up after the process it replaced.
    """
    if not cfg.enabled:
        return []
    keep_names = {container_name(a) for a in keep}
    listed = await _run(cfg.docker_bin, "ps", "-a", "--format", "{{.Names}}", check=False)
    if listed is None:
        return []
    removed: list[str] = []
    for name in listed.split():
        if not name.startswith(NAME_PREFIX) or name in keep_names:
            continue
        await _run(cfg.docker_bin, "rm", "-f", name, check=False)
        removed.append(name)
    if removed:
        log.info("sandbox: reaped %d orphan pod(s): %s", len(removed), ", ".join(removed))
    return removed


__all__ = [
    "DOCKER_USER_CHAIN",
    "EGRESS_CHAIN",
    "ENV_ALLOW",
    "ENV_NEVER",
    "ENV_DENY_SUBSTRINGS",
    "NAME_PREFIX",
    "DockerSandbox",
    "NullSandbox",
    "POD_INIT",
    "Sandbox",
    "SandboxError",
    "build",
    "container_name",
    "egress_rules",
    "filter_env",
    "reap_orphans",
]
