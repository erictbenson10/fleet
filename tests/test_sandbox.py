"""Sandbox configuration (cornerstone/fleet#51).

The runner itself lands in the next change; what is pinned here is the *shape*
config makes available to it, because `config.yaml` is a P6 change-controlled
artifact and a silently-accepted typo in the egress list is a hole nobody sees.
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
import yaml

from fleet.config import Config, SandboxConfig
from fleet.sandbox import (
    DockerSandbox,
    NullSandbox,
    SandboxError,
    container_name,
    egress_rules,
    filter_env,
)

pytestmark = pytest.mark.anyio

REPO_ROOT = Path(__file__).resolve().parents[1]
POD_DIR = REPO_ROOT / "deploy" / "pod"


def test_sandbox_defaults_to_the_pre_51_path() -> None:
    """A node that has never built an image must keep working."""
    cfg = Config()
    assert cfg.sandbox.mode == "none"
    assert cfg.sandbox.enabled is False


def test_docker_mode_reads_as_enabled() -> None:
    assert SandboxConfig(mode="docker").enabled is True


def test_unknown_mode_is_rejected() -> None:
    with pytest.raises(ValueError, match="sandbox.mode"):
        SandboxConfig(mode="podman")


def test_unknown_sandbox_key_is_rejected() -> None:
    """`extra=forbid` is the only thing standing between a typo and a silent default."""
    with pytest.raises(ValueError):
        SandboxConfig(memory_gb=4)


def test_egress_denies_the_lab_and_allows_only_named_endpoints() -> None:
    """The security-carrying rule: RFC1918 + tailnet are denied by default."""
    eg = SandboxConfig().egress
    for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10"):
        assert cidr in eg.private_cidrs
    # Prod (10.0.3.20), Postgres, Neo4j and MinIO are all inside 10/8 and none
    # of them are named — that is the whole guarantee.
    assert not any(a.startswith(("10.0.3.20", "10.0.3.21", "10.0.3.22")) for a in eg.allow)
    assert eg.public_ports == [80, 443]


def test_example_config_resolves_to_the_built_image() -> None:
    """config.example.yaml is the shape of record, and it must resolve to VERSION.

    It no longer *names* the tag: naming it makes a VERSION bump a two-place
    change whose second place is an untracked config on the CT that no PR can
    touch. The example omits it and the tag is derived, so what the daemon asks
    Docker for and what the deploy just built are the same string by
    construction. This asserts the resolution, which is the property that
    matters either way.
    """
    raw = yaml.safe_load((REPO_ROOT / "config.example.yaml").read_text(encoding="utf-8"))
    cfg = Config.model_validate(raw)
    version = (POD_DIR / "VERSION").read_text(encoding="utf-8").strip()
    assert cfg.sandbox.image_tag(root=REPO_ROOT) == f"fleet-pod:{version}"


def test_dockerfile_puts_node_and_dsh_where_the_harness_config_looks() -> None:
    """The image's whole contract with the sentinel is these two paths."""
    dockerfile = (POD_DIR / "Dockerfile.toolchain").read_text(encoding="utf-8")
    dsh = Config().harness.dsh
    assert dsh.node == "/usr/local/node-22/bin/node"
    assert dsh.bin == "/opt/fleet/dsh/node_modules/.bin/dsh"
    assert "/usr/local/node-22" in dockerfile
    assert "/opt/fleet/dsh" in dockerfile


def test_pod_image_carries_no_fleet_credentials() -> None:
    """Nothing that could merge a PR or reach prod may be baked into the image.

    Comments are stripped first: the Dockerfile's header *names* these variables
    to say they are absent, and a check that cannot tell an instruction from a
    sentence about one would forbid documenting the guarantee.
    """
    lines = (POD_DIR / "Dockerfile").read_text(encoding="utf-8").splitlines()
    instructions = "\n".join(ln for ln in lines if not ln.lstrip().startswith("#"))
    for secret in ("GITEA_TOKEN", "FLEET_PG_URL", "FLEET_ADMIN_TOKEN", "id_rsa", "id_ed25519"):
        assert secret not in instructions, f"{secret} must never reach a pod"
    # Source builds need COPY, but copying the Fleet repo would drag its
    # credentials into the image. Only these reviewed context/stage paths may
    # cross the build boundary; the build wrapper makes a fresh narrow context.
    copies = [line for line in instructions.splitlines() if line.startswith("COPY ")]
    assert copies == [
        "COPY source /tmp/policy",
        "COPY inputs /tmp/inputs",
        "COPY --from=build /tmp/dsh-runtime /opt/fleet/dsh-releases/${SOURCE_COMMIT}",
        "COPY --from=build /tmp/compat-results/summary.json /usr/share/fleet/dsh-compat.json",
        "COPY source/lock.json /usr/share/fleet/dsh-source-lock.json",
    ]
    assert not any(line.startswith("ADD ") for line in instructions.splitlines())
    toolchain = (POD_DIR / "Dockerfile.toolchain").read_text(encoding="utf-8")
    assert not any(line.startswith(("COPY ", "ADD ")) for line in toolchain.splitlines())


def test_build_script_is_executable_shell() -> None:
    script = POD_DIR / "build-pod-image.sh"
    assert script.stat().st_mode & 0o111, "build-pod-image.sh must be executable"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0


# --------------------------------------------------------------------- runner


def test_null_sandbox_is_the_identity() -> None:
    """`mode: none` must change nothing about how a command is launched."""
    box = NullSandbox()
    cmd, env, cwd = box.wrap(["node", "dsh"], cwd=Path("/w"), env={"A": "1"})
    assert (cmd, env, cwd) == (["node", "dsh"], {"A": "1"}, Path("/w"))
    assert box.id == ""


def test_build_returns_a_null_sandbox_unless_docker_is_configured() -> None:
    from fleet import sandbox as sb

    made = sb.build(SandboxConfig(), attempt_id="a.1", workspace=Path("/w"), dsh_home=Path("/w.dsh"))
    assert isinstance(made, NullSandbox)
    made = sb.build(SandboxConfig(mode="docker"), attempt_id="a.1", workspace=Path("/w"), dsh_home=Path("/w.dsh"))
    assert isinstance(made, DockerSandbox)


def test_container_name_survives_an_attempt_id_with_a_dot() -> None:
    """Attempt ids are `<run>.<n>`; docker allows `.` after the first character."""
    assert container_name("fb78.2") == "fleet-fb78.2"
    assert container_name("fb78.2.review") == "fleet-fb78.2.review"
    assert container_name("weird/id") == "fleet-weird-id"


# ------------------------------------------------------------ the credential boundary


def test_filter_env_drops_every_fleet_secret() -> None:
    """The real leak #51 closes: the harness built its env from `os.environ`,
    which on the node carries everything in /opt/fleet/.env."""
    hostile = {
        "GITEA_TOKEN": "ghp_realtoken",
        "FLEET_PG_URL": "postgresql://fleet@localhost/fleet",
        "FLEET_ADMIN_TOKEN": "admin",
        "AWS_SECRET_ACCESS_KEY": "nope",
        "ANTHROPIC_API_KEY": "sk-ant-nope",
        "SSH_AUTH_SOCK": "/tmp/agent.sock",
        "DSH_HOME": "/var/lib/fleet/work/a.1.dsh",
        "FLEET_MODEL": "Qwen3.8-27B-FP8",
        "PATH": "/usr/bin",
    }
    out = filter_env(hostile)
    # PATH is absent on purpose — see the image-authority test below.
    assert out == {
        "DSH_HOME": "/var/lib/fleet/work/a.1.dsh",
        "FLEET_MODEL": "Qwen3.8-27B-FP8",
    }


def test_filter_env_refuses_credential_shaped_names_even_if_allowlisted() -> None:
    """Second pass: the allowlist is a list a human edits, and its failure mode
    is silent."""
    from fleet import sandbox as sb

    with mock.patch.object(sb, "ENV_ALLOW", frozenset({"SNEAKY_TOKEN", "TERM"})):
        assert sb.filter_env({"SNEAKY_TOKEN": "x", "TERM": "xterm"}) == {"TERM": "xterm"}


def test_pod_env_grant_cannot_hand_out_a_credential_shaped_name() -> None:
    """A `pod.env` grant skips the shape heuristic only for names on the
    explicit exception list. `ENV_NEVER`'s four literals cannot enumerate every
    token in fleetd's environment: `MEETINGS_GITEA_TOKEN` is a real Gitea token
    and was one workflow-file edit away from a pod."""
    env = {
        "MEETINGS_GITEA_TOKEN": "real",
        "UITEST_PASSWORD": "pw",
        "UITEST_USERNAME": "u",
        "SOME_API_KEY": "k",
        "TERM": "xterm",
    }
    out = filter_env(env, workflow_allow=["MEETINGS_GITEA_TOKEN", "UITEST_PASSWORD", "UITEST_USERNAME", "SOME_API_KEY"])
    assert out == {"UITEST_PASSWORD": "pw", "UITEST_USERNAME": "u", "TERM": "xterm"}
    # And fleetd's own identity is refused before the shape rule even runs.
    assert "GITEA_TOKEN" not in filter_env({"GITEA_TOKEN": "x"}, workflow_allow=["GITEA_TOKEN"])


def test_model_api_key_is_the_one_allowed_credential() -> None:
    """vLLM on the tailnet is keyless, so this is normally empty — but a keyed
    endpoint must still work, so the name is exempted rather than dropped."""
    assert filter_env({"FLEET_MODEL_API_KEY": "k"}) == {"FLEET_MODEL_API_KEY": "k"}


# -------------------------------------------------------------------- egress


def test_egress_drops_the_lab_and_permits_only_named_endpoints() -> None:
    rules = egress_rules(SandboxConfig())
    flat = [" ".join(r) for r in rules]

    assert flat[0].startswith("-m conntrack")
    assert "-d 10.0.1.10 -p tcp --dport 3080 -j RETURN" in flat
    assert "-d 10.0.3.31 -p tcp --dport 8001 -j RETURN" in flat
    assert "-d 10.0.3.32 -p tcp --dport 8002 -j RETURN" in flat
    assert "-d 10.0.1.53 -p udp --dport 53 -j RETURN" in flat  # DNS is udp
    assert "-d 10.0.0.0/8 -j DROP" in flat
    assert "-d 100.64.0.0/10 -j DROP" in flat  # tailnet
    assert flat[-1] == "-j DROP"  # default deny

    # Order is the policy: every *endpoint* allow must precede the lab drops, or
    # the 10/8 rule would swallow all four of them. The public-port RETURNs come
    # after on purpose — they must not re-open the lab.
    last_endpoint_allow = max(i for i, f in enumerate(flat) if f.startswith("-d ") and f.endswith("-j RETURN"))
    first_lab_drop = min(i for i, f in enumerate(flat) if f.endswith("-j DROP") and f.startswith("-d "))
    assert last_endpoint_allow < first_lab_drop
    assert first_lab_drop < min(i for i, f in enumerate(flat) if f.startswith("-p tcp --dport 443"))


def test_egress_reaches_no_prod_or_data_host() -> None:
    """Prod, MinIO and Neo4j are all inside 10/8 and none is named."""
    flat = [" ".join(r) for r in egress_rules(SandboxConfig())]
    for host in ("10.0.3.20", "10.0.3.21", "10.0.3.22", "10.0.4.10"):
        assert not any(f.startswith(f"-d {host} ") and f.endswith("RETURN") for f in flat)


def test_egress_rejects_a_malformed_allow_entry() -> None:
    with pytest.raises(SandboxError, match="host:port"):
        egress_rules(SandboxConfig(egress={"allow": ["10.0.1.10"]}))


def test_egress_rejects_a_malformed_cidr() -> None:
    with pytest.raises(SandboxError, match="not a network"):
        egress_rules(SandboxConfig(egress={"private_cidrs": ["10.0.0.0/soon"]}))


# ---------------------------------------------------------------- docker argv


def _box(**kw: object) -> DockerSandbox:
    return DockerSandbox(
        SandboxConfig(mode="docker"),
        attempt_id="fb78.2",
        workspace=Path("/var/lib/fleet/work/fb78.2"),
        dsh_home=Path("/var/lib/fleet/work/fb78.2.dsh"),
        uid=999,
        gid=991,
        **kw,  # type: ignore[arg-type]
    )


def test_run_args_carry_every_limit_and_only_the_two_mounts() -> None:
    args = _box()._run_args()
    joined = " ".join(args)

    assert "--cpus 2.0" in joined
    assert "--memory 4096m" in joined
    assert "--pids-limit 512" in joined
    assert "--tmpfs /tmp:rw,nosuid,nodev,exec,size=1024m" in joined
    assert "--security-opt no-new-privileges" in joined
    assert "--cap-drop ALL" in joined
    assert "--user 999:991" in joined
    assert "--network fleet-pods" in joined

    mounts = [a for a in args if a.startswith("type=bind")]
    assert mounts == [
        "type=bind,src=/var/lib/fleet/work/fb78.2,dst=/var/lib/fleet/work/fb78.2",
        "type=bind,src=/var/lib/fleet/work/fb78.2.dsh,dst=/var/lib/fleet/work/fb78.2.dsh",
    ]
    # Nothing of fleet's own may be mounted in.
    assert not any("/opt/fleet" in m for m in mounts)


def test_mounts_use_identical_host_and_container_paths() -> None:
    """The trick that means nothing above the runner translates a path."""
    for mount in (m for m in _box()._run_args() if m.startswith("type=bind")):
        _, src, dst = mount.split(",")
        assert src.removeprefix("src=") == dst.removeprefix("dst=")


# ------------------------------------------------------------- PID 1 must reap (#127)


def test_run_args_starts_a_reaping_init_not_sleep() -> None:
    """cornerstone/fleet#127 — the pod's PID 1 must wait() for orphans.

    `sleep infinity` never waits: every child that died after its parent was
    killed (a `git` subprocess still running when a job's process group is
    torn down) reparented to it and stayed a zombie, and 496 of them pinned
    pids.current at the 512 ceiling until every fork in the pod failed with
    EAGAIN. A container's init may do exactly one thing besides stay alive:
    reap.
    """
    from fleet.sandbox import POD_INIT

    args = _box()._run_args()
    # `image` is empty by default now; the tag comes from deploy/pod/VERSION.
    cmd = args[args.index(SandboxConfig(mode="docker").image_tag()) + 1 :]
    assert cmd != ["sleep", "infinity"], "PID 1 must reap; `sleep` never waits"
    assert cmd == ["sh", "-c", POD_INIT], "the runner must start the tested reaping init"


def _children_of(pid: int) -> list[int]:
    """The pids whose parent is `pid`, straight from /proc — no `ps` version to depend on."""
    found: list[int] = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text(encoding="ascii", errors="replace")
        except OSError:
            continue
        # `pid (comm) state ppid ...` — comm may hold spaces and parens, so split on the last `)`.
        fields = stat.rsplit(")", 1)[1].split()
        if len(fields) > 1 and int(fields[1]) == pid:
            found.append(int(entry.name))
    return found


@pytest.mark.skipif(not Path("/proc").exists(), reason="needs /proc (Linux)")
def test_pod_init_reaps_dead_children() -> None:
    """cornerstone/fleet#127 — run the exact command the runner hands to
    `docker run` and check the property that actually cures the pod.

    A dead child must be collected, not left a zombie, and the init must keep
    living so the container stays up. The orphan-reparenting half is the
    kernel's guarantee — a child whose parent dies reparents to the
    namespace's init, measured as `ppid=1` on pod f136.1. What `sleep
    infinity` could not do is the `wait`; that is what is tested here.
    """
    from fleet.sandbox import POD_INIT

    reaper = subprocess.Popen(["sh", "-c", POD_INIT], start_new_session=True, close_fds=True)
    try:
        child = 0
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            children = _children_of(reaper.pid)
            if children:
                child = children[0]
                break
            time.sleep(0.05)
        assert child, "the init loop must fork its sleep child"

        os.kill(child, signal.SIGKILL)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            stat = Path(f"/proc/{child}/stat")
            if not stat.exists():
                break
            state = stat.read_text().rsplit(")", 1)[1].split()[0]
            assert state != "Z", "dead child left a zombie behind — PID 1 is not reaping"
            time.sleep(0.05)
        else:
            pytest.fail(f"child {child} was never reaped")

        assert reaper.poll() is None, "the init must keep the container alive"
    finally:
        # The reaper and every child it forked, in one shot.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(reaper.pid, signal.SIGKILL)


@pytest.mark.skipif(not Path("/proc").exists(), reason="needs /proc (Linux)")
def test_pod_init_honours_docker_stop() -> None:
    """`docker stop` sends one SIGTERM to the container's PID 1.

    Unhandled SIGTERM is ignored by the kernel for PID 1, so an init without
    a trap makes every stop pay the full `stop_timeout_s`. The init must
    answer the signal and take its `sleep` child with it.
    """
    from fleet.sandbox import POD_INIT

    reaper = subprocess.Popen(["sh", "-c", POD_INIT], start_new_session=True, close_fds=True)
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not _children_of(reaper.pid):
            time.sleep(0.05)
        child = _children_of(reaper.pid)[0]

        os.kill(reaper.pid, signal.SIGTERM)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and reaper.poll() is None:
            time.sleep(0.05)
        assert reaper.poll() is not None, "the init must exit on SIGTERM"
        assert not Path(f"/proc/{child}").exists(), "stop left the init's sleep child running"
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(reaper.pid, signal.SIGKILL)


def test_wrap_builds_a_docker_exec_with_a_filtered_environment() -> None:
    box = _box()
    box.id = "abc123"
    cmd, client_env, cwd = box.wrap(
        ["/usr/local/node-22/bin/node", "dsh"],
        cwd=Path("/var/lib/fleet/work/fb78.2"),
        env={"DSH_HOME": "/h", "GITEA_TOKEN": "leak", "FLEET_PG_URL": "leak"},
    )
    assert cmd[:6] == ["docker", "exec", "--user", "999:991", "--workdir", "/var/lib/fleet/work/fb78.2"]
    assert "--env DSH_HOME=/h" in " ".join(cmd)
    assert "leak" not in " ".join(cmd)
    assert cmd[-2:] == ["/usr/local/node-22/bin/node", "dsh"]
    # The docker *client* gets a clean environment so a stray DOCKER_HOST in
    # fleetd's env cannot redirect the exec somewhere else.
    assert set(client_env) <= {"PATH", "HOME"}
    assert cwd == Path("/var/lib/fleet/work/fb78.2")


def test_wrap_before_start_is_an_error_not_a_silent_host_exec() -> None:
    """Failing open here would run the pod's command on the node."""
    with pytest.raises(SandboxError, match="not started"):
        _box().wrap(["true"], cwd=Path("/w"), env={})


# ------------------------------------------------------- visible to an operator


def test_status_rows_carry_the_sandbox_id() -> None:
    """`fleet watch` and `fleet status --json` must say which container a pod is
    in — #51's fourth acceptance criterion. `None` means "on the node", which is
    what `sandbox.mode: none` is, not "unknown"."""
    from fleet.cli import tui

    attempt = {
        "id": "fb78.2",
        "run_id": "fb78",
        "n": 2,
        "state": "running",
        "branch": "fix/issue-34-x",
        "policy": {"tokens": 2_000_000},
        "sandbox": "cafe1234beef",
    }
    doc = {"attempt": attempt, "run": {"issue": 34, "name": "x", "workflow": "bugfix"}, "events": []}
    rendered = "\n".join(tui.detail_screen(doc, 120, 40))
    assert "cafe1234beef" in rendered
    assert "sandbox" in rendered


def test_status_rows_say_when_a_pod_is_unboxed() -> None:
    from fleet.cli import tui

    attempt = {
        "id": "fb78.2",
        "run_id": "fb78",
        "n": 2,
        "state": "running",
        "branch": "fix/issue-34-x",
        "policy": {"tokens": 2_000_000},
        "sandbox": None,
    }
    doc = {"attempt": attempt, "run": {"issue": 34, "name": "x", "workflow": "bugfix"}, "events": []}
    rendered = "\n".join(tui.detail_screen(doc, 120, 40))
    assert "none (on the node)" in rendered


def test_path_and_home_come_from_the_image_not_the_host() -> None:
    """Passing the host's values *overrides* the image's, and both are wrong for
    a pod: the host `HOME=/root` is unwritable by uid 999, and dsh, npm and uv
    all write to `$HOME`. Found by running two pods on CT 100."""
    from fleet.sandbox import ENV_ALLOW

    assert "HOME" not in ENV_ALLOW
    assert "PATH" not in ENV_ALLOW
    passed = filter_env({"HOME": "/root", "PATH": "/usr/bin", "DSH_HOME": "/h"})
    assert passed == {"DSH_HOME": "/h"}


# ------------------------------------------- the credential boundary, end to end


def test_a_sandboxed_pod_is_handed_a_url_and_a_bearer_not_a_database(tmp_path: Path) -> None:
    """#51's core trade: the pod stops holding `FLEET_PG_URL` and the bot token,
    and holds a bearer good for exactly one attempt instead."""
    import yaml as _yaml

    from fleet.sentinel import (
        MCP_HTTP_TRANSPORT,
        MCP_SERVER_NAME,
        McpServer,
        Sentinel,
        Workspace,
    )

    sentinel = Sentinel.__new__(Sentinel)
    sentinel.cfg = Config()
    ws = Workspace(path=tmp_path / "work", branch="fix/x", base="master", dsh_home=tmp_path / "home", continued=False)
    attempt = SimpleNamespace(id="7f3a.1")
    run = SimpleNamespace(repo="cornerstone/corner", issue=34)
    server = McpServer(url="http://172.31.240.1:8401/mcp", token="tok-abc")

    path = Sentinel.write_mcp_patch(sentinel, ws, attempt, run=run, server=server)
    entry = _yaml.safe_load(path.read_text(encoding="utf-8"))[0]["insert"][0]
    config = entry["config"]

    assert config["transport"] == MCP_HTTP_TRANSPORT
    assert config["serverName"] == MCP_SERVER_NAME
    assert config["url"] == "http://172.31.240.1:8401/mcp"
    assert config["headers"] == {"Authorization": "Bearer tok-abc"}
    assert config["failOnStartupError"] is True

    # dsh-mcp-client's config is a *discriminated union*: the two arms accept
    # disjoint keys, and mixing them fails validation outright.
    for stdio_only in ("command", "args", "env", "cwd"):
        assert stdio_only not in config, f"{stdio_only} belongs to the stdio arm only"

    # The whole point: nothing in the file a pod reads is a fleet credential.
    text = path.read_text(encoding="utf-8")
    for secret in ("FLEET_PG_URL", "GITEA_TOKEN", "postgresql://"):
        assert secret not in text


def test_an_unsandboxed_pod_keeps_the_stdio_child(tmp_path: Path) -> None:
    """A server on a bridge the pod cannot reach is worse than one it spawns."""
    import yaml as _yaml

    from fleet.sentinel import MCP_TRANSPORT, Sentinel, Workspace

    sentinel = Sentinel.__new__(Sentinel)
    sentinel.cfg = Config()
    ws = Workspace(path=tmp_path / "work", branch="fix/x", base="master", dsh_home=tmp_path / "home", continued=False)
    path = Sentinel.write_mcp_patch(
        sentinel, ws, SimpleNamespace(id="7f3a.1"), run=SimpleNamespace(repo="r", issue=1), server=None
    )
    config = _yaml.safe_load(path.read_text(encoding="utf-8"))[0]["insert"][0]["config"]
    assert config["transport"] == MCP_TRANSPORT
    assert "command" in config
    assert "url" not in config


def test_the_bridge_gateway_is_derived_from_the_subnet() -> None:
    """The only address a container can use to reach its host. Derived rather
    than a second config key, so the two cannot disagree."""
    from fleet.sentinel import gateway_of

    assert gateway_of("172.31.240.0/24") == "172.31.240.1"
    assert gateway_of("10.42.0.0/16") == "10.42.0.1"


# --------------------------------------------------- the root-shell edge


async def _cmd_ctx(**kw: object):
    from fleet.mcp_tools.context import ToolContext

    return ToolContext(store=None, attempt_id="a.1", workdir=Path("/tmp"), **kw)  # type: ignore[arg-type]


async def test_tests_run_is_refused_when_it_would_land_on_the_node() -> None:
    """`sandbox.require: true` — the single key that closes the root shell.

    With fleet-mcp host-side, `tests.run` executes wherever the *server* is. On
    an unsandboxed attempt that is the fleet node, as the daemon's uid, with an
    agent-chosen command line.
    """
    ctx = await _cmd_ctx(sandbox_container="", sandbox_required=True)
    result = await ctx.run_cmd("echo i-ran-on-the-node")
    assert result.code == 126
    assert "refused" in result.err
    assert "i-ran-on-the-node" not in result.out


async def test_a_command_still_runs_on_the_node_when_require_is_off() -> None:
    """The default stays the pre-#51 behaviour, or every existing deployment breaks."""
    ctx = await _cmd_ctx(sandbox_container="", sandbox_required=False)
    result = await ctx.run_cmd("echo ran")
    assert result.code == 0
    assert "ran" in result.out


async def test_a_sandboxed_command_goes_through_docker_exec() -> None:
    ctx = await _cmd_ctx(sandbox_container="fleet-a.1", sandbox_docker="/bin/echo")
    result = await ctx.run_cmd("pytest -q")
    # Preserve both the image's PATH and failures before the last pipeline stage.
    assert "exec --workdir /tmp fleet-a.1 bash -o pipefail -c pytest -q" in result.out


async def test_git_always_runs_on_the_host() -> None:
    """Git is the governed surface: the fence is evaluated on the index, the
    closes-strip runs before a push, and the Gitea credential is held host-side
    on purpose (#64). Routing it into the pod would move the credential in."""
    ctx = await _cmd_ctx(sandbox_container="fleet-a.1", sandbox_docker="/bin/echo", sandbox_required=True)
    result = await ctx.git("--version")
    assert "git version" in result.out
    assert "exec --workdir" not in result.out


def test_tail_lines_keeps_the_end_not_a_byte_window() -> None:
    from fleet.harness.dsh import tail_lines

    text = "\n".join(f"line {i}" for i in range(100))
    kept = tail_lines(text, lines=3)
    assert kept == "line 97\nline 98\nline 99"
    assert tail_lines("") == ""
    # Bounded even when the lines themselves are enormous.
    assert len(tail_lines("x" * 10_000 + "\ny", lines=5, max_chars=200)) <= 200


async def test_a_pod_that_dies_silently_still_reports_what_the_container_said(monkeypatch) -> None:
    """The whole point of #77: `dsh rc=1` must carry something.

    A pod that dies during plugin boot prints inside the container; nothing
    reaches the pipe `docker exec` hands back. On 2026-09-04 that produced 379
    harness failures in half an hour, every one recorded as `dsh rc=1` with an
    empty payload, and three sessions guessing at the cause.
    """
    from fleet.harness.dsh import DshHarness

    harness = DshHarness()
    box = _box()
    box.id = "3de253c89239"

    async def fake_logs(lines: int = 40) -> str:
        return "dsh: plugin tree failed to load: ECONNREFUSED 172.31.240.1:8671"

    monkeypatch.setattr(box, "logs", fake_logs)

    # Empty pipe + non-zero exit -> go and ask the pod.
    assert "ECONNREFUSED" in await harness._tail("", box, 1)
    # A pipe that said something is believed, and the pod is not disturbed.
    assert await harness._tail("real output", box, 1) == "real output"
    # A clean exit never pays for a docker call.
    assert await harness._tail("", box, 0) == ""


# ------------------------------------------- what killed every sandboxed pod


def test_http_server_allows_the_bridge_gateway_host() -> None:
    """The MCP SDK's DNS-rebinding protection defaults `allowed_hosts` to
    loopback, so a pod reaching us on the docker bridge gateway got

        StreamableHTTPError: Error POSTing to endpoint: Invalid Host header
        code: 421

    on every request. `failOnStartupError: true` then killed dsh and the
    sentinel saw a bare `dsh rc=1` — 284 harness failures in fifteen minutes on
    CT 100 with no usable error anywhere. The protection stays on; it just has
    to include the address we deliberately bind to.
    """
    import inspect

    from fleet import mcp_server

    src = inspect.getsource(mcp_server.serve_http)
    assert "TransportSecuritySettings" in src
    assert "allowed_hosts" in src
    assert "enable_dns_rebinding_protection=True" in src, "protection must stay on"


def test_host_side_git_declares_safe_directory() -> None:
    """A sandboxed workspace is owned by the pod's uid; host-side git runs as
    root and refuses it with `fatal: detected dubious ownership`, which broke
    git.status, git.commit and the pre-push closes-strip together."""
    from fleet.sentinel import SAFE_DIRECTORY_ARGS

    assert SAFE_DIRECTORY_ARGS == ("-c", "safe.directory=*")


async def test_tool_context_git_passes_safe_directory() -> None:
    ctx = await _cmd_ctx(sandbox_container="", sandbox_required=False)
    result = await ctx.git("--version")
    assert "git version" in result.out, result.err


def test_pod_commands_do_not_run_in_a_login_shell() -> None:
    """A login shell sources /etc/profile, which overwrites the image's PATH:

        $ docker run --rm fleet-pod:1 sh -lc 'echo $PATH'
        /usr/local/bin:/usr/bin:/bin:/usr/local/games:/usr/games

    losing /usr/local/node-22/bin, /usr/sbin and /sbin — so a pod reports
    `command not found` for a binary the image put there on purpose. Same rule
    as ENV_ALLOW omitting PATH: the image is the authority.
    """
    import inspect

    from fleet.mcp_tools.context import ToolContext

    src = inspect.getsource(ToolContext.run_cmd)
    assert '"bash", "-o", "pipefail", "-c", cmd' in src
    assert '"-lc"' not in src


def test_the_image_carries_a_baseline_test_toolchain() -> None:
    """A repo does not always bring its own interpreter: bugfix-testbed runs a
    bare `python3 -m pytest`, which cost a complete attempt when it was absent."""
    dockerfile = (POD_DIR / "Dockerfile.toolchain").read_text(encoding="utf-8")
    for tool in ("python3-pytest", "python3", "uv", "node-22"):
        assert tool in dockerfile, f"pod image should provide {tool}"


def test_the_image_ships_python_312_as_the_uv_default() -> None:
    """uv's default interpreter must be the 3.12 CI runs, not the base image's 3.13.

    The trixie base's python3 is 3.13, and with no other choice uv builds a
    3.13 venv for every project whose `requires-python` accepts it. CI runs
    the suite on 3.12 (python3.12-bookworm), and a project's dev extras may
    carry cp312-only wheels — fleet's own pgserver does — so `uv sync
    --extra dev` cannot resolve, and `uv run pytest` falls back to an ad-hoc
    tool env without the project: ModuleNotFoundError in conftest
    (cornerstone/fleet#238). The fix is a managed CPython 3.12 plus a system
    uv config. The preference must be `only-managed`, not the default
    `managed`: with both a managed 3.12 and a system 3.13 visible, a plain
    preference still builds the 3.13 venv — only `only-managed` makes 3.12
    the default. A repo that names its own interpreter is unaffected, because
    project config and `.python-version` beat the system file.
    """
    lines = (POD_DIR / "Dockerfile.toolchain").read_text(encoding="utf-8").splitlines()
    instructions = "\n".join(ln for ln in lines if not ln.lstrip().startswith("#"))
    assert "uv python install 3.12" in instructions, "image must carry a managed CPython 3.12"
    # A system prefix, not ~root: the pod runs as `agent`, and a root-home
    # install would be unreadable by the uid it serves (same rule as browsers).
    assert "UV_PYTHON_INSTALL_DIR" in instructions
    assert "/etc/uv/uv.toml" in instructions
    assert "python-preference" in instructions and "only-managed" in instructions


def test_pod_version_bumped_for_the_python_312_layer() -> None:
    """fleet-pod:3 is the last image without a managed 3.12; the fix ships as v4.

    A Dockerfile change without a VERSION bump merges green and does nothing
    until somebody re-runs the build — the same shape as the unit file that
    sat in master with every pod still dying, and the pod image the deploy
    never rebuilt.
    """
    version = (POD_DIR / "VERSION").read_text(encoding="utf-8").strip()
    assert int(version) >= 4, f"the python-3.12 layer requires fleet-pod:4+, got {version}"


def test_managed_python_install_directory_belongs_to_the_agent() -> None:
    """Pinned interpreters beyond 3.12 must remain installable by a pod (#238)."""
    dockerfile = (POD_DIR / "Dockerfile.toolchain").read_text(encoding="utf-8")
    layer = dockerfile.split("ENV UV_PYTHON_INSTALL_DIR=", 1)[1].split("\n# git refuses", 1)[0]
    assert 'chown -R "${AGENT_UID}:${AGENT_GID}" "$UV_PYTHON_INSTALL_DIR"' in layer, (
        "root's managed Python install (including locks) must be handed to the agent"
    )
    assert int((POD_DIR / "VERSION").read_text()) >= 5, "ownership fix requires a new image tag"


def test_build_script_checks_the_uv_default_with_a_prefix_match() -> None:
    """The build script's 3.12 check must pass on a *correct* image (#238).

    `python -V` writes the version to stderr, and `case` patterns are
    full-match globs: a `2>/dev/null` capture or a full-match "Python 3.12."
    pattern both read "none" on an image that does ship 3.12, and die the
    fleet-pod:4 deploy. Caught by running the new layer's exact commands
    in-pod, where the check reported "default interpreter is none".
    """
    script = (POD_DIR / "build-pod-image.sh").read_text(encoding="utf-8")
    assert "uv run --no-project python -V' 2>&1" in script, (
        "the default-interpreter check must capture stderr (python -V writes there)"
    )
    assert '"Python 3.12."*' in script, (
        "the default-interpreter check must prefix-match Python 3.12.<micro>, not full-match"
    )


# ------------------------------------------ keeping the evidence of a failure


class _FakeDocker:
    """Records docker argv so retention can be tested without a daemon."""

    def __init__(self, exited: list[str] | None = None) -> None:
        self.calls: list[list[str]] = []
        self.exited = exited or []

    async def run(self, *cmd: str, check: bool = True, timeout_s: float = 120.0) -> str:
        self.calls.append(list(cmd))
        if "ps" in cmd:
            return "\n".join(self.exited)
        return "deadbeefcafe"

    def argv(self, verb: str) -> list[list[str]]:
        return [c for c in self.calls if len(c) > 1 and c[1] == verb]


def _docker_box(monkeypatch, exited: list[str] | None = None) -> tuple[DockerSandbox, _FakeDocker]:
    from fleet import sandbox as sb

    fake = _FakeDocker(exited)
    monkeypatch.setattr(sb, "_run", fake.run)
    box = _box()
    box.id = "deadbeefcafe"
    return box, fake


async def test_a_clean_pod_is_removed(monkeypatch) -> None:
    box, fake = _docker_box(monkeypatch)
    await box.stop(failed=False)
    assert fake.argv("rm"), "a clean pod should not linger"


async def test_a_failed_pod_is_stopped_but_kept(monkeypatch) -> None:
    """The container is the only place a boot failure's reason exists.

    A pod that dies during plugin boot prints to the container and nothing
    reaches the harness pipe — which is how `421 Invalid Host header` stayed
    invisible through 284 failures and `127` through another 57.
    """
    box, fake = _docker_box(monkeypatch)
    await box.stop(failed=True)
    assert fake.argv("stop"), "a kept pod must still be stopped, not left running"
    assert not any(c[-1] == box.container for c in fake.argv("rm")), "the failed pod was removed"


async def test_kept_pods_are_capped(monkeypatch) -> None:
    """Unbounded retention would fill the node — which is why removing them
    looked reasonable in the first place."""
    older = [f"fleet-old{i}.1" for i in range(6)]
    box, fake = _docker_box(monkeypatch, exited=older)
    box.cfg = box.cfg.model_copy(update={"keep_failed": 2})
    await box.stop(failed=True)
    removed = [c[-1] for c in fake.argv("rm")]
    assert removed == older[2:], "should keep the newest 2 and drop the rest"


async def test_keep_failed_zero_removes_everything(monkeypatch) -> None:
    box, fake = _docker_box(monkeypatch)
    box.cfg = box.cfg.model_copy(update={"keep_failed": 0})
    await box.stop(failed=True)
    assert any(c[-1] == box.container for c in fake.argv("rm"))


def test_the_image_tag_comes_from_the_repo_not_from_a_hand_edit(tmp_path) -> None:
    """A Dockerfile change must reach the box by being merged, and nothing else.

    Naming the tag in config.yaml makes a VERSION bump a two-place change, and
    the second place is an untracked file on the CT that no PR can touch. That
    is the same shape as the unit file which merged green and did nothing for
    hours, and as the pod image the deploy never rebuilt. So an unset `image`
    derives the tag from the deployed tree's VERSION — the tag the daemon asks
    Docker for and the tag the deploy just built are then the same string by
    construction rather than by somebody remembering.
    """
    from fleet.config import SandboxConfig

    (tmp_path / "deploy" / "pod").mkdir(parents=True)
    (tmp_path / "deploy" / "pod" / "VERSION").write_text("7\n")

    assert SandboxConfig().image_tag(root=tmp_path) == "fleet-pod:7"
    # An explicit value still wins, for pinning a pod to an older image.
    assert SandboxConfig(image="fleet-pod:2").image_tag(root=tmp_path) == "fleet-pod:2"
    # A tree with no VERSION must not produce `fleet-pod:` and a confusing
    # docker error; it falls back to a tag that at least names the problem.
    assert SandboxConfig().image_tag(root=tmp_path / "nowhere") == "fleet-pod:1"


def test_readonly_agent_workspace_has_kernel_readonly_bind_and_writable_home():
    box = _box(read_only=True)
    mounts = [arg for arg in box._run_args() if arg.startswith("type=bind")]
    assert mounts[0].endswith(",readonly")
    assert not mounts[1].endswith(",readonly")
    assert "--cap-drop" in box._run_args() and "ALL" in box._run_args()


@pytest.mark.parametrize(
    "source,destination",
    [
        ("/var/lib/fleet/work/fb78.2", "/alias"),
        ("/var/lib/fleet/work", "/alias"),
        ("/unrelated", "/var/lib/fleet/work/fb78.2/src"),
    ],
)
def test_readonly_mount_cannot_be_bypassed_by_writable_alias(source, destination):
    with pytest.raises(SandboxError, match="bypass"):
        _box(read_only=True, extra_mounts=[(Path(source), Path(destination), "rw")])


def test_readonly_agent_cannot_fall_back_to_an_unsandboxed_host():
    from fleet.sandbox import build

    with pytest.raises(SandboxError, match="enabled container"):
        build(SandboxConfig(), attempt_id="a.1", workspace=Path("/w"), dsh_home=Path("/h"), read_only=True)


async def test_readonly_context_cannot_execute_tests_on_host_even_if_require_flag_missing(tmp_path):
    ctx = await _cmd_ctx(readonly_workspace=True)
    target = tmp_path / "escaped"
    result = await ctx.run_cmd(f"touch '{target}'")
    assert result.code == 126
    assert not target.exists()


async def test_review_tests_use_disposable_copy_and_allow_build_products(tmp_path):
    """Exercise the actual copy/test script, including failure and quoting.

    The command transport alone is replaced with local execution; immutable
    mount enforcement is covered by the container configuration tests.
    """
    from fleet.mcp_tools.context import ToolContext
    from fleet.mcp_tools.exec_ops import _run_readonly_tests

    source = tmp_path / "review ' quoted"
    source.mkdir()
    (source / "code.py").write_text("ORIGINAL = True\n")
    ctx = ToolContext(
        store=None, attempt_id="a.1", workdir=source, sandbox_container="container", readonly_workspace=True
    )

    async def local_transport(cmd, **kwargs):
        # Identical shell program, with only Docker transport replaced.
        return await ctx._run_on_host(cmd, where=str(source), limit=kwargs.get("timeout_s", 30))

    ctx.run_cmd = local_transport
    result = await _run_readonly_tests(ctx, "pwd; mkdir cache; echo changed > code.py; cat code.py", "branch", 30)
    assert result.ok, result.text
    location, changed = result.out.strip().splitlines()
    # The pod's /tmp is a 1 GB tmpfs: a real npm install exhausted it before
    # any assertions ran. Use the container's disk layer, still disposable.
    assert Path(location).parent.parent.resolve() == Path("/var/tmp").resolve()
    assert changed == "changed"
    assert (source / "code.py").read_text() == "ORIGINAL = True\n"
    assert not (source / "cache").exists()
    failed = await _run_readonly_tests(ctx, "exit 7", "branch", 30)
    assert failed.code == 7
