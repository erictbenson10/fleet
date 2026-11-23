"""The critic's command execution goes through an exec-only pod (#88).

`sandbox.require: true` gates the first real merges, and the critic is the one
harness that is unsandboxed **by design**: the claude loop holds the real
Anthropic credential, which must stay host-side. Its only action that executes
arbitrary commands is `tests.run` / `build.run` through fleet-mcp, so those
must cross into a throwaway container over the read-only `.review` workspace —
the same isolation the author gets — with the credential never entering it,
and with the container gone when the attempt ends.
"""

from __future__ import annotations

import asyncio
import json
import stat
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from wp2_support import make_config, make_origin, make_reconcile, seed_model, seed_route

from fleet.config import ClaudeCodeConfig, SandboxConfig
from fleet.gitea import FakeGitea
from fleet.harness.claude_code import ClaudeCodeHarness
from fleet.harness.fake import FakeHarness
from fleet.model import Limits, ModelRef, State, Tier, Verdict
from fleet.sandbox import DockerSandbox
from fleet.sentinel import Sentinel
from fleet.workflow import PodSpec

CRITIC_SUMMARY = "Inspected the diff and the new test.\n\nVERDICT: approved"
#: One stream-json `result` line: enough for `parse_stream` to read a verdict.
RESULT_LINE = json.dumps(
    {
        "type": "result",
        "result": CRITIC_SUMMARY,
        "is_error": False,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }
)


# ------------------------------------------------------- the sentinel boundary


async def test_critic_gets_an_exec_only_pod_and_leaves_nothing_behind(store, tmp_path, monkeypatch):
    """With `sandbox.require: true`, the read-only unsandboxed critic is boxed
    for the duration of its command execution, and the box is torn down with
    the attempt."""
    make_origin(tmp_path)
    cfg = make_config(
        tmp_path,
        sandbox={"mode": "docker", "require": True},
        harness={"ic": "fake", "review": "claude-code"},
        review_routing={"local_first": False},
    )
    await seed_model(store)
    await seed_model(store, "test-review", tier=Tier.REVIEW)
    await seed_route(store)
    run = await store.create_run("cornerstone/bugfix-testbed", 1, "bugfix")
    attempt = await store.create_attempt(run.id, state=State.REVIEW, branch="master", harness="claude-code")

    started: list[DockerSandbox] = []
    stopped: list[tuple[DockerSandbox, bool]] = []

    async def start(box: DockerSandbox) -> None:
        started.append(box)
        box.id = "exec-pod"

    async def stop(box: DockerSandbox, *, failed: bool = False) -> None:
        stopped.append((box, failed))
        box.id = ""

    monkeypatch.setattr(DockerSandbox, "start", start)
    monkeypatch.setattr(DockerSandbox, "handover", AsyncMock())
    monkeypatch.setattr(DockerSandbox, "stop", stop)

    mcp_sandbox_seen = []

    async def mcp_server_spy(self, attempt, ws, run, sandbox):
        mcp_sandbox_seen.append(sandbox)
        # The exec-only pod must never get a host-side http tool server: the
        # critic's transport is the stdio bridge its own harness spawns.
        assert getattr(sandbox, "exec_only", False)
        return None

    monkeypatch.setattr(Sentinel, "start_mcp_server", mcp_server_spy)

    class Critic(FakeHarness):
        async def run(self, *, mcp_env=None, **kwargs):
            self.got_sandbox = kwargs["sandbox"]
            self.got_mcp_env = dict(mcp_env or {})
            policy = await store.get_policy(attempt.id)
            # Now that tests.run runs in the exec-only pod, it is back in the
            # critic's read-only policy — the exclusion only guarded the
            # host-shell edge that the pod removes.
            assert "tests.run" in policy.tools
            assert "build.run" in policy.tools, "a sandboxed critic must be able to repair build evidence"
            assert "git.commit" not in policy.tools
            return await super().run(**kwargs)

    made: dict = {}

    def critic(attempt, pod):
        assert pod.harness == "claude-code"
        instance = Critic([("exit", "done", CRITIC_SUMMARY)])
        made["critic"] = instance
        return instance

    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, critic_factory=critic)
    monkeypatch.setattr(loop, "_require_ci_green", AsyncMock(return_value=(True, "")))
    monkeypatch.setattr(loop, "_prepare_review_evidence", AsyncMock(return_value=(True, "")))

    pod = PodSpec(model="test-review", harness="claude-code", read_only=True)
    model = await seed_model(store, "test-review", tier=Tier.REVIEW)
    outcome = await loop._run_critic_pod(run, attempt, SimpleNamespace(), pod, model, "claude-code", None)
    assert not outcome.interrupted
    assert outcome.verdict is Verdict.APPROVED, outcome.reasons

    # One exec-only pod, over the read-only `.review` workspace, named so it
    # cannot collide with (or clobber) the author's kept pod.
    assert len(started) == 1
    box = started[0]
    assert box.exec_only is True
    assert box.read_only is True
    assert box.container == f"fleet-{attempt.id}.review"
    args = box._run_args()
    assert f"type=bind,src={box.workspace},dst={box.workspace},readonly" in args
    # The pod is created without any host environment variable: the Anthropic
    # credential (and every other secret in fleetd's env) cannot be in it.
    assert "--env" not in args
    # The harness received the pod so its tool server can route into it.
    assert mcp_sandbox_seen and mcp_sandbox_seen[-1] is box
    # …and the per-attempt identity, so the stdio tool server it spawns serves
    # this attempt instead of an empty one.
    mcp_env = made["critic"].got_mcp_env
    assert mcp_env["FLEET_ATTEMPT_ID"] == attempt.id
    assert mcp_env["FLEET_WORKDIR"].endswith(".review")
    assert mcp_env["FLEET_BRANCH"] == "master"
    assert mcp_env["FLEET_BASE"] == "master"
    # A clean ending removes the container rather than keeping it.
    assert stopped == [(box, False)]


async def test_an_exec_only_pod_is_never_kept_even_when_failed(monkeypatch, tmp_path):
    """A failed critic attempt still leaves no container behind.

    `keep_failed` keeps a dead pod so `docker logs` can show why it died — but
    an exec-only pod never held a harness process. Its only content was command
    output, and the tool that ran it already captured that into artifacts, so
    there is nothing the host does not have.
    """
    import fleet.sandbox as sb

    calls: list[list[str]] = []

    async def fake_run(*cmd: str, check: bool = True, timeout_s: float = 120.0) -> str:
        calls.append(list(cmd))
        return "deadbeefcafe" if cmd and cmd[0] == "run" else ""

    monkeypatch.setattr(sb, "_run", fake_run)
    box = DockerSandbox(
        SandboxConfig(mode="docker", keep_failed=1),
        attempt_id="a.1.review",
        workspace=tmp_path / "w",
        dsh_home=tmp_path / "w.dsh",
        read_only=True,
        exec_only=True,
    )
    box.id = "deadbeefcafe"
    await box.stop(failed=True)
    assert calls, "stop must talk to docker"
    assert calls[0][1] == "stop", "a kept-for-inspection pod is stopped anyway; so is this one"
    assert any(c[1] == "rm" and c[-1] == box.container for c in calls), "the failed exec-only pod was kept"


async def test_exec_only_pod_gets_no_host_http_server(store, tmp_path):
    """`start_mcp_server` is for a pod the agent lives in; an exec-only pod is
    only a place to run commands."""
    cfg = make_config(tmp_path, sandbox={"mode": "docker", "require": True})
    sentinel = Sentinel(store, cfg)
    box = DockerSandbox(
        cfg.sandbox,
        attempt_id="a.1.review",
        workspace=tmp_path / "w",
        dsh_home=tmp_path / "w.dsh",
        read_only=True,
        exec_only=True,
    )
    box.id = "some-id"
    result = await sentinel.start_mcp_server(SimpleNamespace(id="a.1"), SimpleNamespace(path=tmp_path / "w"), None, box)
    assert result is None


# ------------------------------------------------------------ the harness side


async def test_claude_mcp_config_carries_the_exec_only_pod_not_the_credential(tmp_path, monkeypatch):
    """The stdio tool server the critic's claude spawns must be told the
    container, and must never carry the Anthropic credential into it."""
    ws = tmp_path / "ws"
    ws.mkdir()
    home = tmp_path / "home"
    box = DockerSandbox(
        SandboxConfig(mode="docker"),
        attempt_id="a.1.review",
        workspace=ws,
        dsh_home=home,
        read_only=True,
        exec_only=True,
    )
    box.id = "some-id"

    result_line = RESULT_LINE
    captured: dict = {}

    async def fake_exec(*args: object, **kwargs: object):
        captured["cmd"] = list(args)
        captured["env"] = dict(kwargs.get("env") or {})
        reader = asyncio.StreamReader()
        reader.feed_data((result_line + "\n").encode())
        reader.feed_eof()
        return SimpleNamespace(stdout=reader, returncode=0, wait=AsyncMock(return_value=0), kill=lambda: None)

    monkeypatch.setattr("fleet.harness.claude_code.asyncio.create_subprocess_exec", fake_exec)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test-credential")

    harness = ClaudeCodeHarness(ClaudeCodeConfig(), stall_s=5)
    model = ModelRef(name="critic@a", group_name="critic", endpoint="https://api.anthropic.com/v1")
    pod_env = {
        "FLEET_ATTEMPT_ID": "a.1",
        "FLEET_WORKDIR": str(ws),
        "FLEET_PG_URL": "postgresql://fleet@localhost:5432/fleet",
        "FLEET_BRANCH": "fix/issue-1-x",
        "FLEET_BASE": "master",
        "FLEET_REPO": "cornerstone/bugfix-testbed",
        "FLEET_ISSUE": "1",
        "FLEET_GITEA_URL": "https://gitea.test",
        "FLEET_FENCES": ".env*,fleet/",
        "GITEA_TOKEN": "ghp-author-bot",
    }
    await harness.run(
        workdir=ws,
        task_path=ws / "CONTEXT.md",
        dsh_home=home,
        model=model,
        mcp_cmd=["fleet-mcp"],
        limits=Limits(),
        on_heartbeat=AsyncMock(),
        sandbox=box,
        mcp_env=pod_env,
    )

    # The claude process itself keeps the credential on the host — and does
    # not need the attempt identity, which belongs to the tool server.
    assert captured["env"].get("ANTHROPIC_API_KEY") == "sk-ant-test-credential"
    assert "FLEET_ATTEMPT_ID" not in captured["env"]
    mcp = json.loads((home / "mcp.json").read_text(encoding="utf-8"))
    env = mcp["mcpServers"]["fleet"]["env"]
    # The per-attempt identity, so the server serves this attempt's context.
    assert env["FLEET_ATTEMPT_ID"] == "a.1"
    assert env["FLEET_WORKDIR"] == str(ws)
    assert env["FLEET_BRANCH"] == "fix/issue-1-x"
    assert env["FLEET_BASE"] == "master"
    assert env["FLEET_REPO"] == "cornerstone/bugfix-testbed"
    assert env["FLEET_GITEA_URL"] == "https://gitea.test"
    assert env["FLEET_FENCES"] == ".env*,fleet/"
    assert env["GITEA_TOKEN"] == "ghp-author-bot"
    # And the exec-only pod, so `tests.run` crosses into it.
    assert env["FLEET_SANDBOX_CONTAINER"] == box.container
    assert env["FLEET_SANDBOX_DOCKER"] == box.cfg.docker_bin
    assert env["FLEET_SANDBOX_IMAGE"] == box.cfg.evidence_image()
    assert env["FLEET_READ_ONLY_WORKSPACE"] == "1"
    # The credential must not reach the tool server's environment either.
    assert "ANTHROPIC_API_KEY" not in env


async def test_claude_mcp_config_without_a_pod_carries_no_container(tmp_path, monkeypatch):
    """No pod (sandbox mode none) means no container claim in the mcp env."""
    ws = tmp_path / "ws"
    ws.mkdir()
    home = tmp_path / "home"
    result_line = RESULT_LINE

    async def fake_exec(*args: object, **kwargs: object):
        reader = asyncio.StreamReader()
        reader.feed_data((result_line + "\n").encode())
        reader.feed_eof()
        return SimpleNamespace(stdout=reader, returncode=0, wait=AsyncMock(return_value=0), kill=lambda: None)

    monkeypatch.setattr("fleet.harness.claude_code.asyncio.create_subprocess_exec", fake_exec)
    harness = ClaudeCodeHarness(ClaudeCodeConfig(), stall_s=5)
    model = ModelRef(name="critic@a", group_name="critic", endpoint="https://api.anthropic.com/v1")
    await harness.run(
        workdir=ws,
        task_path=ws / "CONTEXT.md",
        dsh_home=home,
        model=model,
        mcp_cmd=["fleet-mcp"],
        limits=Limits(),
        on_heartbeat=AsyncMock(),
        sandbox=None,
    )
    mcp = json.loads((home / "mcp.json").read_text(encoding="utf-8"))
    env = mcp["mcpServers"]["fleet"]["env"]
    assert env.get("FLEET_SANDBOX_CONTAINER", "") == ""
    assert "FLEET_READ_ONLY_WORKSPACE" not in env


# -------------------------------------------------------- the tool-surface side


def _fake_docker(tmp_path: Path) -> Path:
    """A stand-in for `docker` that emulates the two calls the surface makes:
    `run` (print an id) and `exec` (run the command), logging every argv."""
    script = tmp_path / "docker"
    script.write_text(
        "#!/bin/sh\n"
        'LOG="${FAKE_DOCKER_LOG:?}"\n'
        'case "$1" in\n'
        "  run)\n"
        '    printf \'%s\\n\' "run $*" >> "$LOG"\n'
        '    echo "fake-container-id"\n'
        "    ;;\n"
        "  exec)\n"
        '    shift\n'
        '    workdir=""\n'
        '    while [ $# -gt 0 ]; do\n'
        '      case "$1" in\n'
        '        --workdir) workdir="$2"; shift 2 ;;\n'
        "        --user) shift 2 ;;\n"
        "        -*) shift ;;\n"
        "        *) break ;;\n"
        "      esac\n"
        "    done\n"
        '    container="$1"; shift\n'
        '    printf \'%s\\n\' "exec container=$container workdir=$workdir $*" >> "$LOG"\n'
        '    cd "$workdir" && exec "$@"\n'
        "    ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


async def _critic_ctx(store, tmp_path: Path, attempt_id: str, workdir: Path, docker: Path):
    from fleet.mcp_tools import HANDLERS
    from fleet.mcp_tools.context import ToolContext

    env = {
        "FLEET_ATTEMPT_ID": attempt_id,
        "FLEET_WORKDIR": str(workdir),
        "FLEET_BRANCH": "fix/issue-1-x",
        "FLEET_BASE": "master",
        "FLEET_REPO": "cornerstone/bugfix-testbed",
        "FLEET_ISSUE": "1",
        "FLEET_SANDBOX_CONTAINER": "fake-container-id",
        "FLEET_SANDBOX_DOCKER": str(docker),
        "FLEET_SANDBOX_IMAGE": "fleet-pod:1",
        "FLEET_READ_ONLY_WORKSPACE": "1",
        # The key that gates the merges: with the exec-only pod present, a
        # required sandbox is satisfied, so the command runs — not refused.
        "FLEET_SANDBOX_REQUIRE": "1",
        "FLEET_FENCES": "",
    }
    return ToolContext.from_env(store, env=env, handlers=HANDLERS)


async def test_critic_tests_run_executes_in_the_pod_and_records_evidence(store, tmp_path, monkeypatch):
    """`sandbox.require: true` with the exec-only pod: `tests.run` is neither
    refused (code=126) nor run on the node — it executes in the container and
    the red base + green branch records `tests-red-green`."""
    origin = make_origin(tmp_path)
    workdir = tmp_path / "work"
    run, attempt = await _seed_review_attempt(store)

    import subprocess

    subprocess.run(
        ["git", "clone", str(origin), str(workdir)], check=True, capture_output=True
    )
    # CI runs the suite as an unprivileged user with no git identity (the pod's
    # daemon user has one); the commit below must not depend on the runner's
    # global config, so the clone carries its own — like every other test that
    # commits (make_origin, test_crews, …).
    subprocess.run(
        ["git", "config", "user.email", "critic@fleet.test"], cwd=workdir, check=True, capture_output=True
    )
    subprocess.run(
        ["git", "config", "user.name", "critic"], cwd=workdir, check=True, capture_output=True
    )
    (workdir / "proof.txt").write_text("the fix\n", encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=workdir, check=True, capture_output=True)
    subprocess.run(
        ["git", "commit", "-m", "add proof"], cwd=workdir, check=True, capture_output=True
    )

    docker = _fake_docker(tmp_path)
    monkeypatch.setenv("FAKE_DOCKER_LOG", str(tmp_path / "docker.log"))
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test-credential")

    ctx = await _critic_ctx(store, tmp_path, attempt.id, workdir, docker)

    cmd = "test -f proof.txt"
    base = await ctx.call("tests.run", {"cmd": cmd, "against": "base"})
    assert base["ok"] is True  # the tool ran; the *test* failed, which is the point
    assert base["passed"] is False
    assert base["evidence"] is None

    branch = await ctx.call("tests.run", {"cmd": cmd, "against": "branch"})
    assert branch["ok"] is True
    assert branch["passed"] is True
    assert branch["evidence"] == "tests-red-green"
    assert branch["execution_scope"] == "isolated read-only review test copy"

    # Both runs crossed into the container: the fake docker saw the execs.
    log = (tmp_path / "docker.log").read_text(encoding="utf-8")
    assert log.count("exec container=fake-container-id") == 2
    assert "--env" not in log  # no host env — credential included — crossed
    # And the pair recorded real evidence bound to this attempt.
    from fleet.model import EventKind

    evidence = [e for e in await store.list_events(attempt.id, kind=EventKind.EVIDENCE, limit=100)
                if e.payload.get("type") == "tests-red-green"]
    assert len(evidence) == 1
    assert evidence[0].payload["ok"] is True
    assert evidence[0].payload["provenance"]["clean"] is True


async def _seed_review_attempt(store, tmp_path: Path | None = None):
    run = await store.create_run("cornerstone/bugfix-testbed", 1, "bugfix")
    attempt = await store.create_attempt(run.id, state=State.REVIEW, branch="master", harness="claude-code")
    return run, attempt


async def test_critic_tests_run_without_a_pod_still_refuses_on_the_node(store, tmp_path):
    """The refusal stays for what it was built for: an attempt that has no pod
    at all must not become a shell on the node."""
    from fleet.mcp_tools.context import ToolContext

    run, attempt = await _seed_review_attempt(store)
    workdir = tmp_path / "node-work"
    workdir.mkdir()
    env = {
        "FLEET_ATTEMPT_ID": attempt.id,
        "FLEET_WORKDIR": str(workdir),
        "FLEET_SANDBOX_REQUIRE": "1",
        "FLEET_FENCES": "",
    }
    ctx = ToolContext.from_env(store, env=env)
    result = await ctx.run_cmd("echo i-ran-on-the-node")
    assert result.code == 126
    assert "refused" in result.err
    assert "i-ran-on-the-node" not in result.out
