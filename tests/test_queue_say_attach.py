"""Hand-queued runs, talking to a running pod, and attachable (tmux) pods.

Three things a human needs that the label scan does not give them: `fleet run`
to queue a specific issue now, `fleet say` to steer a pod that is already
running, and `fleet attach` to sit in an interactive pod's terminal. The rules
worth pinning are the ones that are easy to get quietly wrong — a message
delivered twice, an override that admission ignores, an interactive pod booted
on the profile that exits after one task.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp.test_utils import TestClient, TestServer
from wp2_support import REPO, make_attempt, make_config, seed_model

from fleet.api import build_app
from fleet.config import ClaudeCodeConfig, Config, DshConfig
from fleet.gitea import FakeGitea
from fleet.harness import tmux
from fleet.harness.claude_code import ClaudeCodeHarness, mcp_config, parse_stream
from fleet.harness.dsh import DSH_PROFILE, DshHarness
from fleet.mcp_tools import HANDLERS, ToolContext
from fleet.model import EventKind, ModelRef, Policy, State, Tier
from fleet.queue import QueueError, parse_target, queue_run
from fleet.reconcile import Reconcile
from fleet.store import Store
from fleet.workflow import PodSpec

TOKEN = "test-admin-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


def make_loop(store: Store, cfg: Config) -> Reconcile:
    """A loop with its *real* factories — these tests are about what they build."""
    return Reconcile(store, cfg, gitea=FakeGitea(), node=cfg.node.name, retry_backoff=0)


# ------------------------------------------------------------------- queueing


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("cornerstone/corner#1420", ("cornerstone/corner", 1420)),
        ("  cornerstone/corner#7  ", ("cornerstone/corner", 7)),
        ("cornerstone/corner/1420", ("cornerstone/corner", 1420)),
    ],
)
def test_parse_target(text: str, expected: tuple[str, int]) -> None:
    assert parse_target(text) == expected


@pytest.mark.parametrize("bad", ["1420", "corner#1420", "cornerstone/corner#", "cornerstone/corner#abc", ""])
def test_parse_target_rejects_anything_ambiguous(bad: str) -> None:
    with pytest.raises(QueueError):
        parse_target(bad)


async def test_queue_run_opens_route_run_and_a_queued_attempt(store: Store) -> None:
    result = await queue_run(store, repo=REPO, issue=41, title="Dead package report button", by="operator")

    run = await store.get_run(result["run"])
    assert run is not None and run.repo == REPO and run.issue == 41
    assert run.name == "dead-package-report-button"
    assert run.overrides == {"by": "operator"}

    route = await store.get_route(REPO, 41)
    assert route is not None and route.owner == "agent" and route.decided_by == "human:operator"

    attempt = await store.get_attempt(result["attempt"])
    assert attempt is not None
    # Queued, not running: admission still owns starting a pod, so a hand-queued
    # run obeys every budget and seat rule an automatic one does.
    assert attempt.state is State.QUEUED
    assert attempt.branch == f"fix/issue-41-{run.name}"


async def test_queue_run_records_overrides_and_marks_the_attempt_interactive(store: Store) -> None:
    result = await queue_run(
        store, repo=REPO, issue=42, harness="claude-code", model="opus", interactive=True, by="operator"
    )
    run = await store.get_run(result["run"])
    attempt = await store.get_attempt(result["attempt"])
    assert run is not None and attempt is not None
    assert run.overrides == {"by": "operator", "harness": "claude-code", "model": "opus", "interactive": True}
    assert attempt.harness == "claude-code"
    assert attempt.policy.interactive is True


async def test_queue_run_refuses_a_second_run_for_one_issue(store: Store) -> None:
    await queue_run(store, repo=REPO, issue=43)
    with pytest.raises(QueueError):
        await queue_run(store, repo=REPO, issue=43)


async def test_a_hand_queued_run_carries_the_fix_stage_tool_allowlist(store: Store, tmp_path: Path) -> None:
    """The second creation path (`Reconcile.queue_run`) copies the allowlist too.

    Same bug as the label scan, same fix: an attempt created by `fleet run` or
    `POST /api/runs` must carry the workflow's fix-stage `pod.tools` as its
    policy, not an empty list the dispatcher reads as "allow all" (#97).
    """
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 71, "Queued with tools", body="", labels=["bug"])
    loop = Reconcile(store, cfg, gitea=gitea, node=cfg.node.name, retry_backoff=0)  # real workflows/ dir
    declared = loop.workflows["bugfix"].stage("fix").pod.tools
    assert declared  # the packaged workflow does declare an allowlist

    result = await loop.queue_run(REPO, 71, by="operator")
    attempt = await store.get_attempt(result["attempt"])
    assert attempt is not None
    assert attempt.policy.tools == list(declared)
    assert attempt.policy.interactive is False


async def test_queue_run_hands_a_human_owned_issue_back_to_the_agent(store: Store) -> None:
    """Queueing by hand *is* the statement that the agent may have it."""
    await queue_run(store, repo=REPO, issue=44, change_class="ui")
    route = await store.get_route(REPO, 44)
    assert route is not None and route.owner == "agent"


async def test_run_override_picks_the_model_group_admission_uses(store: Store, tmp_path: Path) -> None:
    await seed_model(store, "other-ic")
    loop = make_loop(store, make_config(tmp_path))
    result = await queue_run(store, repo=REPO, issue=45, model="other-ic")
    run = await store.get_run(result["run"])
    attempt = await store.get_attempt(result["attempt"])

    picked = await loop.select_model(attempt, run)
    assert picked is not None and picked.name == "other-ic"
    # …and without the run, the config default is still what is used.
    assert await loop.select_model(attempt) is None


# -------------------------------------------------------------------- saying


async def test_messages_are_delivered_once(store: Store) -> None:
    _, attempt = await make_attempt(store, issue=51)
    first = await store.add_message(attempt.id, "use the golden resolver", "operator")
    await store.add_message(attempt.id, "and rebase", "operator")

    pending = await store.pending_messages(attempt.id)
    assert [e.payload["text"] for e in pending] == ["use the golden resolver", "and rebase"]
    assert pending[0].id == first  # oldest first

    await store.ack_messages(attempt.id, pending[-1].id)
    assert await store.pending_messages(attempt.id) == []

    await store.add_message(attempt.id, "one more", "operator")
    assert [e.payload["text"] for e in await store.pending_messages(attempt.id)] == ["one more"]


async def test_ack_never_moves_the_cursor_backwards(store: Store) -> None:
    _, attempt = await make_attempt(store, issue=52)
    first = await store.add_message(attempt.id, "one", "operator")
    second = await store.add_message(attempt.id, "two", "operator")
    await store.ack_messages(attempt.id, second)
    await store.ack_messages(attempt.id, first)
    assert await store.pending_messages(attempt.id) == []


async def test_a_tool_result_carries_what_a_human_said(store: Store, tmp_path: Path) -> None:
    """The delivery path: no channel into a headless pod, so the tool result is it."""
    _, attempt = await make_attempt(store, issue=53)
    ctx = ToolContext(
        store=store,
        attempt_id=attempt.id,
        workdir=tmp_path,
        repo=REPO,
        branch="fix/issue-53-x",
        base="master",
        issue=53,
        fences=[],
        gitea=None,
        handlers=HANDLERS,
    )
    await store.add_message(attempt.id, "stop touching the migrations", "operator")

    result = await ctx.call("claims", {})
    assert [m["text"] for m in result["messages"]] == ["stop touching the migrations"]
    assert result["messages"][0]["by"] == "operator"

    # Delivered once: the next call is not told again.
    assert "messages" not in await ctx.call("claims", {})


async def test_inbox_reports_a_human_message(store: Store, tmp_path: Path) -> None:
    _, attempt = await make_attempt(store, issue=54)
    ctx = ToolContext(
        store=store,
        attempt_id=attempt.id,
        workdir=tmp_path,
        repo=REPO,
        branch="fix/issue-54-x",
        base="master",
        issue=54,
        fences=[],
        gitea=None,
        handlers=HANDLERS,
    )
    await store.add_message(attempt.id, "check with the customer first", "operator")
    inbox = await ctx.call("inbox", {})
    said = [m for m in inbox["messages"] if m["type"] == "message"]
    assert [m["text"] for m in said] == ["check with the customer first"]


# --------------------------------------------------------------- the harnesses


def test_an_interactive_dsh_pod_boots_a_profile_a_human_can_type_at(tmp_path: Path) -> None:
    task = tmp_path / "task.md"
    headless = DshHarness(DshConfig(node="node", bin="dsh"))
    interactive = DshHarness(DshConfig(node="node", bin="dsh"), interactive=True, attempt_id="7f3a.1")

    assert headless.profile == DSH_PROFILE
    assert headless.command(task)[2:4] == ["--profile", "headless"]
    # `headless` answers one task and exits — there is nothing to attach to.
    assert interactive.profile == "tui"
    assert interactive.command(task)[2:4] == ["--profile", "tui"]


def test_claude_code_command_and_mcp_wiring(tmp_path: Path) -> None:
    model = ModelRef(name="claude-opus-5@a", group_name="claude-opus-5", endpoint="https://api.anthropic.com/v1")
    harness = ClaudeCodeHarness(ClaudeCodeConfig(bin="claude", args=["--effort", "low"]))
    mcp_path = harness.write_mcp_config(tmp_path, ["fleet-mcp"], {"FLEET_ATTEMPT_ID": "7f3a.1", "HOME": "/root"})
    cmd = harness.command(tmp_path / "task.md", model, mcp_path)

    assert cmd[:2] == ["claude", "-p"]
    assert "--output-format" in cmd and "stream-json" in cmd
    assert cmd[cmd.index("--model") + 1] == "claude-opus-5"  # the served name, not the row name
    assert cmd[-3:-1] == ["--effort", "low"]  # configured args, before the prompt
    assert mcp_path.is_file()

    doc = mcp_config(["fleet-mcp", "--x"], {"FLEET_ATTEMPT_ID": "7f3a.1"})
    assert doc["mcpServers"]["fleet"] == {
        "command": "fleet-mcp",
        "args": ["--x"],
        "env": {"FLEET_ATTEMPT_ID": "7f3a.1"},
    }


def test_claude_code_interactive_drops_headless_flags(tmp_path: Path) -> None:
    model = ModelRef(name="m", endpoint="https://api.anthropic.com/v1")
    harness = ClaudeCodeHarness(ClaudeCodeConfig(), interactive=True, attempt_id="7f3a.1")
    cmd = harness.command(tmp_path / "task.md", model, tmp_path / "mcp.json")
    assert "-p" not in cmd and "stream-json" not in cmd


def test_claude_code_points_at_a_gateway_but_not_at_anthropic(tmp_path: Path) -> None:
    harness = ClaudeCodeHarness(ClaudeCodeConfig())
    direct = harness.env(tmp_path, ModelRef(name="m", endpoint="https://api.anthropic.com/v1"), base={})
    gateway = harness.env(tmp_path, ModelRef(name="m", endpoint="http://10.0.3.30:4000/v1"), base={})
    assert "ANTHROPIC_BASE_URL" not in direct
    assert gateway["ANTHROPIC_BASE_URL"] == "http://10.0.3.30:4000/v1"


def test_parse_stream_reads_the_result_line_and_the_usage() -> None:
    text = "\n".join(
        [
            "not json at all",
            '{"type": "assistant", "message": {"usage": {"input_tokens": 10, "output_tokens": 2}}}',
            '{"type": "result", "result": "PARTIAL: filed the rest", "is_error": false,'
            ' "usage": {"input_tokens": 11, "output_tokens": 5, "cache_read_input_tokens": 5}}',
        ]
    )
    final, (tin, tout, tcache), is_error = parse_stream(text)
    assert final == "PARTIAL: filed the rest"
    assert (tin, tout, tcache) == (11, 5, 5)
    assert is_error is False


def test_parse_stream_degrades_to_raw_text() -> None:
    final, usage, is_error = parse_stream("claude: command not found")
    assert final == "claude: command not found" and usage == (0, 0, 0) and is_error is False


# ------------------------------------------------------------------ attaching


def test_session_name_flattens_the_attempt_id() -> None:
    # `.` and `:` are tmux target syntax; an attempt id carries a dot.
    assert tmux.session_name("7f3a.2") == "fleet-7f3a-2"
    assert tmux.attach_command("7f3a.2") == ["tmux", "-L", "fleet", "attach", "-t", "fleet-7f3a-2"]


def test_launcher_exports_the_environment_and_records_the_status(tmp_path: Path) -> None:
    path = tmux.write_launcher(
        tmp_path / "launch.sh",
        ["node", "dsh", "--profile", "tui", "do the thing"],
        {"DSH_HOME": "/var/lib/fleet/work/7f3a.1.dsh", "ODD": "a b'c"},
        tmp_path / "pane.rc",
    )
    body = path.read_text()
    assert "export DSH_HOME=/var/lib/fleet/work/7f3a.1.dsh" in body
    assert "export ODD='a b'\"'\"'c'" in body  # quoting survives a quote
    assert "node dsh --profile tui 'do the thing'" in body
    assert body.rstrip().endswith(f"echo $? > {tmp_path / 'pane.rc'}")
    assert path.stat().st_mode & 0o111  # executable


@pytest.mark.skipif(not tmux.available(), reason="tmux is not installed")
async def test_a_tmux_pod_runs_and_reports_its_status(tmp_path: Path) -> None:
    beats: list[int] = []

    async def beat() -> None:
        beats.append(1)

    rc, text, log_path = await tmux.run_session(
        "test.1",
        ["sh", "-c", "echo hello from the pane; exit 3"],
        cwd=tmp_path,
        env={"FLEET_TEST": "1"},
        home=tmp_path / "home",
        on_heartbeat=beat,
    )
    assert rc == 3
    assert "hello from the pane" in text
    assert log_path.is_file()
    assert not await tmux.has_session("test.1")


# -------------------------------------------------------------- the HTTP edge


@pytest.fixture
async def api(store, tmp_path):
    cfg = make_config(tmp_path)
    await seed_model(store)
    app = build_app(store, cfg, token=TOKEN)
    async with TestClient(TestServer(app)) as c:
        yield c


async def test_post_runs_queues_and_refuses_a_duplicate(api, store) -> None:
    resp = await api.post("/api/runs", json={"repo": REPO, "issue": 61, "by": "operator"}, headers=AUTH)
    assert resp.status == 201
    body = await resp.json()
    assert body["ok"] is True and body["queued"] is True
    assert (await store.get_run(body["run"])) is not None

    again = await api.post("/api/runs", json={"repo": REPO, "issue": 61}, headers=AUTH)
    assert again.status == 409


async def test_post_runs_validates_its_arguments(api) -> None:
    assert (await api.post("/api/runs", json={"repo": REPO}, headers=AUTH)).status == 400
    assert (await api.post("/api/runs", json={"repo": "corner", "issue": 1}, headers=AUTH)).status == 400
    assert (await api.post("/api/runs", json={"repo": REPO, "issue": 1})).status == 401


async def test_post_say_records_a_message_for_the_pod(api, store) -> None:
    _, attempt = await make_attempt(store, issue=62)
    resp = await api.post(
        f"/api/attempts/{attempt.id}/say", json={"text": "rebase first", "by": "operator"}, headers=AUTH
    )
    assert resp.status == 200
    events = await store.list_events(attempt.id, kind=EventKind.MESSAGE)
    assert [e.payload["text"] for e in events] == ["rebase first"]

    assert (await api.post(f"/api/attempts/{attempt.id}/say", json={"text": " "}, headers=AUTH)).status == 400
    assert (await api.post("/api/attempts/nope.1/say", json={"text": "hi"}, headers=AUTH)).status == 404
    assert (await api.post(f"/api/attempts/{attempt.id}/say", json={"text": "hi"})).status == 401


# ------------------------------------------------------- the harness factory


def test_the_factory_honours_harness_and_interactive(store: Store, tmp_path: Path) -> None:
    loop = make_loop(store, make_config(tmp_path, harness={"ic": "dsh"}))

    plain = SimpleNamespace(harness="dsh", policy=Policy(), id="7f3a.1")
    interactive = SimpleNamespace(harness="dsh", policy=Policy(interactive=True), id="7f3a.2")
    claude = SimpleNamespace(harness="claude-code", policy=Policy(), id="7f3a.3")

    assert isinstance(loop._default_harness(plain), DshHarness)
    assert loop._default_harness(plain).interactive is False
    assert loop._default_harness(interactive).interactive is True
    assert loop._default_harness(interactive).attempt_id == "7f3a.2"
    assert isinstance(loop._default_harness(claude), ClaudeCodeHarness)


def test_claude_code_reviews_read_only_and_is_told_not_to_write(tmp_path: Path) -> None:
    """The critic launch denies the CLI's own edit tools (#197).

    `read_only: true` in the workflow reaches the *tool policy*, which governs
    `mcp__fleet__*` and nothing else — a claude-code critic keeps its built-in
    `Edit`/`Write` and a `Bash` that can commit. `--permission-mode
    bypassPermissions` (which every pod needs to run unattended) then makes a
    "read-only" reviewer able to rewrite the change it is reviewing.
    """
    model = ModelRef(name="claude-opus-5", endpoint="https://api.anthropic.com/v1")
    critic = ClaudeCodeHarness(ClaudeCodeConfig(), read_only=True)
    author = ClaudeCodeHarness(ClaudeCodeConfig())
    task = tmp_path / "task.md"

    cmd = critic.command(task, model, tmp_path / "mcp.json")
    assert cmd[cmd.index("--tools") + 1] == "Read,Glob,Grep"
    assert "bypassPermissions" not in cmd
    assert "--strict-mcp-config" in cmd

    # And it is asked to review, not to fix: an author prompt tells the pod to
    # commit and push, which a read-only critic cannot do and must not try.
    assert "change nothing" in critic.task_prompt(task)
    assert "verdict line" in critic.task_prompt(task)
    assert "commit, push" in author.task_prompt(task)


def test_review_tool_overrides_cannot_weaken_isolation(tmp_path):
    harness = ClaudeCodeHarness(ClaudeCodeConfig(args=["--tools", "Bash,Write"]), read_only=True)
    with pytest.raises(ValueError):
        harness.command(tmp_path / "task.md", ModelRef(name="m", endpoint="e"), tmp_path / "mcp.json")


async def test_the_critic_factory_builds_a_read_only_claude_code_pod(store: Store, tmp_path: Path) -> None:
    """`harness.review: claude-code` must build a claude-code critic (#197).

    The review stage has defaulted to `claude-code` since v1, and the docs call
    it the default critic. What actually ran was `dsh` — the author's own
    harness — so an `approved` was downgraded to advisory for want of an
    independent configuration and every clean change parked.
    """
    cfg = make_config(tmp_path, harness={"ic": "dsh", "review": "claude-code"})
    loop = make_loop(store, cfg)
    attempt = SimpleNamespace(harness="dsh", policy=Policy(), id="7f3a.1")

    critic = loop._default_critic(attempt, PodSpec(read_only=True))
    assert isinstance(critic, ClaudeCodeHarness)
    assert critic.read_only is True, "a read-only pod must launch read-only"
    assert critic.sandboxed is False, "the critic holds the Anthropic credential; it stays host-side"

    # The workflow's own harness still wins over the config default.
    assert isinstance(loop._default_critic(attempt, PodSpec(harness="dsh")), DshHarness)


async def test_select_critic_keeps_local_first_until_explicit_paid_escalation(store: Store, tmp_path: Path) -> None:
    """The review model on the review harness, falling back to IC on both."""
    cfg = make_config(tmp_path, harness={"ic": "dsh", "review": "claude-code"})
    loop = make_loop(store, cfg)
    await seed_model(store, "test-ic")

    # Only the IC model exists: fall back, and to the IC *harness* with it —
    # a claude-code launch pointed at a vLLM row would call Anthropic instead.
    model, harness, fell_back = await loop.select_critic_model(PodSpec(read_only=True))
    assert (model.name, harness, fell_back) == ("test-ic", "dsh", False)

    await seed_model(store, cfg.models.review, tier=Tier.REVIEW, endpoint="https://api.anthropic.com/v1")
    model, harness, fell_back = await loop.select_critic_model(PodSpec(read_only=True))
    assert (model.name, harness, fell_back) == ("test-ic", "dsh", False)
    model, harness, fell_back = await loop.select_critic_model(PodSpec(read_only=True), paid_reason="security")
    assert (model.name, harness, fell_back) == (cfg.models.review, "claude-code", False)
