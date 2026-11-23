"""WP-C4: the `uitest` automation (docs/AUTOMATIONS.md §5.4).

Four things are worth a test here, and they are not the obvious ones:

* the checked-in suite is *valid* — ids unique, steps present — because a
  malformed line in a YAML file that only runs at 01:00 is invisible until the
  night it files nothing;
* prod filtering, because the failure mode is a nightly job sending a campaign
  from the customer's account;
* the two grants, because they widen a sandbox that was deny-by-default and the
  whole security argument is "only the `uitest` pod sees them";
* `gitea.attach`, because a UI bug without its screenshot is prose.
"""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import yaml

from fleet import config as fleet_config
from fleet import sandbox as sb
from fleet.gitea import FakeGitea, GiteaError
from fleet.mcp_tools import ToolContext, ToolError
from fleet.mcp_tools.browser_ops import expand_secrets
from fleet.mcp_tools.gitea_ops import MAX_ATTACH_BYTES, gitea_attach
from fleet.originators import load_originator
from fleet.originators.base import OriginateContext
from fleet.originators.uitest import (
    MAX_TIMEOUT_S,
    NEEDS_HUMAN,
    REQUIRED_ENV,
    SuiteError,
    dedup_key,
    for_target,
    is_prod,
    load_suite,
    suite_path,
)
from fleet.workflow import load_workflows

REPO = "cornerstone/corner"
STAGING = "https://app.staging.example.internal"
PROD = "https://app.example.internal"


# --------------------------------------------------------------------- helpers


def write_suite(tmp_path: Path, scenarios: list[dict[str, Any]]) -> Path:
    path = tmp_path / "suite.yaml"
    path.write_text(yaml.safe_dump({"version": 1, "scenarios": scenarios}), encoding="utf-8")
    return path


def automation(**overrides: Any) -> fleet_config.AutomationConfig:
    base = {
        "name": "uitest",
        "originator": "uitest",
        "cron": "0 1 * * *",
        "repo": REPO,
        "workflow": "uitest",
        "params": {"target": STAGING},
    }
    base.update(overrides)
    return fleet_config.AutomationConfig(**base)


def context(cfg: fleet_config.Config | None = None, **overrides: Any) -> OriginateContext:
    conf = cfg or fleet_config.Config()
    return OriginateContext(
        automation=overrides.pop("automation", automation()),
        cfg=conf,
        store=None,  # type: ignore[arg-type] - uitest proposes without touching the ledger
        gitea=FakeGitea(),
        now=datetime(2026, 9, 4, 1, 0, tzinfo=ZoneInfo("America/Denver")),
        since=None,
        log=logging.getLogger("test.uitest"),
        **overrides,
    )


def workflows() -> dict[str, Any]:
    root = Path(__file__).resolve().parents[1]
    return load_workflows(root / "workflows", fleet_config.load(root / "config.example.yaml"))


def tool_context(tmp_path: Path, gitea: Any = None, **overrides: Any) -> ToolContext:
    return ToolContext(
        store=None,  # type: ignore[arg-type] - these handlers never write an event themselves
        attempt_id="abcd.1",
        workdir=tmp_path,
        repo=REPO,
        issue=1234,
        gitea=gitea,
        **overrides,
    )


# ------------------------------------------------------------- the suite file


def test_the_checked_in_suite_loads_with_unique_ids_and_real_steps() -> None:
    scenarios = load_suite()
    assert len(scenarios) >= 15, "the suite is the deliverable; a shrunken one is a regression"
    assert len({s.id for s in scenarios}) == len(scenarios)
    for s in scenarios:
        assert s.steps, f"{s.id} has no steps"
        assert s.expect, f"{s.id} asserts nothing, so it cannot fail"
        assert 0 < s.timeout_s <= MAX_TIMEOUT_S


def test_login_issue_carries_the_submit_and_app_ready_hints() -> None:
    from fleet.originators.uitest import render_body

    scenarios = for_target(load_suite(), STAGING)
    body = render_body(target=STAGING, date="2026-09-13", scenarios=scenarios, skipped=[], missing=[])
    suite = yaml.safe_load(body.split("```yaml\n", 1)[1].split("```", 1)[0])
    login = next(s for s in suite if s["id"] == "login")
    assert login["timeout_s"] == 180
    assert login["hints"].get("primary_submit") == 'button[type="submit"]'
    assert login["hints"].get("app_ready") == 'input[placeholder="Search address, APN, or ask anything"]'
    assert login["hints"]["header"] == ".workspace-header, .v2-cmd"
    assert any("separate password stage" in step for step in login["steps"])


def test_the_suite_path_resolves_from_the_repo_not_the_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """fleetd's cwd is not the checkout, and the default has to work there."""
    monkeypatch.chdir(tmp_path)
    assert suite_path(None).is_file()


def test_a_scenario_with_no_steps_is_refused(tmp_path: Path) -> None:
    path = write_suite(tmp_path, [{"id": "empty", "steps": []}])
    with pytest.raises(SuiteError, match="no steps"):
        load_suite(path)


def test_duplicate_ids_are_refused(tmp_path: Path) -> None:
    """The id is half the dedup key, so two of them file under each other."""
    path = write_suite(tmp_path, [{"id": "a", "steps": ["x"]}, {"id": "a", "steps": ["y"]}])
    with pytest.raises(SuiteError, match="duplicate scenario id"):
        load_suite(path)


def test_an_unbounded_timeout_is_refused(tmp_path: Path) -> None:
    path = write_suite(tmp_path, [{"id": "a", "steps": ["x"], "timeout_s": MAX_TIMEOUT_S + 1}])
    with pytest.raises(SuiteError, match="timeout_s"):
        load_suite(path)


def test_a_missing_suite_names_the_path(tmp_path: Path) -> None:
    with pytest.raises(SuiteError, match="no UI suite"):
        load_suite(tmp_path / "nope.yaml")


# ------------------------------------------------------------ prod filtering


def test_prod_runs_read_only_scenarios_only() -> None:
    scenarios = load_suite()
    allowed = for_target(scenarios, PROD)
    assert allowed, "a prod run with nothing to do is not the intent either"
    assert all(s.read_only for s in allowed)
    assert len(allowed) < len(scenarios), "the suite must contain something prod may not do"


def test_staging_runs_everything() -> None:
    scenarios = load_suite()
    assert for_target(scenarios, STAGING) == scenarios


def test_prod_is_decided_by_host_not_by_substring() -> None:
    assert is_prod(PROD)
    assert not is_prod(STAGING)
    # A path that merely *mentions* the prod host is not the prod host.
    assert not is_prod("https://app.staging.example.internal/x?to=app.example.internal")


# --------------------------------------------------------------- the proposal


async def test_produce_files_one_issue_carrying_tonights_suite(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in REQUIRED_ENV:
        monkeypatch.setenv(name, "set")
    proposals = await load_originator("uitest").produce(context())

    assert len(proposals) == 1
    proposal = proposals[0]
    assert proposal.title == f"UI test run 2026-09-04 against {STAGING}"
    assert proposal.labels == ["fleet:uitest"]
    assert proposal.key == "uitest:2026-09-04:app.staging.example.internal"
    # The pod reads the suite out of the issue, so it has to actually be there.
    body = proposal.body
    assert "```yaml" in body
    embedded = yaml.safe_load(body.split("```yaml", 1)[1].split("```", 1)[0])
    assert [s["id"] for s in embedded] == [s.id for s in load_suite()]
    assert "$UITEST_PASSWORD" in body


async def test_a_prod_target_files_only_the_read_only_half(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in REQUIRED_ENV:
        monkeypatch.setenv(name, "set")
    ctx = context(automation=automation(params={"target": PROD}))
    body = (await load_originator("uitest").produce(ctx))[0].body

    embedded = yaml.safe_load(body.split("```yaml", 1)[1].split("```", 1)[0])
    assert all(s["read_only"] for s in embedded)
    assert "Skipped because the target is production" in body
    assert "saved-search" not in {s["id"] for s in embedded}


async def test_missing_credentials_park_the_run_instead_of_spending_a_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    """`needs-human` is in `labels.skip`, so the label scan never opens a run."""
    for name in REQUIRED_ENV:
        monkeypatch.delenv(name, raising=False)
    proposal = (await load_originator("uitest").produce(context()))[0]

    assert NEEDS_HUMAN in proposal.labels
    assert "/opt/fleet/.env" in proposal.body
    assert NEEDS_HUMAN in fleet_config.load(Path(__file__).resolve().parents[1] / "config.example.yaml").labels.skip


def test_the_dedup_key_is_one_run_per_target_per_day() -> None:
    assert dedup_key("2026-09-04", STAGING) == dedup_key("2026-09-04", STAGING + "/")
    assert dedup_key("2026-09-04", STAGING) != dedup_key("2026-09-05", STAGING)
    assert dedup_key("2026-09-04", STAGING) != dedup_key("2026-09-04", PROD)


# ------------------------------------------------------------- the env grant


def test_only_the_uitest_workflow_asks_for_the_credentials() -> None:
    loaded = workflows()
    assert loaded["uitest"].stage("fix").pod.env == list(REQUIRED_ENV)
    for name, wf in loaded.items():
        if name == "uitest":
            continue
        for stage in wf.stages:
            assert not (stage.pod.env if stage.pod else []), f"{name}/{stage.id} asks for environment it should not"


def test_a_bugfix_pod_cannot_see_the_uitest_credentials(tmp_path: Path) -> None:
    """The grant is per workflow, and `wrap` is what actually applies it.

    Asserted on the real `docker exec` argv, not on `filter_env` in isolation:
    the `--env` flags are what the pod's process actually gets.
    """
    hostile = {"UITEST_USERNAME": "u", "UITEST_PASSWORD": "p", "TERM": "xterm", "GITEA_TOKEN": "secret"}
    cfg = fleet_config.SandboxConfig(mode="docker")
    loaded = workflows()

    def pod_env(workflow: str) -> dict[str, str]:
        pod = loaded[workflow].stage("fix").pod
        box = sb.DockerSandbox(
            cfg, attempt_id="a.1", workspace=tmp_path, dsh_home=tmp_path, workflow_allow=list(pod.env)
        )
        box.id = "deadbeef"
        argv, _, _ = box.wrap(["true"], cwd=tmp_path, env=hostile)
        pairs = [argv[i + 1] for i, flag in enumerate(argv) if flag == "--env"]
        return dict(p.split("=", 1) for p in pairs)

    assert pod_env("uitest") == {"UITEST_USERNAME": "u", "UITEST_PASSWORD": "p", "TERM": "xterm"}
    assert pod_env("bugfix") == {"TERM": "xterm"}
    assert "GITEA_TOKEN" not in pod_env("uitest"), "a grant must not be a way to reach fleetd's own token"


def test_a_grant_cannot_hand_out_fleetds_own_credentials() -> None:
    """`ENV_NEVER` beats the grant, and the grant beats the shape heuristic."""
    env = {"GITEA_TOKEN": "t", "FLEET_PG_URL": "u", "UITEST_PASSWORD": "p"}
    out = sb.filter_env(env, workflow_allow=["GITEA_TOKEN", "FLEET_PG_URL", "UITEST_PASSWORD"])
    assert out == {"UITEST_PASSWORD": "p"}


def test_the_default_pod_environment_is_unchanged_by_this_work() -> None:
    env = {"TERM": "xterm", "DSH_HOME": "/h", "GITEA_TOKEN": "t", "UITEST_PASSWORD": "p"}
    assert sb.filter_env(env) == {"TERM": "xterm", "DSH_HOME": "/h"}


# ---------------------------------------------------------- the egress grant


def test_a_pod_egress_grant_is_rendered_ahead_of_the_lab_drop() -> None:
    cfg = fleet_config.SandboxConfig(mode="docker")
    grant = {"fleet-a.1": ("172.31.240.7", ("app.staging.example.internal:443",))}
    rules = sb.egress_rules(cfg, pods=grant)

    granted = [r for r in rules if "app.staging.example.internal" in r]
    assert len(granted) == 2, "tcp and udp"
    assert all("-s" in r and "172.31.240.7" in r for r in granted), "the hole belongs to one pod"
    drop = next(i for i, r in enumerate(rules) if r[:2] == ["-d", "10.0.0.0/8"])
    assert all(rules.index(r) < drop for r in granted), "a grant after the lab DROP grants nothing"


def test_no_grant_leaves_the_chain_exactly_as_it_was() -> None:
    cfg = fleet_config.SandboxConfig(mode="docker")
    assert sb.egress_rules(cfg) == sb.egress_rules(cfg, pods={})


def test_a_pod_whose_address_is_unknown_grants_nothing() -> None:
    cfg = fleet_config.SandboxConfig(mode="docker")
    rules = sb.egress_rules(cfg, pods={"fleet-a.1": ("", ("app.example.internal:443",))})
    assert rules == sb.egress_rules(cfg)


def test_a_malformed_grant_is_an_error_not_a_silent_hole() -> None:
    cfg = fleet_config.SandboxConfig(mode="docker")
    with pytest.raises(sb.SandboxError, match="host:port"):
        sb.egress_rules(cfg, pods={"fleet-a.1": ("172.31.240.7", ("app.example.internal",))})


def test_the_workflow_grants_egress_to_the_app_and_its_idp() -> None:
    granted = workflows()["uitest"].stage("fix").pod.egress
    hosts = {entry.rsplit(":", 1)[0] for entry in granted}
    assert "auth.example.internal" in hosts, "a suite that cannot reach the IdP cannot sign in"
    assert "app.staging.example.internal" in hosts
    cfg = fleet_config.SandboxConfig(mode="docker")
    sb.egress_rules(cfg, pods={"fleet-a.1": ("172.31.240.7", tuple(granted))})  # must not raise


# --------------------------------------- the grant resolves like the pod does


class _GrantDocker:
    """A docker that answers `exec ... getent ahostsv4` and `inspect` (fleet#402)."""

    def __init__(self, answers: dict[str, str]) -> None:
        self.answers = answers
        self.calls: list[list[str]] = []

    async def run(self, *cmd: str, check: bool = True, timeout_s: float = 120.0) -> str | None:
        self.calls.append(list(cmd))
        if cmd[0] == "iptables":
            return ""
        if "inspect" in cmd:
            return "172.31.240.10 "
        if "getent" in cmd:
            return self.answers.get(cmd[-1], "")
        return ""


def _grant_box(monkeypatch: pytest.MonkeyPatch, answers: dict[str, str], *egress: str) -> tuple[Any, _GrantDocker]:
    fake = _GrantDocker(answers)
    monkeypatch.setattr(sb, "_run", fake.run)
    monkeypatch.setattr(sb, "_POD_EGRESS", {})
    box = sb.DockerSandbox(
        fleet_config.SandboxConfig(mode="docker"),
        attempt_id="cd07.1",
        workspace=Path("/var/lib/fleet/work/cd07.1"),
        dsh_home=Path("/var/lib/fleet/work/cd07.1.dsh"),
        uid=999,
        gid=991,
        egress_allow=egress,
    )
    return box, fake


def test_the_pod_is_pinned_to_the_grant_resolver() -> None:
    """Without `--dns` the pod inherits the node's resolv.conf — the resolver
    whose answers flip (fleet#402)."""
    cfg = fleet_config.SandboxConfig(mode="docker")
    box = sb.DockerSandbox(cfg, attempt_id="a.1", workspace=Path("/w"), dsh_home=Path("/h"), uid=1, gid=1)
    args = box._run_args()
    assert args[args.index("--dns") + 1] == cfg.egress.resolver == "10.0.1.53"

    cfg = fleet_config.SandboxConfig(mode="docker", egress={"resolver": ""})
    box = sb.DockerSandbox(cfg, attempt_id="a.1", workspace=Path("/w"), dsh_home=Path("/h"), uid=1, gid=1)
    assert "--dns" not in box._run_args()


async def test_a_grant_is_rendered_from_the_pod_own_answer_every_record_of_it(monkeypatch) -> None:
    """fleet#402: the chain held 100.64.0.10 (the node's answer) while the pod
    connected to 10.0.3.23 (its own) and was dropped. The grant must be what
    the pod resolves, and all of it."""
    box, fake = _grant_box(
        monkeypatch,
        {"app.staging.example.internal": "10.0.3.23 STREAM app\n10.0.3.23 DGRAM \n100.64.0.10 STREAM \n"},
        "app.staging.example.internal:443",
        "10.0.2.13:443",
    )
    await box._grant_egress()

    assert sb._POD_EGRESS[box.container] == (
        "172.31.240.10",
        ("10.0.3.23:443", "100.64.0.10:443", "10.0.2.13:443"),
    ), "addresses, deduplicated, in grant order; a literal address passes through untouched"
    getent = [c for c in fake.calls if "getent" in c]
    assert getent == [["docker", "exec", box.container, "getent", "ahostsv4", "app.staging.example.internal"]], (
        "resolved once, inside the pod, and never for a literal address"
    )
    rendered = [c for c in fake.calls if c[0] == "iptables" and "-A" in c and "10.0.3.23" in c]
    assert rendered and all("-s" in c and "172.31.240.10" in c for c in rendered), "the chain holds the pod's answer"
    assert not any("app.staging.example.internal" in c for c in fake.calls if c[0] == "iptables"), (
        "no name reaches iptables — that is the node resolving it, the very thing this fixes"
    )


async def test_a_name_the_pod_cannot_resolve_fails_at_pod_start_not_at_login(monkeypatch) -> None:
    box, _ = _grant_box(monkeypatch, {}, "app.staging.example.internal:443")
    with pytest.raises(sb.SandboxError, match="cannot resolve"):
        await box._grant_egress()
    assert box.container not in sb._POD_EGRESS, "an unresolvable grant renders nothing"


# ------------------------------------------------------- $NAME substitution


def test_browser_type_expands_only_the_granted_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("UITEST_PASSWORD", "hunter2")
    monkeypatch.setenv("GITEA_TOKEN", "tok")
    ctx = tool_context(tmp_path, pod_env=("UITEST_PASSWORD",))

    value, used = expand_secrets(ctx, "$UITEST_PASSWORD")
    assert (value, used) == ("hunter2", ["UITEST_PASSWORD"])
    # Not granted, so it stays literal text rather than becoming the token.
    assert expand_secrets(ctx, "$GITEA_TOKEN") == ("$GITEA_TOKEN", [])


def test_a_granted_name_that_is_unset_says_where_to_set_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("UITEST_PASSWORD", raising=False)
    ctx = tool_context(tmp_path, pod_env=("UITEST_PASSWORD",))
    with pytest.raises(ToolError, match="/opt/fleet/.env"):
        expand_secrets(ctx, "$UITEST_PASSWORD")


def test_a_pod_with_no_grant_expands_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("UITEST_PASSWORD", "hunter2")
    assert expand_secrets(tool_context(tmp_path), "$UITEST_PASSWORD") == ("$UITEST_PASSWORD", [])


# --------------------------------------------------------------- gitea.attach


async def test_attach_uploads_the_screenshot_and_hands_back_markdown(tmp_path: Path) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1234, "UI test run", body="", labels=["fleet:uitest"])
    shot = tmp_path / ".fleet" / "artifacts" / "shot.png"
    shot.parent.mkdir(parents=True)
    shot.write_bytes(b"\x89PNG\r\n\x1a\n" + b"0" * 64)

    result = await gitea_attach(tool_context(tmp_path, gitea), {"path": str(shot)})

    assert result["ok"] and result["issue"] == 1234
    assert result["markdown"] == f"![shot.png]({result['url']})"
    assert gitea.attachments == [(REPO, 1234, "shot.png", shot.stat().st_size)]


async def test_attach_takes_a_relative_path_too(tmp_path: Path) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1234, "UI test run", body="", labels=[])
    (tmp_path / "shot.png").write_bytes(b"x")
    result = await gitea_attach(tool_context(tmp_path, gitea), {"path": "shot.png"})
    assert result["bytes"] == 1


async def test_attach_refuses_a_path_outside_the_workspace(tmp_path: Path) -> None:
    """An attachment is published, so an escape here is exfiltration with a URL."""
    outside = tmp_path.parent / "secret.txt"
    outside.write_text("ssh key")
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1234, "UI test run", body="", labels=[])
    workspace = tmp_path / "ws"
    workspace.mkdir()

    for path in (str(outside), "../secret.txt", "sub/../../secret.txt"):
        with pytest.raises(ToolError, match="forbidden_path"):
            await gitea_attach(tool_context(workspace, gitea), {"path": path})
    assert gitea.attachments == []


async def test_attach_refuses_something_far_too_big(tmp_path: Path) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1234, "UI test run", body="", labels=[])
    fat = tmp_path / "fat.png"
    fat.write_bytes(b"0" * (MAX_ATTACH_BYTES + 1))
    with pytest.raises(ToolError, match="ceiling"):
        await gitea_attach(tool_context(tmp_path, gitea), {"path": "fat.png"})


async def test_attaching_to_an_issue_that_is_not_there_fails_like_the_api_does(tmp_path: Path) -> None:
    gitea = FakeGitea()
    (tmp_path / "shot.png").write_bytes(b"x")
    with pytest.raises((GiteaError, KeyError, ToolError)):
        await gitea_attach(tool_context(tmp_path, gitea), {"path": "shot.png", "issue": 99})


def test_browser_secret_expansion_refuses_daemon_identity_even_if_granted(tmp_path, monkeypatch):
    monkeypatch.setenv("GITEA_TOKEN", "must-stay-on-host")
    ctx = tool_context(tmp_path, pod_env=("GITEA_TOKEN",))
    assert expand_secrets(ctx, "$GITEA_TOKEN") == ("$GITEA_TOKEN", [])
