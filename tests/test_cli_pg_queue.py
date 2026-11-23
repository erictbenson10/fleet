"""Direct-ledger manual queues retain the same policy as the daemon path."""

import pytest
import yaml

from fleet import config as config_mod
from fleet.cli.client import FleetError, PgClient
from fleet.gitea import FakeGitea
from fleet.model import Route
from fleet.reconcile import Reconcile
from fleet.workflow import load_workflows

REPO = "cornerstone/queue-testbed"


@pytest.fixture
def queue_config(tmp_path, monkeypatch):
    config = tmp_path / "config.yaml"
    config.write_text(
        yaml.safe_dump(
            {
                "harness": {"ic": "claude-code"},
                "change_classes": {"code-shaped": {"evidence": ["tests-red-green", "build-log"]}},
            }
        )
    )
    directory = tmp_path / "workflows"
    directory.mkdir()
    (directory / "supervised.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "supervised",
                "stages": [
                    {
                        "id": "fix",
                        "pod": {"harness": "${harness.ic}", "tools": ["repo.read", "tests.run", "pr.create"]},
                    }
                ],
            }
        )
    )
    monkeypatch.setenv("FLEET_CONFIG", str(config))
    # Exercise config-relative lookup from an unrelated cwd, like the wrapper.
    monkeypatch.delenv("FLEET_WORKFLOWS_DIR", raising=False)
    monkeypatch.chdir(tmp_path.parent)
    return config, directory


@pytest.mark.parametrize("override", [False, True])
async def test_pg_queue_matches_daemon_workflow_policy_and_overrides(store, pg_url, queue_config, override):
    config, directory = queue_config
    cfg = config_mod.load(config)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 12, "Same policy through the daemon", body="", labels=[])
    loop = Reconcile(store, cfg, gitea=gitea, workflows=load_workflows(directory, cfg))
    patch = {"workflow": "supervised"}
    if override:
        patch.update(harness="dsh", model="operator-model", interactive=True, priority="critical")
    with PgClient(pg_url) as client:
        direct = client.create_run(REPO, 11, patch, "operator")
    daemon = await loop.queue_run(REPO, 12, by="operator", **patch)

    direct_attempt = await store.get_attempt(direct["attempt"])
    daemon_attempt = await store.get_attempt(daemon["attempt"])
    assert direct_attempt.policy == daemon_attempt.policy
    assert direct_attempt.policy.tools == ["repo.read", "tests.run", "pr.create"]
    assert direct_attempt.harness == daemon_attempt.harness == ("dsh" if override else "claude-code")
    assert direct_attempt.policy.interactive is override
    direct_route, daemon_route = await store.get_route(REPO, 11), await store.get_route(REPO, 12)
    assert direct_route.required_evidence == daemon_route.required_evidence == ["tests-red-green", "build-log"]
    direct_run, daemon_run = await store.get_run(direct["run"]), await store.get_run(daemon["run"])
    assert direct_run.overrides == daemon_run.overrides
    assert direct_run.overrides.get("priority") == ("critical" if override else None)
    assert direct_run.workflow == daemon_run.workflow == "supervised"


async def test_pg_queue_keeps_existing_triage_evidence(store, pg_url, queue_config):
    route = await store.upsert_route(
        Route(
            repo=REPO,
            issue=21,
            workflow="supervised",
            change_class="risky-diff",
            owner="human",
            required_evidence=["independent-review", "staging-smoke"],
        )
    )
    with PgClient(pg_url) as client:
        result = client.create_run(REPO, 21, {"workflow": "supervised"}, "operator")
    preserved = await store.get_route(REPO, 21)
    assert preserved.id == route.id
    assert preserved.change_class == "risky-diff"
    assert preserved.required_evidence == ["independent-review", "staging-smoke"]
    assert preserved.owner == "agent"
    assert (await store.get_attempt(result["attempt"])).policy.tools == ["repo.read", "tests.run", "pr.create"]


async def test_pg_queue_rejects_unknown_workflow_before_writing(store, pg_url, queue_config):
    with PgClient(pg_url) as client, pytest.raises(FleetError, match="unknown workflow 'typo'"):
        client.create_run(REPO, 31, {"workflow": "typo"}, "operator")
    assert await store.get_route(REPO, 31) is None
    assert await store.get_open_run(REPO, 31) is None


async def test_pg_queue_empty_catalog_retains_fallback_with_configured_defaults(
    store, pg_url, queue_config, tmp_path, monkeypatch
):
    monkeypatch.setenv("FLEET_WORKFLOWS_DIR", str(tmp_path / "no-workflows"))
    with PgClient(pg_url) as client:
        result = client.create_run(REPO, 41, {"workflow": "legacy"}, "operator")
    attempt = await store.get_attempt(result["attempt"])
    assert attempt.harness == "claude-code"
    assert attempt.policy.tools == []
    assert (await store.get_route(REPO, 41)).required_evidence == ["tests-red-green", "build-log"]


async def test_pg_queue_explicit_missing_config_never_falls_back(store, pg_url, tmp_path, monkeypatch):
    monkeypatch.setenv("FLEET_CONFIG", str(tmp_path / "missing.yaml"))
    with PgClient(pg_url) as client, pytest.raises(FleetError, match="config not found"):
        client.create_run(REPO, 51, {}, "operator")
    assert await store.get_route(REPO, 51) is None
    assert await store.get_open_run(REPO, 51) is None


async def test_pg_queue_meeting_workflow_cannot_create_code_attempt(store, pg_url, queue_config):
    _, directory = queue_config
    (directory / "meeting.yaml").write_text("name: meeting\nexecutor: meeting\nstages: []\n")
    with PgClient(pg_url) as client, pytest.raises(FleetError, match="not a code workflow"):
        client.create_run(REPO, 61, {"workflow": "meeting"}, "operator")
    assert await store.get_route(REPO, 61) is None
    assert await store.get_open_run(REPO, 61) is None
