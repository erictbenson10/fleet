"""Local-first review follows the production dsh/container role configuration."""
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from wp2_support import REPO, git, make_config, make_origin, make_reconcile, seed_model, seed_route

from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.model import State, Tier, Verdict
from fleet.sandbox import DockerSandbox
from fleet.sentinel import Sentinel
from fleet.workflow import PodSpec


@pytest.mark.parametrize("link_prior", [False, True])
async def test_local_review_uses_readonly_dsh_container_when_claude_is_healthy(
    store, tmp_path, monkeypatch, link_prior
):
    make_origin(tmp_path)
    cfg = make_config(tmp_path, sandbox={"mode": "docker", "require": True},
                      harness={"ic": "dsh", "review": "claude-code"})
    await seed_model(store)
    await seed_model(store, "test-review", tier=Tier.REVIEW)
    await seed_route(store)
    run = await store.create_run(REPO, 1, "bugfix")
    prior = await store.create_attempt(run.id, state=State.PARKED, branch="master", harness="dsh")
    attempt = await store.create_attempt(run.id, state=State.REVIEW, branch="master", harness="dsh")
    other_run = await store.create_run(REPO, 2, "bugfix")
    other = await store.create_attempt(other_run.id, state=State.PARKED, branch="other", harness="dsh")
    evidence_root = Path(cfg.node.workdir) / "logs" / "evidence"
    for att in (prior, attempt, other):
        if att.id == prior.id and link_prior:
            continue
        directory = evidence_root / att.id
        directory.mkdir(parents=True)
        (directory / "tests.log").write_text("4 passed\n")
    if link_prior:
        (evidence_root / prior.id).symlink_to(evidence_root / other.id, target_is_directory=True)
    recorded = []

    async def start(box):
        recorded.append((box.read_only, box._run_args()))
        box.id = "recorded-container"

    monkeypatch.setattr(DockerSandbox, "start", start)
    monkeypatch.setattr(DockerSandbox, "handover", AsyncMock())
    monkeypatch.setattr(DockerSandbox, "stop", AsyncMock())
    monkeypatch.setattr(Sentinel, "start_mcp_server", AsyncMock(return_value=None))

    class LocalModelScript(FakeHarness):
        sandboxed = True

        async def run(self, **kwargs):
            assert kwargs["model"].name == "test-ic"
            assert kwargs["sandbox"].read_only is True
            policy = await store.get_policy(attempt.id)
            assert policy.enforce_usage
            assert "tests.run" in policy.tools
            assert "git.commit" not in policy.tools
            sha = git("rev-parse", "HEAD", cwd=kwargs["workdir"]).strip()
            await store.add_event(attempt.id, "review.result", {
                "session": policy.review_session, "head_sha": sha, "verdict": "approved",
                "reason": "Inspected the pinned interface and test contract",
            })
            return await super().run(**kwargs)

    def critic(attempt, pod):
        assert pod.harness == "dsh"
        return LocalModelScript([("exit", "done", "Review recorded")])

    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, critic_factory=critic)
    pod = PodSpec(model="test-review", harness="claude-code", read_only=True)
    model, harness, _ = await loop.select_critic_model(pod)
    assert model.name == "test-ic" and harness == "dsh"
    outcome = await loop._run_critic_pod(run, attempt, SimpleNamespace(), pod, model, harness, None)
    assert outcome.verdict is Verdict.APPROVED, outcome.reasons
    assert len(recorded) == 1 and recorded[0][0] is True
    assert next(arg for arg in recorded[0][1] if arg.startswith("type=bind")).endswith(",readonly")
    mounts = [arg for arg in recorded[0][1] if arg.startswith("type=bind")]
    for att in (prior, attempt):
        directory = evidence_root / att.id
        expected = f"type=bind,src={directory},dst={directory},readonly"
        if att.id == prior.id and link_prior:
            assert expected not in mounts
        else:
            assert expected in mounts
    assert all(str(evidence_root / other.id) not in arg for arg in mounts)
    assert all(f"src={evidence_root}," not in arg for arg in mounts)
    assert await store.paid_usage() == []
