"""cornerstone/fleet#258 — a bound, `ok` record is not discarded over the environment hash.

Run `14a0` attempt 2 on CT 100 (2026-09-10 15:52Z) recorded three `ok`
evidence records bound to the pushed head (`467fd15f`, tree `3f78985e`), pushed,
and one second later the verifier said `missing evidence: tests-red-green,
build-log`. The only field that differed was `environment` — a sha over
`docker inspect --format {{.Image}} <container>`, taken while the pod was alive
on the tool side and after `sandbox stop` on the verifier side. `same_inputs`
required it to match, so every required kind was discarded. 30+ pushed runs that
night never reached the critic for this reason.

What the gate needs is that the *tested files* over the same base are what the
branch carries: `tree_sha` and `base_sha`. The environment digest stays on the
record for audit, and is now derived from the configured image tag so it is the
same string on both sides of an attempt.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from wp2_support import REPO, make_attempt, make_config, make_reconcile

from fleet.evidence import provenance, reusable, same_inputs
from fleet.gitea import FakeGitea
from fleet.model import EventKind, Outcome, Route, State
from fleet.sentinel import SentinelResult
from fleet.workflow import Stage

# The measured trace: same head, same base, same tree; two environment digests.
HEAD = "467fd15f" * 5
BASE = "b" * 40
TREE = "3f78985e" * 5
ENV_TOOL = "afa5c465" + "0" * 56
ENV_VERIFIER = "848347df" + "0" * 56


def _binding(environment: str) -> dict[str, object]:
    return {"head_sha": HEAD, "base_sha": BASE, "tree_sha": TREE, "environment": environment, "clean": True}


@pytest.fixture
async def world(store, tmp_path):
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Regression", labels=["bug"])
    run, attempt = await make_attempt(store, state=State.RUNNING)
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    return SimpleNamespace(cfg=cfg, store=store, gitea=gitea, run=run, attempt=attempt, loop=loop)


async def _record(world, kind: str, artifact: Path, environment: str = ENV_TOOL) -> None:
    await world.store.add_event(
        world.attempt.id,
        EventKind.EVIDENCE,
        {
            "type": kind,
            "ok": True,
            "cmd": "pytest -q",
            "artifact_path": str(artifact),
            "provenance": _binding(environment),
        },
    )


def _result(tmp_path: Path, environment: str = ENV_VERIFIER, tree: str = TREE) -> SentinelResult:
    return SentinelResult(
        attempt_id="a",
        outcome=Outcome.DONE,
        commits=1,
        head_sha=HEAD,
        workspace=tmp_path,
        evidence_provenance={
            "head_sha": HEAD,
            "base_sha": BASE,
            "tree_sha": tree,
            "environment": environment,
            "clean": True,
        },
    )


# --------------------------------------------------------------- the gate


async def test_the_14a0_trace_passes_the_gate(world, tmp_path):
    """Three ok records bound to the pushed head; only `environment` differs."""
    artifact = tmp_path / "tests.log"
    artifact.write_text("base failed; branch passed")
    await _record(world, "tests-red-green", artifact)
    await _record(world, "build-log", artifact)
    result = _result(tmp_path)
    result.attempt_id = world.attempt.id
    route = Route(repo=REPO, issue=1, workflow="bugfix", change_class="bug", required_evidence=["build-log"])
    stage = Stage(id="verify", gates=["tests-red-green"])
    assert await world.loop.verify_gates(world.attempt, result, route, stage) == (True, "")


async def test_a_different_tree_still_fails_the_gate(world, tmp_path):
    """The tested files are still the thing being checked."""
    artifact = tmp_path / "tests.log"
    artifact.write_text("base failed; branch passed")
    await _record(world, "tests-red-green", artifact)
    result = _result(tmp_path, tree="c" * 40)
    result.attempt_id = world.attempt.id
    stage = Stage(id="verify", gates=["tests-red-green"])
    ok, why = await world.loop.verify_gates(world.attempt, result, None, stage)
    assert (ok, why) == (False, "missing evidence: tests-red-green")


# -------------------------------------------------------------- primitives


def test_same_inputs_ignores_environment():
    assert same_inputs(_binding(ENV_TOOL), _binding(ENV_VERIFIER)) is True
    assert same_inputs(_binding(ENV_TOOL), {**_binding(ENV_TOOL), "tree_sha": "c" * 40}) is False
    assert same_inputs({**_binding(ENV_TOOL), "tree_sha": ""}, _binding(ENV_TOOL)) is False


def test_reusable_ignores_environment_but_keeps_every_other_requirement(tmp_path):
    artifact = tmp_path / "build.log"
    artifact.write_text("built")
    payload = {"ok": True, "cmd": "make", "artifact_path": str(artifact), "provenance": _binding(ENV_TOOL)}
    current = _binding(ENV_VERIFIER)
    assert reusable(payload, current) is True
    # ... but a dirty tree, a moved tree, a missing artifact or a failed run do not carry over.
    assert reusable({**payload, "provenance": {**_binding(ENV_TOOL), "clean": False}}, current) is False
    assert reusable(payload, {**current, "tree_sha": "c" * 40}) is False
    assert reusable({**payload, "artifact_path": str(tmp_path / "gone.log")}, current) is False
    assert reusable({**payload, "ok": False}, current) is False


def test_provenance_environment_does_not_depend_on_a_container(tmp_path):
    """With a configured tag the digest is the same whether the pod is up, down or absent."""
    import subprocess

    ws = tmp_path / "ws"
    ws.mkdir()
    for args in (("init", "-b", "master"), ("config", "user.email", "s@f.test"), ("config", "user.name", "s")):
        subprocess.run(["git", *args], cwd=ws, check=True, capture_output=True)
    (ws / "a.txt").write_text("1\n")
    subprocess.run(["git", "add", "-A"], cwd=ws, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "seed"], cwd=ws, check=True, capture_output=True)

    none = provenance(ws, "master", image_tag="fleet-pod:3")
    alive = provenance(ws, "master", container="fleet-14a0.2", image_tag="fleet-pod:3")
    stopped = provenance(ws, "master", container="gone-1234", image_tag="fleet-pod:3")
    assert none["environment"] == alive["environment"] == stopped["environment"]
    # And the tag actually reaches the digest, rather than every call agreeing by accident.
    assert provenance(ws, "master", image_tag="fleet-pod:4")["environment"] != none["environment"]
    assert none["clean"] is True
