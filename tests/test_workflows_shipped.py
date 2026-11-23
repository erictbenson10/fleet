"""Every shipped workflow validates — the check CI used to miss (#136).

fleetd loads and validates every file in `workflows/` at startup and refuses
to start on an invalid one, but CI never looked at those files: the lint step
is ruff, which does not open a `.yaml`. So a typo'd stage id, a bad `${...}`
interpolation, or plain broken YAML could merge green and only surface when
someone restarted the daemon — at which point fleetd would not come up, with
no obvious link back to the PR that caused it.

These tests run in the existing pytest job and need no new tooling. Every
workflow file is walked and loaded through `fleet.workflow.load_workflow`
against `config.example.yaml` (the config a node copies) — the exact call
fleetd makes at startup — so they fail on precisely the class of breakage
that stops the daemon. The two extra assertions are invariants the schema
cannot see: the loop looks the implementation stage up by id `fix`, and
`labels.trigger` is the authority on what may start a run.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from fleet.config import load
from fleet.workflow import WorkflowSpec, load_workflow

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / "workflows"
EXAMPLE = ROOT / "config.example.yaml"

# The extensions fleetd loads at startup (src/fleet/daemon.py) — any of them
# can stop the daemon, so any of them must validate in CI.
EXTENSIONS = (".yaml", ".yml", ".json")

WORKFLOW_FILES = sorted(p for p in WORKFLOWS.iterdir() if p.is_file() and p.suffix.lower() in EXTENSIONS)

#: Workflows that are intentionally off: their labels are NOT in the example
#: config's `labels.trigger` on purpose. `labels.trigger` is the authority on
#: what may start a run, so such a workflow ships dark (#100). To ship a
#: workflow dark, add it here; a label that is neither routed nor listed is
#: almost certainly a typo, and fails here instead of silently never
#: triggering.
DARK = {
    "feature": {"type:feature"},
    "consolidate": {"type:consolidation"},
}


@pytest.fixture(scope="module")
def cfg():
    return load(EXAMPLE)


def test_the_workflows_directory_is_not_empty() -> None:
    """A glob that matched nothing would pass every check below on an empty dir."""
    assert WORKFLOW_FILES, f"no workflow files found in {WORKFLOWS}"


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=lambda p: p.name)
def test_shipped_workflow_validates_against_the_example_config(cfg, path: Path) -> None:
    """`load_workflow(path, cfg)` is the exact call fleetd makes at startup.

    Broken YAML, a missing required field, and a `${...}` reference into a
    config key that does not exist all raise here instead of at the next
    `systemctl restart fleetd`.
    """
    spec = load_workflow(path, cfg)
    assert spec.name


def test_every_code_workflow_declares_a_fix_stage(cfg) -> None:
    """The code executor looks the implementation stage up by id `fix`.

    Meeting, extract and crew executors have their own entry contracts; they
    intentionally do not have a fix stage (introduced after the original PR).

    A typo'd id (`fixx`) validates fine against the schema — the stage model
    only requires `id: str` — but leaves the run with no pod spec and the
    config defaults.
    """
    problems = []
    for path in WORKFLOW_FILES:
        spec = load_workflow(path, cfg)
        if spec.executor == "code" and "fix" not in spec.stage_ids():
            problems.append(f"{path.name}: stages {spec.stage_ids()} have no 'fix'")
    assert not problems, "the loop finds the implementation stage by id 'fix':\n" + "\n".join(problems)


@pytest.mark.parametrize("name", ["bugfix", "feature"])
def test_routine_reviews_stay_single_reviewer_with_normal_budgets(cfg, name):
    """the operator's Sep 11 decision: full Ultrareview is explicit opt-in only.

    Loading the proposed #302 workflows here must fail: they replace the
    ordinary critic with twelve finders and a 1.5M-token stage override.
    """
    spec = load_workflow(WORKFLOWS / f"{name}.yaml", cfg)
    pod = next(stage for stage in spec.stages if stage.id == "review").pod
    assert cfg.review_routing.local_first is True
    assert pod.prompt == "prompts/critic.md"
    assert pod.effort == "xhigh"
    assert not pod.model_dump().get("native_tools")
    assert pod.model_dump().get("call_tokens") is None
    assert pod.dsh is not None and pod.dsh.subagents == 0


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=lambda p: p.name)
def test_trigger_labels_are_routed_or_deliberately_dark(cfg, path: Path) -> None:
    """`labels.trigger` in config is the authority on what may start a run.

    A workflow claiming a label config does not list is skipped with a
    warning, so every shipped label must be routed — or deliberately dark,
    listed in DARK above.
    """
    spec: WorkflowSpec = load_workflow(path, cfg)
    configured = {f"fleet:{a.workflow}" for a in cfg.automations if a.workflow}
    allowed = set(cfg.labels.trigger) | DARK.get(spec.name, set()) | configured
    unrouted = set(spec.trigger.labels) - allowed
    assert not unrouted, (
        f"{path.name}: trigger labels {sorted(unrouted)} are in neither "
        f"labels.trigger ({sorted(cfg.labels.trigger)}) nor the dark list — "
        "a run started with them would be skipped with a warning"
    )
