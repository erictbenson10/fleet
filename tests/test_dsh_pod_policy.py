"""Per-stage dsh knobs and `pod.effort` actually reach the generated home."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from fleet.sentinel import DSH_BASH_ID, DSH_COMPACTION_ID, DSH_PROFILE, Sentinel
from fleet.workflow import DshPodConfig, PodSpec, load_workflow

pytest_plugins = ["test_sentinel"]


@pytest.mark.parametrize("capacity,window,expected", [(262144, 32768, 32768), (16384, 32768, 16384)])
async def test_workflow_context_window_is_bounded_by_the_leased_model(sentinel_env, capacity, window, expected):
    s = sentinel_env["sentinel"]
    s._pod = PodSpec(dsh=DshPodConfig(context_window=window))
    model = sentinel_env["model"].model_copy(update={"ctx_tokens": capacity})
    assert s._dsh_model_entry(model).get("contextWindow") == expected


@pytest.mark.parametrize("invalid", [0, -1, True, 1.5, "32768"])
def test_context_window_requires_a_positive_integer(invalid):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        DshPodConfig(context_window=invalid)


async def test_uitest_config_carries_early_compaction_and_no_subagents(sentinel_env):
    s = sentinel_env["sentinel"]
    path = Path(__file__).resolve().parents[1] / "workflows" / "uitest.yaml"
    s._pod = load_workflow(path, s.cfg).stage("fix").pod
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, sentinel_env["model"])).read_text())
    provider = settings["llm-pi-ai"]["providers"][settings["agent-default-model"]["provider"]]
    assert provider["models"][0].get("contextWindow") == 32768
    assert provider["reasoning"] == "low"
    patch = yaml.safe_load((ws.dsh_home / "profiles" / DSH_PROFILE / "cordis.patch.yml").read_text())
    by_id = {row["id"]: row for row in patch if isinstance(row, dict) and "id" in row}
    assert by_id[DSH_COMPACTION_ID]["config"] == {
        "auto": True, "thresholdRatio": 0.75, "retainTokens": 4096, "maxTokens": 8192,
    }
    assert by_id["tool-subagent"]["disabled"] is True
    assert by_id["tool-subagent-fork"]["disabled"] is True
    instructions = by_id["agent-instructions"]["config"]
    assert instructions["instructionFileCandidates"] == ["AGENTS.md"]
    assert instructions["maxBytes"] == 65536
    assert "localInstructionFileCandidates" not in instructions


@pytest.mark.parametrize("extra,expected", [([], ["AGENTS.md"]),
    (["POLICY.md", "AGENTS.md"], ["AGENTS.md", "POLICY.md"])])
async def test_extra_instruction_files_preserve_agent_rules_and_operator_config(sentinel_env, extra, expected):
    s = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    path = ws.dsh_home / "profiles" / DSH_PROFILE / "cordis.patch.yml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump([{"id": "agent-instructions", "config": {
        "maxBytes": 48000, "localInstructionFileCandidates": ["AGENTS.local.md"],
        "projectRootMarkers": [".git", ".project"],
    }}]))
    s.write_dsh_policy_patch(ws, DSH_PROFILE, PodSpec(dsh=DshPodConfig(extra_instruction_files=extra)))
    patch = yaml.safe_load(path.read_text())
    assert patch == [{"id": "agent-instructions", "config": {
        "maxBytes": 48000, "localInstructionFileCandidates": ["AGENTS.local.md"],
        "projectRootMarkers": [".git", ".project"], "instructionFileCandidates": expected,
    }}]


@pytest.mark.parametrize("invalid", ["", ".", "..", "../RULES.md", "/RULES.md", "sub/RULES.md", "sub\\RULES.md"])
def test_extra_instruction_files_require_plain_filenames(invalid):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        DshPodConfig(extra_instruction_files=[invalid])


@pytest.mark.parametrize("workflow", ["bugfix", "feature"])
async def test_code_workflows_keep_default_instruction_discovery(sentinel_env, workflow):
    s = sentinel_env["sentinel"]
    path = Path(__file__).resolve().parents[1] / "workflows" / f"{workflow}.yaml"
    s._pod = load_workflow(path, s.cfg).stage("fix").pod
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    await s.write_dsh_home(ws, attempt, sentinel_env["model"])
    patch = yaml.safe_load((ws.dsh_home / "profiles" / DSH_PROFILE / "cordis.patch.yml").read_text())
    assert all(row.get("id") != "agent-instructions" for row in patch)


@pytest.mark.parametrize("profile,binary,limits,expected", [
    (DSH_PROFILE, "/source/dsh", {"vision": 4}, 4),
    (DSH_PROFILE, "/source/dsh", {"vision": 4, "vision@a": 2}, 2),
    (DSH_PROFILE, "/source/dsh", {"unrelated": 4}, None),
    (DSH_PROFILE, "", {"vision": 4}, None),
    ("tui", "/source/dsh", {"vision": 4}, None),
])
async def test_serving_image_limit_reaches_only_configured_source_headless_route(
    sentinel_env, profile, binary, limits, expected,
) -> None:
    s = sentinel_env["sentinel"]
    s.cfg.harness.dsh.headless_bin = binary
    s.cfg.harness.dsh.headless_max_request_images = limits
    model = sentinel_env["model"].model_copy(update={"name": "vision@a", "group_name": "vision"})
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    path = await s.write_dsh_home(ws, attempt, model, profile=profile)
    settings = yaml.safe_load(path.read_text())
    provider = settings["llm-pi-ai"]["providers"][settings["agent-default-model"]["provider"]]
    assert provider.get("maxRequestImages") == expected


@pytest.mark.parametrize("value", [0, -1, 1.5, True, "4", 2**53])
def test_serving_image_limit_rejects_invalid_operator_config(value):
    from pydantic import ValidationError

    from fleet.config import DshConfig

    with pytest.raises(ValidationError):
        DshConfig(headless_max_request_images={"vision": value})


@pytest.mark.parametrize("workflow", ["bugfix", "feature"])
async def test_main_reviewer_selects_xhigh_in_generated_settings_and_ledger(sentinel_env, workflow) -> None:
    s: Sentinel = sentinel_env["sentinel"]
    run, attempt, model = sentinel_env["run"], sentinel_env["attempt"], sentinel_env["model"]
    path = Path(__file__).resolve().parents[1] / "workflows" / f"{workflow}.yaml"
    s._pod = load_workflow(path, s.cfg).stage("review").pod
    assert s.cfg.harness.effort == "medium"
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, model, allow_subagents=False)).read_text())
    provider = settings["llm-pi-ai"]["providers"][settings["agent-default-model"]["provider"]]
    assert provider["reasoning"] == "xhigh"
    assert provider["models"][0]["reasoningEfforts"]["xhigh"] == "xhigh"
    assert (await sentinel_env["store"].get_attempt(attempt.id)).effort == "xhigh"
    patch = yaml.safe_load((ws.dsh_home / "profiles" / DSH_PROFILE / "cordis.patch.yml").read_text())
    by_id = {row["id"]: row for row in patch if isinstance(row, dict) and "id" in row}
    assert by_id["tool-subagent"]["disabled"] is True
    assert by_id["tool-subagent-fork"]["disabled"] is True


async def test_pod_effort_overrides_harness_effort_in_settings_yaml(sentinel_env) -> None:
    s: Sentinel = sentinel_env["sentinel"]
    run, attempt, model = sentinel_env["run"], sentinel_env["attempt"], sentinel_env["model"]
    s._pod = PodSpec(effort="low")
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, model)).read_text())
    route = settings["agent-default-model"]["provider"]
    assert settings["llm-pi-ai"]["providers"][route]["reasoning"] == "low"
    assert (await sentinel_env["store"].get_attempt(attempt.id)).effort == "low"


async def test_dsh_policy_disables_compaction_bash_and_subagents(sentinel_env) -> None:
    s: Sentinel = sentinel_env["sentinel"]
    run, attempt, model = sentinel_env["run"], sentinel_env["attempt"], sentinel_env["model"]
    s._pod = PodSpec(dsh=DshPodConfig(compaction=False, subagents=0, native_bash=False))
    ws = await s.provision(run, attempt, branch=attempt.branch)
    await s.write_dsh_home(ws, attempt, model)
    patch = yaml.safe_load((ws.dsh_home / "profiles" / DSH_PROFILE / "cordis.patch.yml").read_text())
    by_id = {row["id"]: row for row in patch if isinstance(row, dict) and "id" in row}
    assert by_id[DSH_COMPACTION_ID]["config"]["auto"] is False
    assert by_id[DSH_BASH_ID]["disabled"] is True
    assert by_id["tool-subagent"]["disabled"] is True
    assert by_id["tool-subagent-fork"]["disabled"] is True


async def test_ultrareview_subagent_cap_does_not_disable_the_plugin(sentinel_env) -> None:
    """The Qwen clone of ultrareview needs `subagent`; cap 2 is not a disable."""
    s: Sentinel = sentinel_env["sentinel"]
    run, attempt, model = sentinel_env["run"], sentinel_env["attempt"], sentinel_env["model"]
    s._pod = PodSpec(dsh=DshPodConfig(subagents=2, native_bash=False, compaction=True))
    ws = await s.provision(run, attempt, branch=attempt.branch)
    await s.write_dsh_home(ws, attempt, model)
    patch = yaml.safe_load((ws.dsh_home / "profiles" / DSH_PROFILE / "cordis.patch.yml").read_text())
    by_id = {row["id"]: row for row in patch if isinstance(row, dict) and "id" in row}
    assert "tool-subagent" in by_id
    assert by_id["tool-subagent"].get("disabled") is not True
    assert DSH_COMPACTION_ID not in by_id
    assert by_id[DSH_BASH_ID]["disabled"] is True


async def test_pod_knobs_cannot_reenable_a_single_reviewer_harness(sentinel_env) -> None:
    """The critic's no-delegation policy survives a subagent-capable pod config."""
    s: Sentinel = sentinel_env["sentinel"]
    run, attempt, model = sentinel_env["run"], sentinel_env["attempt"], sentinel_env["model"]
    s._pod = PodSpec(dsh=DshPodConfig(subagents=2))
    ws = await s.provision(run, attempt, branch=attempt.branch)
    await s.write_dsh_home(ws, attempt, model, allow_subagents=False)
    patch = yaml.safe_load((ws.dsh_home / "profiles" / DSH_PROFILE / "cordis.patch.yml").read_text())
    by_id = {row["id"]: row for row in patch if isinstance(row, dict) and "id" in row}
    assert by_id["tool-subagent"]["disabled"] is True
    assert by_id["tool-subagent-fork"]["disabled"] is True


@pytest.mark.parametrize("capacity,expected", [(262144, 262144), (131072, 131072)])
async def test_open_design_uses_fleet_context_window_in_runtime_settings(sentinel_env, capacity, expected):
    s = sentinel_env["sentinel"]
    path = Path(__file__).resolve().parents[1] / "workflows" / "open-design.yaml"
    s._pod = load_workflow(path, s.cfg).stage("fix").pod
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    model = sentinel_env["model"].model_copy(update={"ctx_tokens": capacity})
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, model, profile="open-design")).read_text())
    provider = settings["llm-pi-ai"]["providers"][settings["agent-default-model"]["provider"]]
    assert provider["models"][0]["contextWindow"] == expected
    # sentinel_env uses a 2k reservation for its small fake model. Compare the
    # workflow against production defaults, not that fixture override.
    from fleet.config import ModelPlaneConfig

    assert s._pod.dsh.context_window == ModelPlaneConfig().reserve_for("fix") == 262144
