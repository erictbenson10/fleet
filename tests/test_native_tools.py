"""`PodSpec.native_tools` reaches the claude-code command line and nothing else does (fleet#302).

The ultrareview review stage fans out through Claude Code's own Agent tool. That
tool is granted per stage, by name, through an allowlist a workflow file cannot
widen — the review pod stays read-only end to end, subagents included.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from fleet.config import ClaudeCodeConfig, load
from fleet.findings import BLOCKING, NIT, WARN, blocking, parse_findings
from fleet.harness.claude_code import ClaudeCodeHarness
from fleet.reconcile import Reconcile
from fleet.workflow import NATIVE_TOOLS_ALLOWED, PodSpec, load_workflow

ROOT = Path(__file__).resolve().parents[1]


def _cmd(**kwargs) -> list[str]:
    harness = ClaudeCodeHarness(ClaudeCodeConfig(), **kwargs)
    return harness.command(Path("/tmp/task.md"), SimpleNamespace(served_name="", endpoint=""), Path("/tmp/mcp.json"))


def test_default_command_line_is_unchanged_without_native_tools() -> None:
    cmd = _cmd()
    assert cmd[cmd.index("--tools") + 1] == "Read,Glob,Grep"
    assert cmd[cmd.index("--allowedTools") + 1] == "Read,Glob,Grep,mcp__fleet__*"


def test_agent_is_appended_to_both_tool_flags_and_fleet_mcp_stays_last() -> None:
    cmd = _cmd(native_tools=["Agent", "Agent"])
    assert cmd[cmd.index("--tools") + 1] == "Read,Glob,Grep,Agent"
    assert cmd[cmd.index("--allowedTools") + 1] == "Read,Glob,Grep,Agent,mcp__fleet__*"
    assert "--restricted" in cmd


@pytest.mark.parametrize("tool", ["Bash", "Edit", "Write", "NotebookEdit", "WebFetch", "default", "Agent,Bash"])
def test_workflow_load_rejects_every_tool_that_could_write_or_execute(tool: str) -> None:
    with pytest.raises(ValidationError, match="native_tools"):
        PodSpec(native_tools=[tool])


def test_allowlist_is_read_only_tools_only() -> None:
    assert NATIVE_TOOLS_ALLOWED == frozenset({"Agent", "WebSearch"})


@pytest.mark.parametrize("name", ["bugfix", "feature"])
def test_shipped_review_stages_keep_one_reviewer_and_normal_budgets(name: str) -> None:
    cfg = load(ROOT / "config.example.yaml")
    spec = load_workflow(ROOT / "workflows" / f"{name}.yaml", cfg)
    review = spec.stage("review")
    assert review is not None and review.pod is not None
    assert not review.pod.native_tools
    assert review.pod.call_tokens is None
    assert review.pod.prompt == "prompts/critic.md"
    assert (ROOT / review.pod.prompt).is_file()
    assert review.pod.read_only is True
    assert review.pod.effort == "xhigh"
    assert review.pod.dsh is not None
    assert review.pod.dsh.subagents == 0
    assert review.pod.dsh.native_bash is False
    assert "review.verdict" in review.pod.tools
    # The gate downstream is untouched: same verdict map, same hold budget.
    assert review.verdicts == {"approved": "merge", "held": "fix", "advisory": "park"}
    assert review.max_holds == 2
    assert cfg.review_routing.paid_run_tokens >= cfg.review_routing.paid_call_tokens
    assert cfg.review_routing.paid_run_tokens == 300_000
    assert cfg.review_routing.paid_day_tokens == 600_000


def test_default_critic_passes_native_tools_to_the_claude_harness() -> None:
    cfg = load(ROOT / "config.example.yaml")
    reconciler = Reconcile.__new__(Reconcile)
    reconciler.cfg = cfg
    attempt = SimpleNamespace(id="a1")
    pod = PodSpec(harness="claude-code", read_only=True, native_tools=["Agent"])
    harness = Reconcile._default_critic(reconciler, attempt, pod)
    assert isinstance(harness, ClaudeCodeHarness)
    assert harness.read_only is True
    assert list(harness.native_tools) == ["Agent"]


SAMPLE_REPORT = """Verdict: HOLD
Fixes the issue: partial — the second mount is still there
Findings:
- [BLOCKING] client/src/x.tsx:42 — button rendered twice (CONFIRMED: two mounts on route change)
- [WARN] mcp/tools/foo.py:10 — error path swallowed (PLAUSIBLE: only under cold cache)
- [NIT] ingest/lib/a.py:5 — reuse safe_int instead
Coverage: 12/12 angles, 9 candidates, 3 verified, 6 refuted, sweep 0; fan-out
VERDICT: HOLD"""


def test_ultrareview_report_shape_parses_into_the_critic_contract() -> None:
    """The prompt's output contract must stay byte-compatible with `findings.py`."""
    findings = parse_findings(SAMPLE_REPORT)
    assert [f.severity for f in findings] == [BLOCKING, WARN, NIT]
    assert [f.location for f in findings] == ["client/src/x.tsx:42", "mcp/tools/foo.py:10", "ingest/lib/a.py:5"]
    assert [f.location for f in blocking(findings)] == ["client/src/x.tsx:42"]
    assert SAMPLE_REPORT.splitlines()[-1] == "VERDICT: HOLD"
