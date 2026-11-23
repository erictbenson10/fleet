"""Deploy eligibility must also guard entry to Gitea's concurrency group.

Gitea 1.26 evaluates job concurrency before the runner evaluates the job's if.
Joining a group cancels its Waiting/Blocked jobs even with cancel-in-progress
false, so a skipped PR job must never enter the production deployment group.
"""

import ast
import re
from pathlib import Path

import pytest
import yaml

WORKFLOW = yaml.safe_load((Path(__file__).parents[1] / ".gitea/workflows/ci.yml").read_text())
DEPLOY = WORKFLOW["jobs"]["deploy"]


def evaluate(expression, context):
    """Evaluate the YAML's actual equality/and/or/format expressions safely."""
    expression = expression.removeprefix("${{").removesuffix("}}").strip()
    expression = re.sub(r"(?:github|needs)\.[\w.-]+", lambda match: repr(context[match[0]]), expression)
    expression = expression.replace("&&", " and ").replace("||", " or ")

    def visit(node):
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], ast.Eq):
            return visit(node.left) == visit(node.comparators[0])
        if isinstance(node, ast.BoolOp):
            result = visit(node.values[0])
            for value in node.values[1:]:
                result = (result and visit(value)) if isinstance(node.op, ast.And) else (result or visit(value))
            return result
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "format":
            return visit(node.args[0]).format(*(visit(arg) for arg in node.args[1:]))
        raise AssertionError(f"Unsupported workflow expression: {ast.dump(node)}")

    return visit(ast.parse(expression, mode="eval").body)


def group(context):
    raw = DEPLOY["concurrency"]["group"]
    return evaluate(raw, context) if raw.startswith("${{") else raw


def context(event="push", ref="refs/heads/master", result="success", run="10"):
    return {
        "github.event_name": event,
        "github.ref": ref,
        "needs.fleet-ci.result": result,
        "github.run_id": run,
    }


@pytest.mark.parametrize("event", ["push", "pull_request", "workflow_dispatch"])
@pytest.mark.parametrize("ref", ["refs/heads/master", "refs/heads/feature", "refs/pull/215/head"])
@pytest.mark.parametrize("result", ["success", "failure", "cancelled", "skipped", "waiting", ""])
def test_only_eligible_deploys_join_the_shared_group(event, ref, result):
    current = context(event, ref, result)
    eligible = event == "push" and ref == "refs/heads/master" and result == "success"
    assert bool(evaluate(DEPLOY["if"], current)) is eligible
    assert (group(current) == "fleet-deploy") is eligible
    if not eligible:
        # Ineligible runs cannot cancel another skipped run either: otherwise
        # a PR whose real tests passed ends with a cancelled combined status.
        assert group(current) != group({**current, "github.run_id": "11"})


def test_eligible_pushes_keep_one_deployment_exclusion_without_running_cancellation():
    assert DEPLOY["needs"] == ["fleet-ci"]
    assert group(context(run="10")) == group(context(run="11")) == "fleet-deploy"
    assert DEPLOY["concurrency"]["cancel-in-progress"] is False


def test_raw_concurrency_fits_gitea_database_column():
    # Gitea persists yaml.Marshal(RawConcurrency), including both keys and
    # newlines, in a varchar(255). Measuring only the group misses that cost.
    block = DEPLOY["concurrency"]
    raw = yaml.safe_dump(block, sort_keys=False, width=1_000_000)
    assert len(raw.encode()) <= 255
