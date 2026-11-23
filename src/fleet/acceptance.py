"""Durable task plans. A plan describes acceptance; it never proves acceptance."""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Text = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1, max_length=2000)]
Items = Annotated[list[Text], Field(min_length=1, max_length=20)]
PLAN_TOOL = "task.plan"
PLAN_EVIDENCE = "acceptance-plan"


class AcceptancePlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_behavior: Text
    reproduction: Text
    checks: Items
    scope: Items
    risks: Text


def render_plan(plan: dict | None) -> str:
    if not plan:
        return ""
    parsed = AcceptancePlan.model_validate(plan)
    return "\n".join([
        "## Acceptance plan", "",
        "This is the planned contract, not a claim that checks passed.", "",
        f"Expected behavior: {parsed.expected_behavior}", "",
        f"Reproduction / new feature scenario: {parsed.reproduction}", "",
        "Checks:", *[f"- {check}" for check in parsed.checks], "",
        "Scope:", *[f"- {path}" for path in parsed.scope], "",
        f"Risks and boundaries: {parsed.risks}", "",
    ])
