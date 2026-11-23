"""Score independently labelled review cases; never infer truth from approvals."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Identifier = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]


class Defect(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: Identifier
    severity: Literal["critical", "high", "medium", "low"]


class Case(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: Identifier
    defects: list[Defect]


class Review(BaseModel):
    model_config = ConfigDict(extra="forbid")
    case_id: Identifier
    verdict: Literal["approved", "held", "advisory"]
    detected_defects: list[Identifier]


class Benchmark(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cases: Annotated[list[Case], Field(min_length=1)]


class Results(BaseModel):
    model_config = ConfigDict(extra="forbid")
    model: Identifier
    prompt_version: Identifier
    reviews: list[Review]


def score_benchmark(cases: dict, results: dict) -> dict:
    benchmark = Benchmark.model_validate(cases)
    candidate = Results.model_validate(results)
    expected = {case.id: case for case in benchmark.cases}
    actual = {review.case_id: review for review in candidate.reviews}
    if len(expected) != len(benchmark.cases) or len(actual) != len(candidate.reviews):
        raise ValueError("duplicate case IDs or reviews")
    if expected.keys() != actual.keys():
        raise ValueError(f"case mismatch: missing={sorted(expected.keys() - actual.keys())}, "
                         f"unexpected={sorted(actual.keys() - expected.keys())}")
    missed, critical_missed, false_approvals, false_holds = [], [], [], []
    detected = total = clean = defective = 0
    for case_id, case in expected.items():
        review = actual[case_id]
        defects = {defect.id: defect for defect in case.defects}
        found = set(review.detected_defects)
        if len(defects) != len(case.defects) or len(found) != len(review.detected_defects):
            raise ValueError(f"{case_id}: duplicate defect IDs")
        if found - defects.keys():
            raise ValueError(f"{case_id}: unknown defect IDs {sorted(found - defects.keys())}")
        total += len(defects)
        detected += len(found)
        if defects:
            defective += 1
            if review.verdict == "approved":
                false_approvals.append(case_id)
        else:
            clean += 1
            if review.verdict != "approved":
                false_holds.append(case_id)
        for defect_id, defect in defects.items():
            if defect_id not in found:
                label = f"{case_id}/{defect_id}"
                missed.append(label)
                if defect.severity == "critical":
                    critical_missed.append(label)
    return {
        "model": candidate.model, "prompt_version": candidate.prompt_version,
        "cases": len(expected), "defective_cases": defective, "clean_cases": clean,
        "defects": total, "detected_defects": detected,
        "defect_recall": detected / total if total else None,
        "false_approval_rate": len(false_approvals) / defective if defective else None,
        "false_hold_rate": len(false_holds) / clean if clean else None,
        "missed_defects": missed, "critical_misses": critical_missed,
        "false_approvals": false_approvals, "false_holds": false_holds,
        # Both safe and defective controls are necessary: approve-everything
        # and hold-everything must never qualify a reviewer for autonomy.
        "passed": bool(clean and defective and not missed and not false_approvals and not false_holds),
    }
