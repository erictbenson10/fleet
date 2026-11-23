"""Incomplete or indiscriminately approving/holding reviews cannot pass the gate."""

import copy
import json

import pytest
from click.testing import CliRunner

from fleet.cli import cli
from fleet.review_benchmark import score_benchmark

CASES = {"cases": [
    {"id": "auth", "defects": [{"id": "cross-tenant-read", "severity": "critical"}]},
    {"id": "safe", "defects": []},
]}
RESULTS = {"model": "local-candidate", "prompt_version": "critic@test", "reviews": [
    {"case_id": "auth", "verdict": "held", "detected_defects": ["cross-tenant-read"]},
    {"case_id": "safe", "verdict": "approved", "detected_defects": []},
]}


def test_complete_review_passes():
    report = score_benchmark(CASES, RESULTS)
    assert report["passed"] is True
    assert report["defect_recall"] == 1
    assert report["false_approval_rate"] == report["false_hold_rate"] == 0


def test_false_approval_fails_even_when_the_defect_is_mentioned():
    results = copy.deepcopy(RESULTS)
    results["reviews"][0]["verdict"] = "approved"
    report = score_benchmark(CASES, results)
    assert report["passed"] is False
    assert report["false_approvals"] == ["auth"]
    assert report["false_approval_rate"] == 1


def test_holding_without_finding_the_critical_bug_fails():
    results = copy.deepcopy(RESULTS)
    results["reviews"][0]["detected_defects"] = []
    report = score_benchmark(CASES, results)
    assert report["passed"] is False
    assert report["critical_misses"] == ["auth/cross-tenant-read"]
    assert report["defect_recall"] == 0


def test_holding_everything_fails():
    results = copy.deepcopy(RESULTS)
    results["reviews"][1]["verdict"] = "held"
    assert score_benchmark(CASES, results)["false_hold_rate"] == 1
    assert score_benchmark(CASES, results)["passed"] is False


@pytest.mark.parametrize("change", ["missing", "duplicate", "unknown", "duplicate-defect", "bad-verdict"])
def test_malformed_or_partial_results_are_rejected(change):
    results = copy.deepcopy(RESULTS)
    if change == "missing":
        results["reviews"].pop()
    elif change == "duplicate":
        results["reviews"].append(results["reviews"][0])
    elif change == "unknown":
        results["reviews"][0]["detected_defects"] = ["made-up"]
    elif change == "duplicate-defect":
        results["reviews"][0]["detected_defects"] *= 2
    else:
        results["reviews"][0]["verdict"] = "looks good"
    with pytest.raises(ValueError):
        score_benchmark(CASES, results)


@pytest.mark.parametrize("index", [0, 1])
def test_one_sided_corpus_cannot_qualify_a_reviewer(index):
    report = score_benchmark({"cases": [CASES["cases"][index]]}, {
        **RESULTS, "reviews": [RESULTS["reviews"][index]],
    })
    assert report["passed"] is False


def test_cli_is_offline_and_returns_failure_on_a_missed_defect(tmp_path):
    cases = tmp_path / "cases.json"
    results = tmp_path / "results.json"
    cases.write_text(json.dumps(CASES))
    results.write_text(json.dumps(RESULTS))
    runner = CliRunner()
    assert runner.invoke(cli, ["review-benchmark", str(cases), str(results)]).exit_code == 0
    broken = copy.deepcopy(RESULTS)
    broken["reviews"][0]["detected_defects"] = []
    results.write_text(json.dumps(broken))
    result = runner.invoke(cli, ["review-benchmark", str(cases), str(results)])
    assert result.exit_code == 1
    assert json.loads(result.output)["critical_misses"] == ["auth/cross-tenant-read"]
