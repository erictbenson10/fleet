"""Durable progress and the honest partial report for the nightly UI suite (cornerstone/fleet#353).

The 2026-09-13 staging run (7fe9.3) spent 2,465,742 tokens — most of it on the
two Authentik continuation screens at sign-in — and died before it ever posted
the fifteen-scenario table. Nothing was durable, so the run issue was left
silent: a full day of browser work with no result a person could read.

This is the regression suite for what must not be possible again:

* **Persistence.** Every scenario verdict is recorded to disk the moment it is
  made (`uitest.record`), so a token-cap kill, a crash or a restart leaves a
  table that can be published — and a resumed attempt keeps the completed rows.
* **Honesty.** The published table marks never-run scenarios `unexecuted` and
  dependents of a failed one `blocked`. Such a report is *partial*; a partial
  run is never marked done and never closes the run issue.
* **Boundedness.** A scenario that overran its `timeout_s` cannot be recorded
  `pass`; the login continuation recipe in the prompt is bounded, and the tool
  is what enforces the bound.
* **Idempotence.** The report posts at most once per (run, attempt).
* **Secrets.** IdP query strings are masked out of browser results, and
  credential-shaped text is masked out of recorded detail.
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from wp2_support import REPO, make_attempt, make_config, make_origin, make_reconcile, origin_for, seed_model

from fleet.failure import FailureClass
from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.lease import Lease
from fleet.mcp_tools import ToolContext, ToolError
from fleet.model import EventKind, Outcome, State
from fleet.originators.uitest import Scenario, SuiteError, load_suite, render_body
from fleet.reconcile import NEEDS_HUMAN_LABEL, PARKED_EVENT, RETRY_EVENT
from fleet.sentinel import BudgetExceeded, Sentinel

# The new modules are imported inside the tests that need them, not at module
# scope: on the base tree they do not exist, and a collection error would hide
# the real red. Imported inside a test, their absence makes that test fail —
# which is the red the red/green pairing is meant to record.

PROMPT = Path(__file__).resolve().parents[1] / "prompts" / "uitest.md"

#: A small run-issue body with an embedded suite, shaped like the originator's.
SUITE_BODY = """Nightly UI test run for **2026-09-13** against **https://app.staging.example.internal**.

```yaml
- id: login
  read_only: true
  timeout_s: 180
  steps:
  - open the app
- id: map
  read_only: true
  timeout_s: 120
  steps:
  - watch the map
  depends_on:
  - login
- id: search
  read_only: true
  timeout_s: 120
  steps:
  - run a search
  depends_on:
  - login
```
"""


def seed_gitea(body: str = SUITE_BODY, issue: int = 2103, labels: list[str] | None = None) -> FakeGitea:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, issue, "Nightly UI test run", body=body, labels=labels or [])
    return gitea


def tool_ctx(tmp_path: Path, gitea: FakeGitea, *, attempt_id: str = "7fe9.1", issue: int = 2103) -> ToolContext:
    return ToolContext(
        store=None,  # type: ignore[arg-type] - these handlers never write an event themselves
        attempt_id=attempt_id,
        workdir=tmp_path,
        repo=REPO,
        issue=issue,
        gitea=gitea,
    )


# ---------------------------------------------------------- the progress file


def test_progress_round_trips_and_a_resume_keeps_completed_results(tmp_path: Path) -> None:
    from fleet.uitest_report import ensure_report, report_path, save_report

    path = report_path(tmp_path)
    suite = [
        {"id": "login", "timeout_s": 180, "depends_on": []},
        {"id": "map", "timeout_s": 120, "depends_on": ["login"]},
    ]
    first = ensure_report(path, run_id="7fe9", attempt_id="7fe9.1", suite=suite)
    first.record("login", "pass")
    save_report(path, first)

    # A re-leased attempt lands on the same tree with the same id: the
    # completed row survives, the pending one does not get invented, and the
    # run is not done. That is the resume production gives (a cap, an exit, a
    # timeout, a restart all re-lease the same attempt); a *new* attempt number
    # gets a fresh clone, so nothing is carried across attempt numbers.
    second = ensure_report(path, run_id="7fe9", attempt_id="7fe9.1", suite=suite)
    assert second.results["login"].status == "pass"
    assert second.results["map"].status == "unexecuted"
    assert second.attempt == "7fe9.1"
    assert second.finished is False


def test_a_corrupt_progress_file_reads_as_absent(tmp_path: Path) -> None:
    from fleet.uitest_report import ensure_report, load_report, report_path

    path = report_path(tmp_path)
    path.parent.mkdir(parents=True)
    path.write_text("{ not json", encoding="utf-8")
    assert load_report(path) is None
    # And a fresh ensure starts clean rather than crashing on the wreckage.
    report = ensure_report(path, run_id="r", attempt_id="r.1", suite=[{"id": "a", "timeout_s": 60, "depends_on": []}])
    assert report.order == ["a"]


def test_dependency_blocking_is_transitive_and_reversible() -> None:
    from fleet.uitest_report import SuiteReport

    report = SuiteReport(order=["login", "a", "b"], depends_on={"a": ["login"], "b": ["a"]})
    report.record("login", "fail", detail="no sign-in form")
    report.block_dependents()
    assert report.results["a"].status == "blocked"
    assert "login" in report.results["a"].detail
    assert report.results["b"].status == "blocked"
    assert report.is_complete() is False

    # Login recovers: everything downstream goes back to unexecuted.
    report.record("login", "pass")
    report.unblock_dependents()
    assert report.results["a"].status == "unexecuted"
    assert report.results["b"].status == "unexecuted"

    # `a` fails this time: only `b` is blocked, and the chain is transitive.
    report.record("a", "fail")
    report.block_dependents()
    assert report.results["b"].status == "blocked"


def test_a_skipped_scenario_blocks_its_dependents() -> None:
    # A scenario that never ran cannot provide what depends on it: a login
    # whose surface is not there is not a pass, and the suite cannot walk on.
    from fleet.uitest_report import SuiteReport

    report = SuiteReport(order=["login", "map"], depends_on={"map": ["login"]})
    report.record("login", "skipped", detail="no sign-in surface")
    report.block_dependents()
    assert report.results["map"].status == "blocked"


def test_render_marks_unexecuted_and_blocked_and_counts() -> None:
    from fleet.uitest_report import SuiteReport, render_report

    report = SuiteReport(order=["login", "a", "b"], depends_on={"a": ["login"], "b": ["login"]})
    report.record("login", "fail", detail="redirect loop")
    report.block_dependents()
    text = render_report(report, reason="token budget exceeded: 2465742 > 2000000")
    assert "PARTIAL" in text
    assert "token budget exceeded" in text
    assert "| login | fail |" in text
    assert "| a | blocked |" in text
    assert "| b | blocked |" in text
    assert "unexecuted 0" in text
    assert "of 3 scenarios" in text

    # A complete suite renders without the PARTIAL header.
    done = SuiteReport(order=["login"])
    done.record("login", "pass")
    assert "PARTIAL" not in render_report(done)


async def test_publish_is_idempotent_per_run_and_attempt() -> None:
    from fleet.uitest_report import SuiteReport, publish_report

    gitea = seed_gitea()
    report = SuiteReport(order=["login", "map"], depends_on={"map": ["login"]})
    report.record("login", "pass")
    out1 = await publish_report(
        gitea, repo=REPO, issue=2103, report=report, run_id="7fe9", attempt_id="7fe9.1", reason="crashed"
    )
    out2 = await publish_report(
        gitea, repo=REPO, issue=2103, report=report, run_id="7fe9", attempt_id="7fe9.1", reason="crashed"
    )
    comments = gitea.comments_for(REPO, 2103)
    assert out1["published"] is True and out1["existed"] is False
    assert out2["published"] is True and out2["existed"] is True
    assert len(comments) == 1
    assert "fleet:uitest-report run=7fe9 attempt=7fe9.1" in comments[0].body
    assert "unexecuted 1" in comments[0].body

    # A different attempt posts its own report; both survive on the issue.
    out3 = await publish_report(gitea, repo=REPO, issue=2103, report=report, run_id="7fe9", attempt_id="7fe9.2")
    assert out3["existed"] is False
    assert len(gitea.comments_for(REPO, 2103)) == 2


async def test_an_incomplete_report_posts_as_partial_and_a_full_one_as_final() -> None:
    from fleet.uitest_report import SuiteReport, publish_report

    gitea = seed_gitea()
    report = SuiteReport(order=["login", "map"], depends_on={"map": ["login"]})
    report.record("login", "pass")
    await publish_report(gitea, repo=REPO, issue=2103, report=report, run_id="r1", attempt_id="r1.1")
    partial_body = gitea.comments_for(REPO, 2103)[-1].body
    assert "partial" in partial_body and "unexecuted 1" in partial_body

    report.record("map", "pass")
    await publish_report(gitea, repo=REPO, issue=2103, report=report, run_id="r1", attempt_id="r1.2")
    final_body = gitea.comments_for(REPO, 2103)[-1].body
    assert "final" in final_body
    assert "PARTIAL" not in final_body
    assert "unexecuted 0" in final_body


def test_suite_from_body_parses_the_embedded_suite() -> None:
    from fleet.uitest_report import suite_from_body

    scenarios = [
        Scenario(id="login", steps=["open the app"], timeout_s=180),
        Scenario(id="map", steps=["watch the map"], timeout_s=120, depends_on=("login",)),
    ]
    body = render_body(
        target="https://app.staging.example.internal",
        date="2026-09-13",
        scenarios=scenarios,
        skipped=[],
        missing=[],
    )
    assert suite_from_body(body) == [
        {"id": "login", "timeout_s": 180, "depends_on": []},
        {"id": "map", "timeout_s": 120, "depends_on": ["login"]},
    ]
    assert suite_from_body("no yaml here") is None
    assert suite_from_body("```yaml\nnot: [a list\n```") is None


# ------------------------------------------------------- originator validation


def test_load_suite_rejects_unknown_and_cyclic_dependencies(tmp_path: Path) -> None:
    unknown = tmp_path / "unknown.yaml"
    unknown.write_text(
        yaml.safe_dump({"scenarios": [{"id": "a", "steps": ["x"], "depends_on": ["nope"]}]}), encoding="utf-8"
    )
    with pytest.raises(SuiteError, match="unknown scenario"):
        load_suite(unknown)

    cyclic = tmp_path / "cyclic.yaml"
    cyclic.write_text(
        yaml.safe_dump(
            {
                "scenarios": [
                    {"id": "a", "steps": ["x"], "depends_on": ["b"]},
                    {"id": "b", "steps": ["y"], "depends_on": ["a"]},
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(SuiteError, match="cycle"):
        load_suite(cyclic)

    ok = tmp_path / "ok.yaml"
    ok.write_text(
        yaml.safe_dump(
            {
                "scenarios": [
                    {"id": "login", "steps": ["x"]},
                    {"id": "a", "steps": ["y"], "depends_on": ["login"]},
                ]
            }
        ),
        encoding="utf-8",
    )
    loaded = load_suite(ok)
    assert loaded[1].depends_on == ("login",)


def test_the_checked_in_suite_wires_every_scenario_behind_login() -> None:
    # The login scenario is the whole suite's precondition: every other
    # scenario must declare it, or a failed login cannot block them honestly.
    scenarios = load_suite()
    assert len(scenarios) >= 15
    assert scenarios[0].id == "login"
    for scenario in scenarios[1:]:
        assert "login" in scenario.depends_on, f"{scenario.id} does not declare its dependency on login"


# --------------------------------------------------------------- secret masking


def test_mask_auth_query_blanks_idp_params_and_keeps_the_rest() -> None:
    from fleet.mcp_tools.browser_ops import mask_auth_query

    url = "https://app.example.internal/?code=AbC123&state=xyz&map=denver"
    masked = mask_auth_query(url)
    assert "AbC123" not in masked and "xyz" not in masked
    assert "code=***" in masked and "state=***" in masked
    assert "map=denver" in masked
    # A URL without sensitive params is untouched.
    assert mask_auth_query("https://app.example.internal/x?theme=v1") == "https://app.example.internal/x?theme=v1"
    # SAML blobs are the worst offender: a base64 assertion must not reach the model.
    saml = mask_auth_query("https://app.example.internal/cb?SAMLResponse=b9c2dQ%3D%3D&RelayState=home")
    assert "b9c2dQ" not in saml
    assert "SAMLResponse=***" in saml


# ----------------------------------------------------------------- the tools


async def test_unknown_scenario_is_refused(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start

    ctx = tool_ctx(tmp_path, seed_gitea())
    with pytest.raises(ToolError, match="unknown scenario"):
        await uitest_start(ctx, {"scenario": "not-in-suite"})
    with pytest.raises(ToolError, match="unknown scenario"):
        await uitest_record(ctx, {"scenario": "not-in-suite", "status": "pass"})


async def test_a_record_without_a_start_is_refused_for_a_clocked_scenario(tmp_path: Path) -> None:
    # The clock cannot be bypassed by skipping `uitest.start`: a scenario the
    # suite gives a `timeout_s` to has no verdict without a start stamp.
    from fleet.mcp_tools.uitest_ops import uitest_record
    from fleet.uitest_report import load_report, report_path

    ctx = tool_ctx(tmp_path, seed_gitea())
    with pytest.raises(ToolError, match="uitest.start"):
        await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    # And the refusal left no verdict behind.
    stored = load_report(report_path(tmp_path))
    assert stored is not None
    assert all(entry.status == "unexecuted" for entry in stored.results.values())


@pytest.mark.parametrize("dependency_status", ["unexecuted", "fail", "skipped"])
async def test_start_requires_passed_dependencies(tmp_path: Path, dependency_status: str) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path

    ctx = tool_ctx(tmp_path, seed_gitea())
    if dependency_status != "unexecuted":
        await uitest_start(ctx, {"scenario": "login"})
        await uitest_record(ctx, {"scenario": "login", "status": dependency_status})
    with pytest.raises(ToolError, match="dependency login must pass"):
        await uitest_start(ctx, {"scenario": "map"})
    stored = load_report(report_path(tmp_path))
    assert stored is not None
    assert stored.results["map"].started_at is None
    assert stored.results["map"].status == ("unexecuted" if dependency_status == "unexecuted" else "blocked")


async def test_start_preserves_a_completed_scenario(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path

    ctx = tool_ctx(tmp_path, seed_gitea())
    await uitest_start(ctx, {"scenario": "login"})
    await uitest_record(ctx, {"scenario": "login", "status": "pass", "detail": "signed in"})
    before = report_path(tmp_path).read_text()
    with pytest.raises(ToolError, match="already passed"):
        await uitest_start(ctx, {"scenario": "login"})
    assert report_path(tmp_path).read_text() == before
    stored = load_report(report_path(tmp_path))
    assert stored is not None and stored.results["login"].detail == "signed in"


async def test_repeated_start_cannot_reset_the_scenario_clock(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path, save_report

    ctx = tool_ctx(tmp_path, seed_gitea())
    await uitest_start(ctx, {"scenario": "login"})
    stored = load_report(report_path(tmp_path))
    assert stored is not None
    stamp = (datetime.now(UTC) - timedelta(seconds=200)).isoformat()
    stored.results["login"].started_at = stamp
    save_report(report_path(tmp_path), stored)
    await uitest_start(ctx, {"scenario": "login"})
    result = await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    assert result["over_limit"] is True
    assert result["status"] == "fail"


@pytest.mark.parametrize("operation", ["goto", "title"])
async def test_navigation_errors_mask_redirect_credentials(tmp_path: Path, monkeypatch, operation: str) -> None:
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from fleet.mcp_tools import browser_ops

    page = SimpleNamespace(goto=AsyncMock(return_value=None), title=AsyncMock(return_value="Corner"))
    getattr(page, operation).side_effect = RuntimeError(
        'Navigation failed at "https://auth.example/callback?code=private-code&state=private-state&view=map"\n'
        "Call log: password=private-password"
    )
    monkeypatch.setattr(browser_ops, "session_for", AsyncMock(return_value=SimpleNamespace(page=page, where="pod")))
    with pytest.raises(ToolError) as caught:
        await browser_ops.browser_open(tool_ctx(tmp_path, seed_gitea()), {"url": "https://app.example"})
    message = str(caught.value)
    assert "Navigation failed" in message and "view=map" in message
    assert "code=***" in message and "state=***" in message
    assert "private-" not in message


async def test_record_enforces_the_scenario_timeout(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path, save_report

    ctx = tool_ctx(tmp_path, seed_gitea())
    await uitest_start(ctx, {"scenario": "login"})
    # Rewind the scenario's clock past its 180 s limit: it has overrun.
    report = load_report(report_path(tmp_path))
    assert report is not None
    report.results["login"].started_at = (datetime.now(UTC) - timedelta(seconds=200)).isoformat()
    save_report(report_path(tmp_path), report)

    out = await uitest_record(ctx, {"scenario": "login", "status": "pass", "detail": "signed in"})
    assert out["status"] == "fail", "a scenario over its timeout_s cannot be recorded pass"
    assert out["over_limit"] is True
    stored = load_report(report_path(tmp_path))
    assert stored is not None
    assert "over limit" in stored.results["login"].detail


async def test_an_over_limit_login_fails_and_blocks_the_suite(tmp_path: Path) -> None:
    # The bounded continuation, enforced at the boundary that matters: however
    # many Continue screens the model clicked, a login over its clock is a
    # fail, and the suite behind it is recorded as blocked, not re-run.
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path, save_report

    ctx = tool_ctx(tmp_path, seed_gitea())
    await uitest_start(ctx, {"scenario": "login"})
    report = load_report(report_path(tmp_path))
    assert report is not None
    report.results["login"].started_at = (datetime.now(UTC) - timedelta(seconds=200)).isoformat()
    save_report(report_path(tmp_path), report)

    out = await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    assert out["status"] == "fail"
    assert out["complete"] is False
    assert out["counts"].get("blocked") == 2
    stored = load_report(report_path(tmp_path))
    assert stored is not None
    assert stored.results["map"].status == "blocked"
    assert stored.results["search"].status == "blocked"


async def test_the_report_tool_publishes_the_table_idempotently(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_report, uitest_start

    gitea = seed_gitea()
    ctx = tool_ctx(tmp_path, gitea)
    await uitest_start(ctx, {"scenario": "login"})
    await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    out1 = await uitest_report(ctx, {"summary": "stopped for the night"})
    out2 = await uitest_report(ctx, {"summary": "stopped for the night"})
    comments = gitea.comments_for(REPO, 2103)
    assert out1["existed"] is False and out2["existed"] is True
    assert len(comments) == 1
    body = comments[0].body
    assert "| login | pass |" in body
    assert "unexecuted 2" in body
    assert "PARTIAL" in body
    assert "stopped for the night" in body


async def test_resume_keeps_completed_results_on_release(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_report, uitest_start
    from fleet.uitest_report import load_report, report_path

    gitea = seed_gitea()
    first = tool_ctx(tmp_path, gitea, attempt_id="7fe9.1")
    await uitest_start(first, {"scenario": "login"})
    await uitest_record(first, {"scenario": "login", "status": "pass"})

    # Process restart: the released attempt is re-leased onto the same tree
    # with the same id. (A new attempt number would get a fresh clone — the
    # resume the issue requires is same-attempt, not cross-attempt.)
    second = tool_ctx(tmp_path, gitea, attempt_id="7fe9.1")
    await uitest_start(second, {"scenario": "map"})
    await uitest_record(second, {"scenario": "map", "status": "pass"})
    out = await uitest_report(second, {})

    stored = load_report(report_path(tmp_path))
    assert stored is not None
    assert stored.results["login"].status == "pass", "the resumed run lost a completed scenario"
    assert stored.results["map"].status == "pass"
    assert stored.attempt == "7fe9.1"
    assert out["existed"] is False
    body = gitea.comments_for(REPO, 2103)[-1].body
    assert "| login | pass |" in body and "| map | pass |" in body


async def test_record_masks_credential_shapes_in_detail(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path

    ctx = tool_ctx(tmp_path, seed_gitea())
    await uitest_start(ctx, {"scenario": "login"})
    await uitest_record(ctx, {"scenario": "login", "status": "fail", "detail": "form said password=hunter2 was wrong"})
    stored = load_report(report_path(tmp_path))
    assert stored is not None
    assert "hunter2" not in stored.results["login"].detail
    assert "password=***" in stored.results["login"].detail


async def test_a_manual_run_without_an_embedded_suite_still_records(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_report, uitest_start

    gitea = seed_gitea(body="no suite embedded here", issue=77)
    ctx = tool_ctx(tmp_path, gitea, issue=77)
    await uitest_start(ctx, {"scenario": "login"})
    out = await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    assert out["complete"] is True
    await uitest_start(ctx, {"scenario": "map"})
    await uitest_record(ctx, {"scenario": "map", "status": "pass"})
    rep = await uitest_report(ctx, {})
    assert rep["published"] is True
    assert "| login | pass |" in gitea.comments_for(REPO, 77)[0].body


async def test_initial_report_counts_every_scenario_and_caches_the_suite(tmp_path: Path, monkeypatch) -> None:
    from unittest.mock import AsyncMock

    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path

    gitea = seed_gitea()
    ctx = tool_ctx(tmp_path, gitea)
    await uitest_start(ctx, {"scenario": "login"})
    stored = load_report(report_path(tmp_path))
    assert stored is not None and stored.counts()["unexecuted"] == 3
    read = AsyncMock(side_effect=RuntimeError("forge unavailable"))
    monkeypatch.setattr(gitea, "get_issue", read)
    await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    read.assert_not_called()


async def test_start_returns_exact_current_case_after_restart_without_forge(tmp_path: Path, monkeypatch) -> None:
    from unittest.mock import AsyncMock

    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path

    body = SUITE_BODY.replace("  - watch the map", """  - wait for the first paint
  expect:
  - the Mapbox canvas has drawn content
  - no invalid access token or failed-to-load-map message
  hints:
    canvas: canvas.mapboxgl-canvas
  note: Observe the existing map; no navigation is needed.""")
    gitea = seed_gitea(body)
    ctx = tool_ctx(tmp_path, gitea)
    await uitest_start(ctx, {"scenario": "login"})
    await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    read = AsyncMock(side_effect=RuntimeError("forge unavailable"))
    monkeypatch.setattr(gitea, "get_issue", read)
    resumed = tool_ctx(tmp_path, gitea)
    out = await uitest_start(resumed, {"scenario": "map"})
    assert out["spec"] == {
        "id": "map", "read_only": True, "timeout_s": 120, "depends_on": ["login"],
        "steps": ["wait for the first paint"],
        "expect": ["the Mapbox canvas has drawn content", "no invalid access token or failed-to-load-map message"],
        "hints": {"canvas": "canvas.mapboxgl-canvas"},
        "note": "Observe the existing map; no navigation is needed.",
    }
    assert "run a search" not in str(out), "future scenarios should not fill each tool response"
    read.assert_not_called()
    before = load_report(report_path(tmp_path)).results["map"].started_at
    repeated = await uitest_start(resumed, {"scenario": "map"})
    assert repeated["spec"] == out["spec"]
    assert load_report(report_path(tmp_path)).results["map"].started_at == before
    assert "wait for the first paint" not in report_path(tmp_path).read_text(), "keep progress small"


@pytest.mark.parametrize("snapshot", ["broken json", '{"attempt":"another.1","scenarios":[]}',
    '{"attempt":"7fe9.1","scenarios":[]}'])
async def test_damaged_or_foreign_case_snapshot_does_not_start_clock(tmp_path: Path, snapshot: str) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import load_report, report_path

    ctx = tool_ctx(tmp_path, seed_gitea())
    await uitest_start(ctx, {"scenario": "login"})
    await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    report_path(tmp_path).with_name("uitest-suite.json").write_text(snapshot)
    with pytest.raises(ToolError, match="suite snapshot"):
        await uitest_start(ctx, {"scenario": "map"})
    assert load_report(report_path(tmp_path)).results["map"].started_at is None


async def test_legacy_report_without_case_snapshot_keeps_its_clock_and_dependencies(tmp_path: Path) -> None:
    from fleet.mcp_tools.uitest_ops import uitest_record, uitest_start
    from fleet.uitest_report import report_path

    ctx = tool_ctx(tmp_path, seed_gitea())
    await uitest_start(ctx, {"scenario": "login"})
    report_path(tmp_path).with_name("uitest-suite.json").unlink()
    with pytest.raises(ToolError):
        await uitest_start(ctx, {"scenario": "map"})
    await uitest_record(ctx, {"scenario": "login", "status": "pass"})
    out = await uitest_start(ctx, {"scenario": "map"})
    assert out["timeout_s"] == 120 and "spec" not in out


async def test_unreadable_suite_cannot_become_a_manual_pass(tmp_path: Path, monkeypatch) -> None:
    from unittest.mock import AsyncMock

    from fleet.mcp_tools.uitest_ops import uitest_start
    from fleet.uitest_report import report_path

    gitea = seed_gitea()
    monkeypatch.setattr(gitea, "get_issue", AsyncMock(side_effect=RuntimeError("forge unavailable")))
    with pytest.raises(ToolError, match="cannot read UI suite"):
        await uitest_start(tool_ctx(tmp_path, gitea), {"scenario": "invented"})
    assert not report_path(tmp_path).exists()


# ------------------------------------------------------- the sentinel lifecycle


async def test_budget_kill_before_first_tool_still_reports_every_scenario(ui_sentinel) -> None:
    from fleet.uitest_report import report_path, scenario_spec

    env = ui_sentinel
    run = env["run"].model_copy(update={"workflow": "uitest"})
    result = await env["sentinel"].run_attempt(
        run, env["attempt"], model=env["model"], deliverable="report",
        harness=FakeHarness([("raise", BudgetExceeded("token budget exceeded"))]),
    )
    assert result.outcome is not Outcome.DONE
    comments = env["gitea"].comments_for(REPO, 1)
    assert len(comments) == 1
    assert "PARTIAL" in comments[0].body and "unexecuted 3" in comments[0].body
    assert all(f"| {sid} | unexecuted |" in comments[0].body for sid in ("login", "map", "search"))
    spec = scenario_spec(report_path(env["sentinel"]._workspace.path), env["attempt"].id, "login")
    assert spec["steps"] == ["open the app"], "bootstrap must cache instructions before the first model call"


@pytest.fixture
async def ui_sentinel(store, tmp_path):
    """A sentinel wired to a fake Gitea whose run issue carries the suite."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    model = await seed_model(store)
    gitea = seed_gitea(issue=1)
    lease = Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s)
    sentinel = Sentinel(store, cfg, lease=lease, gitea=gitea, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)
    leased = await lease.acquire(attempt, model=model, ctx_reserve=2000, state=State.RUNNING)
    return {
        "cfg": cfg,
        "store": store,
        "gitea": gitea,
        "sentinel": sentinel,
        "run": run,
        "attempt": leased,
        "model": model,
    }


class ProgressHarness(FakeHarness):
    """A UI pod that records progress in the workspace, then ends as scripted."""

    def __init__(
        self,
        order: list[str],
        records: list[tuple[str, str]],
        depends_on: dict[str, list[str]] | None = None,
        then: tuple | list | None = None,
    ) -> None:
        super().__init__(list(then or []))
        self.order = order
        self.records = records
        self.depends_on = depends_on or {}

    async def run(self, **kwargs: Any) -> Any:
        from fleet.uitest_report import SuiteReport, report_path, save_report

        report = SuiteReport(order=list(self.order), depends_on={k: list(v) for k, v in self.depends_on.items()})
        for sid, status in self.records:
            report.record(sid, status)
        save_report(report_path(Path(kwargs["workdir"])), report)
        return await super().run(**kwargs)


async def test_budget_termination_publishes_an_honest_partial(ui_sentinel) -> None:
    env = ui_sentinel
    harness = ProgressHarness(
        order=["login", "map", "search"],
        records=[("login", "pass")],
        depends_on={"map": ["login"], "search": ["login"]},
        then=[("raise", BudgetExceeded("token budget exceeded: 2465742 > 2000000"))],
    )
    result = await env["sentinel"].run_attempt(
        env["run"], env["attempt"], model=env["model"], harness=harness, deliverable="report"
    )
    assert result.outcome is Outcome.ERROR
    assert result.outcome is not Outcome.DONE
    assert result.failure_class is FailureClass.TASK

    comments = env["gitea"].comments_for(REPO, 1)
    assert len(comments) == 1, "a budget-killed suite must still leave its table on the issue"
    body = comments[0].body
    assert "PARTIAL" in body
    assert "token budget exceeded" in body
    assert "| login | pass |" in body
    assert "| map | unexecuted |" in body and "| search | unexecuted |" in body
    assert f"fleet:uitest-report run={env['run'].id} attempt={env['attempt'].id}" in body


async def test_a_bug_filed_before_a_budget_kill_still_posts_the_table(ui_sentinel) -> None:
    """The exact shape cornerstone/fleet#353 reports.

    The pod filed a bug for a failed scenario (a `gitea.issue.create`, which
    `_report_posted` counts as "a report posted"), then the budget killed it.
    The bug must not be mistaken for the suite's table: the table still lands
    on the issue, and the attempt is not a success.
    """
    env = ui_sentinel
    store = env["store"]
    attempt = env["attempt"]

    class BugFilerHarness(ProgressHarness):
        async def run(self, **kwargs: Any) -> Any:
            await store.add_event(attempt.id, EventKind.TOOL_CALL, {"tool": "gitea.issue.create", "ok": True})
            return await super().run(**kwargs)

    harness = BugFilerHarness(
        order=["login", "map", "search"],
        records=[("login", "pass"), ("map", "fail")],
        depends_on={"map": ["login"], "search": ["login"]},
        then=[("raise", BudgetExceeded("token budget exceeded: 2465742 > 2000000"))],
    )
    result = await env["sentinel"].run_attempt(
        env["run"], attempt, model=env["model"], harness=harness, deliverable="report"
    )
    assert result.outcome is Outcome.ERROR, "a budget kill with unexecuted scenarios is never a success"
    comments = env["gitea"].comments_for(REPO, 1)
    assert len(comments) == 1, "a bug filed for a failed scenario must not suppress the suite's table"
    body = comments[0].body
    assert "PARTIAL" in body
    assert "token budget exceeded" in body
    assert "| login | pass |" in body
    assert "| map | fail |" in body
    assert "| search | unexecuted |" in body
    assert f"fleet:uitest-report run={env['run'].id} attempt={attempt.id}" in body


async def test_a_crashed_pod_still_gets_a_partial_report(ui_sentinel) -> None:
    env = ui_sentinel
    harness = ProgressHarness(
        order=["login", "map"],
        records=[("login", "fail")],
        then=[("raise", RuntimeError("dsh rc=1"))],
    )
    result = await env["sentinel"].run_attempt(
        env["run"], env["attempt"], model=env["model"], harness=harness, deliverable="report"
    )
    assert result.outcome is not Outcome.DONE
    comments = env["gitea"].comments_for(REPO, 1)
    assert len(comments) == 1
    assert "PARTIAL" in comments[0].body
    assert "unexecuted 1" in comments[0].body


async def test_a_posted_partial_report_is_never_marked_done(ui_sentinel) -> None:
    env = ui_sentinel
    store = env["store"]
    attempt = env["attempt"]

    class PartialPosterHarness(FakeHarness):
        async def run(self, **kwargs: Any) -> Any:
            # The pod recorded one scenario, posted its own (partial) table the
            # way `uitest.report` does — a real comment, not just the event —
            # and finished its turn.
            from fleet.uitest_report import SuiteReport, publish_report, report_path, save_report

            report = SuiteReport(order=["login", "map", "search"], depends_on={"map": ["login"], "search": ["login"]})
            report.record("login", "pass")
            save_report(report_path(Path(kwargs["workdir"])), report)
            await store.add_event(attempt.id, EventKind.TOOL_CALL, {"tool": "gitea.comment", "ok": True})
            await publish_report(
                env["gitea"],
                repo=REPO,
                issue=1,
                report=report,
                run_id=attempt.id.split(".", 1)[0],
                attempt_id=attempt.id,
                reason="posted the table",
            )
            return await super().run(**kwargs)

    harness = PartialPosterHarness([("exit", "done", "posted the table")])
    result = await env["sentinel"].run_attempt(
        env["run"], attempt, model=env["model"], harness=harness, deliverable="report"
    )
    assert result.outcome is Outcome.PARTIAL, "a run with unexecuted scenarios is never a full success"
    assert "partial report" in (result.reason or "")
    # The pod posted its own report: the sentinel must not pile on a second one.
    comments = env["gitea"].comments_for(REPO, 1)
    assert len(comments) == 1
    assert f"fleet:uitest-report run={env['run'].id} attempt={attempt.id}" in comments[0].body


async def test_a_drained_non_terminal_suite_publishes_nothing(ui_sentinel) -> None:
    """A daemon drain is a resumable ending: the attempt is re-leased at the
    same `n` and the report is the resumed run's to post. A stale partial
    published at shutdown would sit behind its own marker and block the
    resumed run's final table — so nothing is posted. (cornerstone/fleet#390)"""
    env = ui_sentinel
    from fleet.uitest_report import report_path

    class WalkingHarness(FakeHarness):
        """Records one scenario, then keeps working until stopped."""

        def __init__(self) -> None:
            super().__init__([("sleep", 30)])
            self.workdir: Path | None = None

        async def run(self, **kwargs: Any) -> Any:
            from fleet.uitest_report import SuiteReport, save_report

            self.workdir = Path(kwargs["workdir"])
            report = SuiteReport(order=["login", "map", "search"], depends_on={"map": ["login"], "search": ["login"]})
            report.record("login", "pass")
            save_report(report_path(self.workdir), report)
            return await super().run(**kwargs)

    harness = WalkingHarness()
    task = asyncio.create_task(
        env["sentinel"].run_attempt(
            env["run"].model_copy(update={"workflow": "uitest"}),
            env["attempt"],
            model=env["model"],
            harness=harness,
            deliverable="report",
        )
    )
    deadline = time.monotonic() + 30
    while harness.workdir is None or not report_path(harness.workdir).exists():
        if time.monotonic() > deadline:
            raise AssertionError("the harness never recorded its progress")
        await asyncio.sleep(0.05)
    env["sentinel"].shutting_down = True
    task.cancel()
    result = await task
    assert result.outcome is Outcome.INTERRUPTED, "a drain is an interruption, not a verdict"
    assert result.interrupted is True
    assert env["gitea"].comments_for(REPO, 1) == [], "a resumable shutdown must not post a stale partial"


async def test_a_host_posted_terminal_table_is_not_a_missing_report(ui_sentinel) -> None:
    """The suite goes terminal, the host posts the table, and the harness
    then finishes its turn cleanly without a report tool call. The ending
    must be read from the posted table — a partial run, never `task: no
    report posted`. (cornerstone/fleet#390)"""
    env = ui_sentinel

    class TerminalExitHarness(FakeHarness):
        """Verdicts every scenario, waits out the watchdog, exits cleanly."""

        def __init__(self) -> None:
            super().__init__([("exit", "done", "the suite is finished")])

        async def run(self, **kwargs: Any) -> Any:
            from fleet.uitest_report import SuiteReport, report_path, save_report

            workdir = Path(kwargs["workdir"])
            # `search` hangs off the failed `map`, so the graph blocks it and
            # the suite is terminal: every row is a verdict that is final.
            report = SuiteReport(order=["login", "map", "search"], depends_on={"map": ["login"], "search": ["map"]})
            report.record("login", "pass")
            report.record("map", "fail", detail="theme page stayed v1")
            report.block_dependents()
            save_report(report_path(workdir), report)
            # The watchdog ticks every 0.2 s; a generous window on slow CI.
            await asyncio.sleep(3.0)
            return await super().run(**kwargs)

    result = await env["sentinel"].run_attempt(
        env["run"].model_copy(update={"workflow": "uitest"}),
        env["attempt"],
        model=env["model"],
        harness=TerminalExitHarness(),
        deliverable="report",
    )
    assert (
        result.outcome is Outcome.PARTIAL
    ), "a posted table with blocked rows is a partial run, not a missing report"
    assert "partial report" in (result.reason or "")
    comments = env["gitea"].comments_for(REPO, 1)
    assert len(comments) == 1
    body = comments[0].body
    assert "PARTIAL" in body
    assert "| login | pass |" in body
    assert "| map | fail |" in body
    assert "| search | blocked |" in body


# ------------------------------------------------------------ the reconcile loop


REPORT_WORKFLOW: dict[str, Any] = {
    "name": "uitest",
    "trigger": {"labels": ["fleet:uitest"]},
    "change_class": "report",
    "stages": [
        {"id": "triage", "pod": {"harness": "rules"}},
        {
            "id": "fix",
            "attempts": 2,
            "deliverable": "report",
            "pod": {"harness": "fake", "model": "test-ic", "tools": ["gitea.comment"]},
        },
        {"id": "verify"},
        {"id": "close", "by": "author"},
    ],
}


def write_workflow(tmp_path: Path) -> str:
    directory = tmp_path / "workflows"
    directory.mkdir(exist_ok=True)
    (directory / "uitest.yaml").write_text(yaml.safe_dump(REPORT_WORKFLOW), encoding="utf-8")
    return str(directory)


def ui_config(tmp_path: Path):
    from fleet.sentinel import REPORT_EVIDENCE

    cfg = make_config(
        tmp_path,
        timezone="America/Denver",
        labels={"trigger": ["fleet:uitest"], "skip": [NEEDS_HUMAN_LABEL], "risk": []},
    )
    classes = dict(cfg.change_classes)
    classes["report"] = type(classes["code-shaped"])(evidence=[REPORT_EVIDENCE])
    return cfg.model_copy(update={"change_classes": classes})


class UiReportHarness(FakeHarness):
    """A UI pod that records progress and posts its report comment."""

    def __init__(self, store: Any, records: list[tuple[str, str]], order: list[str]) -> None:
        super().__init__([("exit", "done", "posted the table")])
        self._store = store
        self._records = records
        self._order = order

    async def run(self, **kwargs: Any) -> Any:
        from fleet.uitest_report import SuiteReport, report_path, save_report

        await self._store.add_event(self.hooks.attempt_id, EventKind.TOOL_CALL, {"tool": "gitea.comment", "ok": True})
        report = SuiteReport(order=list(self._order))
        for sid, status in self._records:
            report.record(sid, status)
        save_report(report_path(Path(kwargs["workdir"])), report)
        return await super().run(**kwargs)


async def drive_ui_run(store, tmp_path, gitea: FakeGitea, harness_factory: Any) -> Any:
    make_origin(tmp_path)
    await seed_model(store)
    cfg = ui_config(tmp_path)
    loop = make_reconcile(
        store, cfg, gitea, tmp_path, harness_factory=harness_factory, workflows_dir=write_workflow(tmp_path)
    )
    await loop.tick()
    await loop.wait_idle()
    return loop


async def test_a_partial_suite_parks_and_never_closes_the_issue(store, tmp_path) -> None:
    gitea = seed_gitea(issue=2103, labels=["fleet:uitest"])
    await drive_ui_run(
        store,
        tmp_path,
        gitea,
        lambda a: UiReportHarness(store, records=[("login", "pass")], order=["login", "map", "search"]),
    )
    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1]
    assert attempts[0].state is State.PARKED, "a partial suite parks for a human; it is never done"
    assert attempts[0].outcome is Outcome.PARTIAL
    issue = await gitea.get_issue(REPO, 2103)
    assert issue.state == "open", "a partial run must not close the suite issue"
    bodies = [c.body for c in gitea.comments_for(REPO, 2103)]
    assert any("Partial" in b for b in bodies)


class CrashingPartialHarness(FakeHarness):
    """The 7fe9.10 shape: the login dies before the first browser action, the
    dependents stay blocked, and the harness exits non-zero before any report
    tool call. The table the sentinel's fallback publishes from the persisted
    progress is the only report this attempt will ever have."""

    def __init__(self, runs: dict[str, int]) -> None:
        super().__init__([])
        self._runs = runs

    async def run(self, **kwargs: Any) -> Any:
        from fleet.uitest_report import SuiteReport, report_path, save_report

        self._runs["n"] = self._runs.get("n", 0) + 1
        report = SuiteReport(
            order=["login", "map", "search"],
            depends_on={"map": ["login"], "search": ["login"]},
        )
        report.record("login", "fail", detail="login timed out before the first browser action")
        report.block_dependents()
        save_report(report_path(Path(kwargs["workdir"])), report)
        raise RuntimeError("dsh rc=1")


async def test_a_harness_failure_after_a_published_partial_parks_and_never_retries(store, tmp_path) -> None:
    """cornerstone/fleet#377: the sentinel already posted the partial table,
    and the publish is idempotent per (run, attempt) — a same-n retry cannot
    replace the frozen report, so the attempt ends parked with the issue open
    instead of re-burning tokens behind a table that will not move."""
    gitea = seed_gitea(issue=2103, labels=["fleet:uitest"])
    runs: dict[str, int] = {"n": 0}
    loop = await drive_ui_run(store, tmp_path, gitea, lambda a: CrashingPartialHarness(runs))

    attempts = await loop.store.list_attempts()
    assert [a.n for a in attempts] == [1], "a frozen partial report is never re-admitted"
    assert runs["n"] == 1, "the harness must not re-run behind an already-posted table"
    attempt = attempts[0]
    assert attempt.state is State.PARKED, "the frozen report ends the attempt parked, not queued"
    assert attempt.outcome is Outcome.PARTIAL
    assert attempt.failure_class is FailureClass.HARNESS, "the original harness verdict stays in the ledger"

    # The original report is intact: exactly one table, and it still says partial.
    run = await loop.store.get_run(attempt.run_id)
    comments = gitea.comments_for(REPO, 2103)
    assert len(comments) == 1
    body = comments[0].body
    assert "PARTIAL" in body
    assert "| login | fail |" in body
    assert "| map | blocked |" in body and "| search | blocked |" in body
    assert f"fleet:uitest-report run={run.id} attempt={attempt.id}" in body

    # No requeue, no false close: the evidence the loop keyed on is the
    # terminal partial report, and the run's issue is still open.
    assert await loop.store.list_events(attempt_id=attempt.id, kind=RETRY_EVENT, limit=10) == []
    issue = await gitea.get_issue(REPO, 2103)
    assert issue.state == "open"
    evidence = await loop.store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=50)
    assert any(e.payload.get("type") == "report-posted" and e.payload.get("partial") for e in evidence)
    parked = await loop.store.list_events(attempt_id=attempt.id, kind=PARKED_EVENT, limit=5)
    assert parked and parked[0].payload["label"] == NEEDS_HUMAN_LABEL
    assert "partial report already posted" in parked[0].payload["reason"]


async def test_budget_failure_after_a_published_partial_never_buys_another_attempt(store, tmp_path) -> None:
    """#386: a terminal report ends the automatic run, including task failures."""
    gitea = seed_gitea(issue=2103, labels=["fleet:uitest"])
    loop = await drive_ui_run(
        store,
        tmp_path,
        gitea,
        lambda a: ProgressHarness(
            order=["login", "map", "search"],
            records=[("login", "pass"), ("map", "fail")],
            then=[("raise", BudgetExceeded("token budget exceeded: 2008713 > 2000000"))],
        ),
    )

    attempts = await store.list_attempts()
    assert len(attempts) == 1, "a published partial must not buy a fresh full-suite attempt"
    attempt = attempts[0]
    assert attempt.state is State.PARKED
    assert attempt.outcome is Outcome.PARTIAL
    assert attempt.failure_class is FailureClass.TASK
    assert "token budget exceeded" in attempt.reason
    assert await store.list_events(attempt_id=attempt.id, kind=RETRY_EVENT, limit=10) == []

    comments = gitea.comments_for(REPO, 2103)
    assert len(comments) == 1
    body = comments[0].body
    assert "PARTIAL" in body
    assert "| login | pass |" in body and "| map | fail |" in body
    assert "| search | unexecuted |" in body
    issue = await gitea.get_issue(REPO, 2103)
    assert issue.state == "open"
    assert NEEDS_HUMAN_LABEL in issue.labels

    await loop.tick()
    await loop.wait_idle()
    assert [a.id for a in await store.list_attempts()] == [attempt.id]
    assert [c.body for c in gitea.comments_for(REPO, 2103)] == [body]
    budget = await store.list_events(attempt_id=attempt.id, kind=EventKind.BUDGET, limit=20)
    assert not any(e.payload.get("attempt_n", 1) > 1 for e in budget)
    assert not await store.leased_attempts(), "a completed partial must release its slot"


async def test_an_unpublished_infra_failure_still_retries_the_same_n(store, tmp_path) -> None:
    """The bounded same-n retry survives #377: a workspace (provisioning)
    failure never reaches the report fallback, so nothing is published and
    nothing is frozen — the attempt goes back in the queue at the same `n`.
    (A harness failure *does* publish the table first, which is what freezes
    it; the pre-publication window in a UI run is a provisioning failure.)"""
    gitea = seed_gitea(issue=2103, labels=["fleet:uitest"])
    make_origin(tmp_path)
    await seed_model(store)
    cfg = ui_config(tmp_path)
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=write_workflow(tmp_path))

    provisions = {"n": 0}
    original_factory = loop.sentinel_factory

    def flaky_sentinel_factory() -> Any:
        sentinel = original_factory()
        real_provision = sentinel.provision

        async def provision(*args: Any, **kwargs: Any) -> Any:
            provisions["n"] += 1
            if provisions["n"] == 1:
                raise RuntimeError("failed to clone: remote not reachable")
            return await real_provision(*args, **kwargs)

        sentinel.provision = provision
        return sentinel

    loop.sentinel_factory = flaky_sentinel_factory

    await loop.tick()
    await loop.wait_idle()

    attempt = (await loop.store.list_attempts())[0]
    assert attempt.state is State.QUEUED, "an unpublished infra failure retries at the same n"
    failures = await loop.store.list_events(attempt_id=attempt.id, kind=EventKind.FAILURE, limit=10)
    assert any(e.payload.get("failure_class") == str(FailureClass.INFRA) for e in failures)
    retries = await loop.store.list_events(attempt_id=attempt.id, kind=RETRY_EVENT, limit=10)
    assert retries, "the same-n retry is recorded"
    assert gitea.comments_for(REPO, 2103) == [], "nothing was published, so nothing is frozen"

    # The retry is real: the next admission provisions (and succeeds this time).
    await loop.tick()
    await loop.wait_idle()
    assert provisions["n"] == 2


async def test_a_complete_suite_still_reports_and_closes_the_issue(store, tmp_path) -> None:
    gitea = seed_gitea(issue=2103, labels=["fleet:uitest"])
    await drive_ui_run(
        store,
        tmp_path,
        gitea,
        lambda a: UiReportHarness(
            store, records=[("login", "pass"), ("map", "pass"), ("search", "skipped")], order=["login", "map", "search"]
        ),
    )
    attempts = await store.list_attempts()
    assert attempts[0].state is State.DONE
    assert attempts[0].outcome is Outcome.DONE
    issue = await gitea.get_issue(REPO, 2103)
    assert issue.state == "closed"


async def test_explicit_eject_publishes_the_table_before_the_attempt_is_declined(store, tmp_path) -> None:
    """The 2026-09-12 shape: the suite is still walking, the operator ejects
    the pod. The table the pod already recorded must reach the issue during
    the unwind — the attempt ends declined, not silent. (cornerstone/fleet#390)"""
    from fleet.uitest_report import report_path

    gitea = seed_gitea(issue=2103, labels=["fleet:uitest"])

    class WalkingPartialHarness(FakeHarness):
        """Records login, then keeps working (the churn) until stopped."""

        def __init__(self) -> None:
            super().__init__([("sleep", 30)])
            self.workdir: Path | None = None

        async def run(self, **kwargs: Any) -> Any:
            from fleet.uitest_report import SuiteReport, save_report

            self.workdir = Path(kwargs["workdir"])
            report = SuiteReport(order=["login", "map", "search"], depends_on={"map": ["login"], "search": ["login"]})
            report.record("login", "pass")
            save_report(report_path(self.workdir), report)
            return await super().run(**kwargs)

    harness = WalkingPartialHarness()
    make_origin(tmp_path)
    await seed_model(store)
    cfg = ui_config(tmp_path)
    loop = make_reconcile(
        store, cfg, gitea, tmp_path, harness_factory=lambda a: harness, workflows_dir=write_workflow(tmp_path)
    )
    await loop.tick()
    deadline = time.monotonic() + 30
    while harness.workdir is None or not report_path(harness.workdir).exists():
        if time.monotonic() > deadline:
            raise AssertionError("the harness never recorded its progress")
        await asyncio.sleep(0.1)
    attempt = (await store.list_attempts())[0]
    assert attempt.state is State.RUNNING
    run = await store.get_run(attempt.run_id)

    await loop.eject(attempt.id, "finalizing after the operator instruction")
    attempt = await store.get_attempt(attempt.id)
    assert attempt.state is State.DECLINED, "an explicit eject ends the attempt declined"
    comments = gitea.comments_for(REPO, 2103)
    assert len(comments) == 1, "the persisted table must reach the issue before the attempt is marked declined"
    body = comments[0].body
    assert "PARTIAL" in body
    assert "explicitly ejected" in body
    assert "| login | pass |" in body
    assert "| map | unexecuted |" in body and "| search | unexecuted |" in body
    assert f"fleet:uitest-report run={run.id} attempt={attempt.id}" in body


async def test_a_terminal_suite_is_posted_by_the_host_and_eject_adds_no_second_table(store, tmp_path) -> None:
    """Both cases verdicted, the pod still working: the host posts the table
    while the attempt is still running — no model response in the way — and a
    later explicit eject must not pile a second table on the issue.
    (cornerstone/fleet#390)"""
    from fleet.uitest_report import report_path

    gitea = seed_gitea(issue=2103, labels=["fleet:uitest"])

    class TerminalChurningHarness(FakeHarness):
        """Verdicts every scenario, then keeps working until stopped."""

        def __init__(self) -> None:
            super().__init__([("sleep", 30)])
            self.workdir: Path | None = None

        async def run(self, **kwargs: Any) -> Any:
            from fleet.uitest_report import SuiteReport, save_report

            self.workdir = Path(kwargs["workdir"])
            # `search` hangs off the failed `map`, so the graph blocks it and
            # the suite is terminal: every row is a verdict that is final.
            report = SuiteReport(order=["login", "map", "search"], depends_on={"map": ["login"], "search": ["map"]})
            report.record("login", "pass")
            report.record("map", "fail", detail="theme page stayed v1")
            report.block_dependents()
            save_report(report_path(self.workdir), report)
            return await super().run(**kwargs)

    harness = TerminalChurningHarness()
    make_origin(tmp_path)
    await seed_model(store)
    cfg = ui_config(tmp_path)
    loop = make_reconcile(
        store, cfg, gitea, tmp_path, harness_factory=lambda a: harness, workflows_dir=write_workflow(tmp_path)
    )
    await loop.tick()
    deadline = time.monotonic() + 30
    while harness.workdir is None or not report_path(harness.workdir).exists():
        if time.monotonic() > deadline:
            raise AssertionError("the harness never recorded its progress")
        await asyncio.sleep(0.1)
    attempt = (await store.list_attempts())[0]

    # The host posts within its watchdog tick: a generous window, with the
    # test's 60 s wall clock well outside it.
    deadline = time.monotonic() + 20
    while not any("fleet:uitest-report" in c.body for c in gitea.comments_for(REPO, 2103)):
        if time.monotonic() > deadline:
            raise AssertionError("the host never posted the terminal table")
        await asyncio.sleep(0.1)
    assert (await store.get_attempt(attempt.id)).state is State.RUNNING, "the terminal publish does not end the attempt"

    # The operator ejects the still-churning pod: the table is already on the
    # issue, so the unwind must not pile a second one.
    await loop.eject(attempt.id, "finalizing")
    attempt = await store.get_attempt(attempt.id)
    assert attempt.state is State.DECLINED
    run = await store.get_run(attempt.run_id)
    comments = gitea.comments_for(REPO, 2103)
    assert len(comments) == 1, "an eject of an already-posted suite must not post a second table"
    body = comments[0].body
    assert "PARTIAL" in body
    assert "| login | pass |" in body
    assert "| map | fail |" in body
    assert "| search | blocked |" in body
    assert f"fleet:uitest-report run={run.id} attempt={attempt.id}" in body


# ----------------------------------------------------------------- the prompt


def test_the_prompt_keeps_the_login_bounded_and_the_loop_recorded() -> None:
    prompt = PROMPT.read_text(encoding="utf-8")
    # The bound that kept 7fe9.3 alive: a fixed number of continuation clicks,
    # and no re-typing of credentials after the password stage's submit.
    assert "at most three" in prompt
    assert "never type credentials again" in prompt
    # The recording loop is in the prompt: start the clock, record the verdict.
    assert "uitest.start" in prompt
    assert "uitest.record" in prompt
    assert "uitest.report" in prompt
    # And the honesty rule: an unfinished suite says so.
    assert "partial" in prompt.lower()
