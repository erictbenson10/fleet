"""Browser operations must stop a stalled UI scenario, not merely reject its final pass."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from test_uitest_report import seed_gitea
from wp2_support import REPO, make_attempt

from fleet.mcp_tools import HANDLERS, ToolContext, ToolError
from fleet.uitest_report import load_report, render_report, report_path, save_report


@pytest.fixture
async def ui(store, tmp_path):
    _, attempt = await make_attempt(store)
    ctx = ToolContext(
        store=store, attempt_id=attempt.id, workdir=tmp_path, repo=REPO, issue=1,
        gitea=seed_gitea(issue=1), handlers=dict(HANDLERS),
    )
    for name in ("browser.open", "browser.click", "browser.type", "browser.expect", "browser.text"):
        ctx.handlers[name] = AsyncMock(return_value={"ok": True})
    ctx.handlers["browser.screenshot"] = AsyncMock(return_value={"ok": True, "path": str(tmp_path / "shot.png")})
    return ctx


def progress(ctx):
    report = load_report(report_path(ctx.workdir))
    assert report is not None
    return report


def expire(ctx, scenario):
    report = progress(ctx)
    report.results[scenario].started_at = (datetime.now(UTC) - timedelta(seconds=200)).isoformat()
    save_report(report_path(ctx.workdir), report)


async def login(ctx):
    await ctx.call("uitest.start", {"scenario": "login"})
    await ctx.call("uitest.record", {"scenario": "login", "status": "pass"})


async def test_expired_browser_call_records_failure_and_preserves_independent_work(ui):
    await login(ui)
    await ui.call("uitest.start", {"scenario": "map"})
    expire(ui, "map")
    with pytest.raises(ToolError, match="time limit"):
        await ui.call("browser.click", {"selector": "missing"})
    ui.handlers["browser.click"].assert_not_awaited()
    report = progress(ui)
    assert report.results["map"].status == "fail"
    assert report.results["search"].status == "unexecuted"
    await ui.call("uitest.start", {"scenario": "search"})
    await ui.call("browser.click", {"selector": "present"})
    assert ui.handlers["browser.click"].await_count == 1


async def test_expired_login_blocks_dependents_without_waiting_for_record(ui):
    await ui.call("uitest.start", {"scenario": "login"})
    expire(ui, "login")
    with pytest.raises(ToolError, match="time limit"):
        await ui.call("browser.open", {"url": "https://app.example"})
    report = progress(ui)
    assert report.results["login"].status == "fail"
    assert report.results["map"].status == report.results["search"].status == "blocked"
    with pytest.raises(ToolError, match="already recorded"):
        await ui.call("uitest.start", {"scenario": "login"})


async def test_inflight_browser_operation_is_cancelled_at_the_scenario_deadline(ui):
    await ui.call("uitest.start", {"scenario": "login"})
    report = progress(ui)
    report.timeout_s["login"] = 1
    save_report(report_path(ui.workdir), report)
    completed = []

    async def slow(*args):
        await asyncio.sleep(2)
        completed.append(True)
        return {"ok": True}

    ui.handlers["browser.open"] = slow
    with pytest.raises(ToolError, match="time limit"):
        await ui.call("browser.open", {"url": "https://app.example", "timeout_s": 300})
    assert completed == []
    assert progress(ui).results["login"].status == "fail"


@pytest.mark.parametrize("status", ["fail", "skipped"])
async def test_completed_scenarios_cannot_restart_their_clock(ui, status):
    await ui.call("uitest.start", {"scenario": "login"})
    await ui.call("uitest.record", {"scenario": "login", "status": status})
    before = progress(ui).results["login"].to_dict()
    with pytest.raises(ToolError, match="already recorded"):
        await ui.call("uitest.start", {"scenario": "login"})
    assert progress(ui).results["login"].to_dict() == before


async def test_start_cannot_abandon_an_unrecorded_scenario(ui):
    await login(ui)
    await ui.call("uitest.start", {"scenario": "map"})
    with pytest.raises(ToolError, match="record map"):
        await ui.call("uitest.start", {"scenario": "search"})


async def test_record_cannot_replace_an_existing_verdict(ui):
    await login(ui)
    with pytest.raises(ToolError, match="already recorded"):
        await ui.call("uitest.record", {"scenario": "login", "status": "fail"})
    assert progress(ui).results["login"].status == "pass"


async def test_screenshot_is_captured_once_and_survives_recording(ui):
    await ui.call("uitest.start", {"scenario": "login"})
    await ui.call("browser.screenshot")
    with pytest.raises(ToolError, match="screenshot already"):
        await ui.call("browser.screenshot")
    await ui.call("uitest.record", {"scenario": "login", "status": "fail"})
    assert progress(ui).results["login"].screenshot.endswith("shot.png")
    assert ui.handlers["browser.screenshot"].await_count == 1


async def test_timeout_allows_one_diagnostic_screenshot_and_an_issue_annotation(ui):
    await ui.call("uitest.start", {"scenario": "login"})
    expire(ui, "login")
    await ui.call("browser.screenshot")
    ended = progress(ui).results["login"].ended_at
    assert progress(ui).results["login"].status == "fail"
    await ui.call("uitest.record", {"scenario": "login", "status": "fail", "issue": 77})
    assert progress(ui).results["login"].filed == 77
    assert progress(ui).results["login"].ended_at == ended
    assert "issue #77" in render_report(progress(ui))
    with pytest.raises(ToolError, match="screenshot already"):
        await ui.call("browser.screenshot")


async def test_non_suite_browser_calls_keep_their_existing_behavior(ui):
    await ui.call("browser.click", {"selector": "present"})
    await ui.call("browser.screenshot")
    await ui.call("browser.screenshot")
    assert ui.handlers["browser.screenshot"].await_count == 2


async def test_browser_batch_runs_existing_tools_and_returns_only_the_last_result(ui):
    await ui.call("uitest.start", {"scenario": "login"})
    ui.handlers["browser.text"].return_value = {"ok": True, "text": "signed in"}
    out = await ui.call("browser.batch", {"actions": [
        {"tool": "browser.click", "args": {"selector": "submit"}},
        {"tool": "browser.text", "args": {"selector": "header"}},
    ]})
    assert out["ok"] is True and out["completed"] == 2
    assert out["result"] == {"ok": True, "text": "signed in"}
    assert ui.handlers["browser.click"].await_count == 1


async def test_browser_batch_stops_on_failure_and_checks_each_actions_policy(ui):
    await ui.call("uitest.start", {"scenario": "login"})

    async def remove_type(ctx, args):
        policy = await ctx.store.get_policy(ctx.attempt_id)
        await ctx.store.set_policy(
            ctx.attempt_id, policy.model_copy(update={"tools": ["browser.batch", "browser.click"]})
        )
        return {"ok": True}

    ui.handlers["browser.click"] = remove_type
    out = await ui.call("browser.batch", {"actions": [
        {"tool": "browser.click", "args": {"selector": "submit"}},
        {"tool": "browser.type", "args": {"selector": "password", "text": "$UITEST_PASSWORD"}},
        {"tool": "browser.click", "args": {"selector": "next"}},
    ]})
    assert out["ok"] is False and out["completed"] == 1
    assert "not in policy" in out["error"]
    ui.handlers["browser.type"].assert_not_awaited()


async def test_batch_validates_all_actions_before_any_side_effect(ui):
    await ui.call("uitest.start", {"scenario": "login"})
    with pytest.raises(ToolError, match="allowed browser tool"):
        await ui.call("browser.batch", {"actions": [
            {"tool": "browser.click", "args": {"selector": "submit"}},
            {"tool": "git.push", "args": {}},
        ]})
    ui.handlers["browser.click"].assert_not_awaited()


async def test_browser_cleanup_remains_available_after_timeout(ui):
    await ui.call("uitest.start", {"scenario": "login"})
    expire(ui, "login")
    with pytest.raises(ToolError):
        await ui.call("browser.click")
    ui.handlers["browser.close"] = AsyncMock(return_value={"ok": True})
    assert (await ui.call("browser.close"))["ok"] is True
