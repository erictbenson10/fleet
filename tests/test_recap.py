"""The `recap` automation (docs/AUTOMATIONS.md §5.3).

The originator's contract is that the *body it files is the whole record*: the
pod writes prose over those tables and is told, in `prompts/recap.md`, that a
claim with no row behind it does not go in the brief. So the thing worth
testing is not that a recap was filed — it is that every fact the brief may
need is in the body, and correct, against a seeded ledger and a `FakeGitea`.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from wp2_support import make_config, make_origin, make_reconcile, seed_model

from fleet.actions.notify import RECAP_ALERT_LINES, brief_head, notify_recap
from fleet.config import AutomationConfig, Config
from fleet.gitea import FakeGitea
from fleet.model import EventKind, Outcome, State
from fleet.notify import Notifier
from fleet.originators import load_originator
from fleet.originators.base import OriginateContext
from fleet.originators.recap import ROLLUP_TITLE, classify_issue, is_recap_bookkeeping, top_route
from fleet.sentinel import REPORT_EVIDENCE, SentinelResult
from fleet.workflow import load_workflow

REPO = "cornerstone/fleet"
WORKFLOWS = Path(__file__).resolve().parents[1] / "workflows"

#: 07:00 the morning the recap fires; the window is the 24 h before it.
NOW = datetime(2026, 9, 4, 7, 0, tzinfo=UTC)
INSIDE = NOW - timedelta(hours=5)
OUTSIDE = NOW - timedelta(hours=40)


def iso(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_automation(**kw: Any) -> AutomationConfig:
    data: dict[str, Any] = {
        "name": "recap",
        "originator": "recap",
        "cron": "0 7 * * *",
        "repo": REPO,
        "workflow": "recap",
        "enabled": False,
        "params": {},
    }
    data.update(kw)
    return AutomationConfig.model_validate(data)


def make_ctx(store: Any, gitea: Any, *, cfg: Config | None = None, now: datetime = NOW, **kw: Any) -> OriginateContext:
    automation = kw.pop("automation", None) or make_automation(**kw)
    config = cfg or Config(timezone="UTC", gitea={"url": "https://gitea.test"}, telemetry={"loki_url": None})
    return OriginateContext(
        automation=automation,
        cfg=config,
        store=store,
        gitea=gitea,
        now=now.astimezone(config.tzinfo),
        since=None,
        log=logging.getLogger("test.recap"),
    )


async def seed_run(
    store: Any,
    *,
    issue: int,
    state: State,
    created_at: datetime = INSIDE,
    closed: bool = True,
    outcome: Outcome | str | None = None,
    reason: str = "",
    merge: bool = False,
) -> tuple[Any, Any]:
    """A run that reached `state`, back-dated into the window, and its attempt."""
    run = await store.create_run(REPO, issue, "bugfix", title=f"issue {issue}")
    attempt = await store.create_attempt(run.id, 1, branch=f"fix/{issue}", harness="fake", node="test-node")
    if merge:
        await store.update_attempt_state(attempt.id, State.MERGED, reason="merged PR #77")
    if state is not State.MERGED:
        await store.update_attempt_state(attempt.id, state, outcome=outcome, reason=reason or None)
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.runs SET created_at = $2 WHERE id = $1", run.id, created_at)
        if closed:
            await conn.execute("UPDATE fleet.runs SET closed_at = $2 WHERE id = $1", run.id, created_at)
        else:
            await conn.execute("UPDATE fleet.runs SET closed_at = NULL WHERE id = $1", run.id)
        await conn.execute("UPDATE fleet.events SET ts = $2 WHERE attempt_id = $1", attempt.id, created_at)
    return run, attempt


async def backdate(store: Any, ts: datetime = INSIDE, *, kind: str | None = None) -> None:
    """Move events into the window. Everything below `add_event`s at real `now`."""
    async with store.pool.acquire() as conn:
        if kind:
            await conn.execute("UPDATE fleet.events SET ts = $1 WHERE kind = $2", ts, kind)
        else:
            await conn.execute("UPDATE fleet.events SET ts = $1", ts)


async def produce_body(store: Any, gitea: Any, **kw: Any) -> str:
    originator = load_originator("recap")
    proposals = await originator.produce(make_ctx(store, gitea, **kw))
    assert len(proposals) == 1
    return proposals[0].body


# ------------------------------------------------------------------ run facts


async def test_run_table_carries_every_state_with_links_and_park_reasons(store) -> None:
    _ = await seed_run(store, issue=101, state=State.DONE, outcome=Outcome.DONE, reason="merged and closed", merge=True)
    _ = await seed_run(store, issue=102, state=State.PARKED, reason="3 attempts exhausted: tests still red")
    _ = await seed_run(store, issue=103, state=State.DECLINED, outcome=Outcome.DECLINED, reason="not a bug")
    _ = await seed_run(store, issue=104, state=State.RUNNING, closed=False)
    _ = await seed_run(store, issue=105, state=State.DONE, outcome=Outcome.DONE, created_at=OUTSIDE)

    body = await produce_body(store, FakeGitea())

    assert "opened 4 · done 1 · merged 1 · parked 1 · declined 1" in body
    assert "https://gitea.test/cornerstone/fleet/issues/102" in body
    assert "3 attempts exhausted: tests still red" in body
    assert "not a bug" in body
    # The run that opened and closed before the window is not this day's news.
    assert "/issues/105" not in body


async def test_a_rejected_attempt_is_counted_apart_from_a_park(store) -> None:
    run, attempt = await seed_run(store, issue=110, state=State.PARKED, reason="beyond this tier")
    await store.add_event(
        attempt.id,
        EventKind.ATTEMPT_END,
        {"run": run.id, "state": "parked", "outcome": "rejected", "reason": "needs a design decision"},
    )
    await backdate(store)

    body = await produce_body(store, FakeGitea())

    assert "rejected 1" in body
    assert "| rejected |" in body


async def test_run_events_past_the_cap_are_declared_not_dropped_silently(store) -> None:
    _ = await seed_run(store, issue=120, state=State.DONE, outcome=Outcome.DONE, reason="ok")
    body = await produce_body(store, FakeGitea(), params={"max_events": 1})
    assert "run events capped at 1" in body


# ------------------------------------------------------------------ Gitea facts


async def test_merged_prs_are_listed_with_number_title_and_author(store) -> None:
    gitea = FakeGitea()
    gitea.seed_pr(REPO, 200, "feat(automations): recap", user="claude-bot", merged_at=iso(INSIDE))
    gitea.seed_pr(REPO, 201, "an older merge", user="operator", merged_at=iso(OUTSIDE))
    gitea.seed_pr(REPO, 202, "still open", state="open")

    body = await produce_body(store, gitea)

    assert "| #200 | feat(automations): recap | claude-bot |" in body
    assert "an older merge" not in body
    assert "still open" not in body


async def test_issues_opened_separate_the_fleets_own_from_a_humans(store) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(
        REPO,
        300,
        "CI: fleet-ci/tests failed on master",
        body="the log tail\n\n<!-- fleet:origin ci_failure abc123 -->",
        labels=["bug", "ci-failure"],
        created_at=iso(INSIDE),
        user="claude-bot",
    )
    gitea.seed_issue(REPO, 301, "the map is blank", body="no marker here", created_at=iso(INSIDE), user="operator")
    gitea.seed_issue(REPO, 302, "filed last week", created_at=iso(OUTSIDE), user="operator")

    body = await produce_body(store, gitea)

    assert "by the fleet 1 · by humans 1" in body
    assert "originator `ci_failure`" in body
    assert "human `operator`" in body
    assert "filed last week" not in body


async def test_the_recaps_own_paperwork_is_not_reported_as_something_found(store) -> None:
    """Yesterday's recap and the rolling log land in today's window like any issue."""
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 310, "Fleet recap 2026-09-03", labels=["fleet:recap"], created_at=iso(INSIDE))
    gitea.seed_issue(REPO, 311, ROLLUP_TITLE, created_at=iso(INSIDE))
    gitea.seed_issue(REPO, 312, "a real bug", created_at=iso(INSIDE), user="operator")

    body = await produce_body(store, gitea)

    assert "by the fleet 0 · by humans 1" in body
    assert "Fleet recap 2026-09-03" not in body
    assert "| a real bug |" in body


def test_recap_bookkeeping_is_recognised_by_title() -> None:
    assert is_recap_bookkeeping("Fleet recap 2026-09-04")
    assert is_recap_bookkeeping(ROLLUP_TITLE)
    assert not is_recap_bookkeeping("Fleet recap of the quarter")
    assert not is_recap_bookkeeping("Daily recaps are broken")


def test_classify_issue_prefers_the_marker_then_the_label() -> None:
    assert classify_issue("x <!-- fleet:origin logsweep k1 --> y", ["bug"]) == "logsweep"
    assert classify_issue("no marker", ["bug", "source:telemetry"]) == "logsweep"
    assert classify_issue("no marker", ["bug", "source:uitest"]) == "uitest"
    assert classify_issue("no marker", ["bug", "area:ui"]) == ""


# ------------------------------------------------------------------ questions, tokens


async def test_an_open_question_shows_the_time_left_on_its_ttl(store) -> None:
    run, attempt = await seed_run(store, issue=400, state=State.NEEDS_ANSWER, closed=False)
    await store.open_question(
        attempt.id, {"qid": "q9f1", "summary": "which precedence wins?", "ttl_s": 14400, "class": "clarify"}
    )
    await backdate(store, NOW - timedelta(hours=1), kind="question")

    body = await produce_body(store, FakeGitea())

    assert "`q9f1`" in body
    assert "which precedence wins?" in body
    assert "3.0h" in body  # 4h TTL, asked an hour ago


async def test_an_expired_question_reads_as_overdue(store) -> None:
    run, attempt = await seed_run(store, issue=401, state=State.NEEDS_ANSWER, closed=False)
    await store.open_question(attempt.id, {"qid": "q0aa", "summary": "still waiting", "ttl_s": 600})
    await backdate(store, NOW - timedelta(hours=6), kind="question")

    assert "overdue" in await produce_body(store, FakeGitea())


async def test_token_spend_is_split_by_tier(store) -> None:
    await seed_model(store, "test-ic")
    await seed_model(store, "test-review", tier="review")
    run, ic = await seed_run(store, issue=500, state=State.DONE, outcome=Outcome.DONE, closed=False)
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.attempts SET model_name = 'test-ic' WHERE id = $1", ic.id)
    await store.add_tokens(ic.id, 1000, 200, 50)
    review = await store.create_attempt(run.id, 2, branch="fix/500b", harness="fake", node="test-node")
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.attempts SET model_name = 'test-review' WHERE id = $1", review.id)
    await store.add_tokens(review.id, 7, 3, 0)
    await backdate(store, kind="budget")

    body = await produce_body(store, FakeGitea())

    assert "| ic | 1,000 | 200 | 50 | 1,150 | not recorded |" in body
    assert "| review | 7 | 3 | 0 | 10 | not recorded |" in body


# ------------------------------------------------------------------ telemetry


async def test_no_loki_url_degrades_to_unavailable(store) -> None:
    body = await produce_body(store, FakeGitea())
    assert "telemetry: unavailable — telemetry.loki_url is not configured" in body
    assert "5xx lines" not in body


async def test_an_unreachable_loki_degrades_with_its_reason(store) -> None:
    cfg = Config(
        timezone="UTC",
        gitea={"url": "https://gitea.test"},
        # 127.0.0.1:1 refuses instantly: no network, no waiting.
        telemetry={"loki_url": "http://127.0.0.1:1", "timeout_s": 2.0},
    )
    body = await produce_body(store, FakeGitea(), cfg=cfg)
    assert "telemetry: unavailable — ConnectError" in body


def test_top_route_reads_route_path_or_the_request_line() -> None:
    assert top_route(["ts=1 route=/api/chat status=500", "route=/api/chat status=502"]) == ("/api/chat", 2)
    assert top_route(['1.2.3.4 "GET /api/parcels HTTP/1.1" 503']) == ("/api/parcels", 1)
    assert top_route(["nothing routish here"]) == ("", 0)


# ------------------------------------------------------------------ the proposal


async def test_the_proposal_is_one_ignore_on_duplicate_recap_for_the_day(store) -> None:
    originator = load_originator("recap")
    proposals = await originator.produce(make_ctx(store, FakeGitea()))
    assert len(proposals) == 1
    p = proposals[0]
    assert p.title == "Fleet recap 2026-09-04"
    assert p.labels == ["fleet:recap"]
    assert p.key == "recap:2026-09-04"
    assert p.on_duplicate == "ignore"
    assert p.repo == REPO


async def test_the_window_and_its_zone_are_stated_in_the_body(store) -> None:
    cfg = Config(timezone="America/Denver", gitea={"url": "https://gitea.test"}, telemetry={"loki_url": None})
    body = await produce_body(store, FakeGitea(), cfg=cfg)
    # 07:00 UTC on the 4th is 01:00 Denver; the window is the 24 h before it.
    assert "Window: 2026-09-03 01:00 → 2026-09-04 01:00 America/Denver." in body


async def test_a_missed_firing_is_declared_as_a_gap(store) -> None:
    ctx = make_ctx(store, FakeGitea())
    ctx.since = NOW - timedelta(days=3)
    proposals = await load_originator("recap").produce(ctx)
    assert "is in no recap" in proposals[0].body


async def test_the_same_day_is_filed_once(store, tmp_path) -> None:
    make_origin(tmp_path, REPO)
    gitea = FakeGitea()
    automation = make_automation(enabled=True)
    cfg = make_config(
        tmp_path, telemetry={"loki_url": None}, timezone="UTC", repos=[REPO], automations=[automation.model_dump()]
    )
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=WORKFLOWS)

    first = await loop.fire_automation(automation, now=NOW)
    second = await loop.fire_automation(automation, now=NOW)

    assert first["filed"] == 1
    assert second["filed"] == 0 and second["deduped"] == 1
    recaps = [i for i in await gitea.list_issues(REPO, state="all") if i.title.startswith("Fleet recap")]
    assert len(recaps) == 1
    assert "fleet:recap" in recaps[0].labels


# ------------------------------------------------------------------ rollup issue


async def test_the_rollup_issue_is_created_once_and_then_reused(store) -> None:
    gitea = FakeGitea()

    first = await produce_body(store, gitea)
    second = await produce_body(store, gitea)

    rollups = [i for i in await gitea.list_issues(REPO, state="all") if i.title == ROLLUP_TITLE]
    assert len(rollups) == 1
    assert f"Rollup issue: #{rollups[0].number}." in first
    assert f"Rollup issue: #{rollups[0].number}." in second
    # It must never carry a trigger label, or the loop would open a run on it
    # every tick and the rolling log would become work.
    assert rollups[0].labels == []


async def test_a_configured_rollup_issue_wins_and_creates_nothing(store) -> None:
    gitea = FakeGitea()
    body = await produce_body(store, gitea, params={"rollup_issue": 42})
    assert "Rollup issue: #42." in body
    assert await gitea.list_issues(REPO, state="all") == []


async def test_a_gitea_that_will_not_create_leaves_the_recap_standing(store) -> None:
    gitea = FakeGitea()
    gitea.fail("create_issue")
    body = await produce_body(store, gitea)
    assert f"none — find or open the issue titled {ROLLUP_TITLE!r}" in body


# ------------------------------------------------------------------ the workflow


def test_the_recap_workflow_loads_and_is_report_shaped(tmp_path) -> None:
    cfg = make_config(tmp_path)
    wf = load_workflow(WORKFLOWS / "recap.yaml", cfg)

    assert wf.name == "recap"
    assert wf.trigger.labels == ["fleet:recap"]
    assert wf.change_class == "report"
    assert wf.deliverable("fix") == "report"
    assert wf.stage_ids() == ["triage", "fix", "notify", "close"]
    # No push/ci/review/merge: a report workflow produces nothing to merge.
    assert {"push", "ci", "review", "merge"}.isdisjoint(wf.stage_ids())
    assert wf.stage("notify").run == "notify.recap"
    assert wf.stage("close").by == "author"
    tools = wf.stage("fix").pod.tools
    assert tools == ["gitea.comment", "gitea.search", "ledger.query", "loki.query", "ask", "eject", "announce"]
    assert "gitea.issue.create" not in tools


def test_every_workflow_in_the_directory_still_loads(tmp_path) -> None:
    """`recap.yaml` must not break the loader for `bugfix` and `feature`."""
    from fleet.workflow import load_workflows

    cfg = make_config(tmp_path)
    loaded = load_workflows(WORKFLOWS, cfg)
    assert {"bugfix", "feature", "recap"} <= set(loaded)
    assert len(loaded) == len(list(WORKFLOWS.glob("*.yaml")))


# ------------------------------------------------------------------ the alert


class RecordingNotifier(Notifier):
    def __init__(self) -> None:
        super().__init__(None)
        self.sent: list[tuple[str, str]] = []

    async def alert(self, message: str, *, title: str | None = None, **kw: Any) -> bool:
        self.sent.append((title or "", message))
        return True


BRIEF = "\n".join(f"line {n}" for n in range(1, 21))


async def test_the_alert_carries_the_first_ten_lines_of_the_brief(store) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 900, "Fleet recap 2026-09-04")
    await gitea.comment(REPO, 900, BRIEF)
    loop = _stub_loop(gitea)

    ok, detail = await notify_recap(loop, _Run(REPO, 900), None, {})

    assert ok
    title, message = loop.notifier.sent[0]
    assert title == "fleet recap"
    assert message.splitlines() == [f"line {n}" for n in range(1, RECAP_ALERT_LINES + 1)]
    assert "10 lines" in detail


async def test_the_alert_skips_the_loops_own_outcome_comment(store) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 901, "Fleet recap 2026-09-04")
    await gitea.comment(REPO, 901, "Shipped\nnothing shipped")
    await gitea.comment(REPO, 901, "<!-- fleet:outcome run=abcd -->\nFixed on `x` and merged.")
    loop = _stub_loop(gitea)

    await notify_recap(loop, _Run(REPO, 901), None, {})

    assert loop.notifier.sent[0][1].startswith("Shipped")


async def test_a_recap_with_no_comment_is_not_alerted_and_is_not_a_failure(store) -> None:
    """`_stage_run` parks a run whose action fails; the phone is not the deliverable."""
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 902, "Fleet recap 2026-09-04")
    loop = _stub_loop(gitea)

    ok, detail = await notify_recap(loop, _Run(REPO, 902), None, {})

    assert ok is True
    assert loop.notifier.sent == []
    assert "no report comment" in detail


async def test_a_gitea_that_will_not_answer_is_not_a_failure_either(store) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 903, "Fleet recap 2026-09-04")
    gitea.fail("list_comments")
    loop = _stub_loop(gitea)

    ok, detail = await notify_recap(loop, _Run(REPO, 903), None, {})

    assert ok is True
    assert "could not read" in detail


def test_brief_head_drops_markers_and_blank_lines() -> None:
    body = "<!-- fleet:x -->\n\nShipped\n\n- one\n- two\n"
    assert brief_head(body, 3) == "Shipped\n- one\n- two"


class _Run:
    def __init__(self, repo: str, issue: int) -> None:
        self.repo = repo
        self.issue = issue


def _stub_loop(gitea: Any) -> Any:
    class Loop:
        def __init__(self) -> None:
            self.gitea = gitea
            self.notifier = RecordingNotifier()

    return Loop()


# ------------------------------------------------------------------ close


async def test_the_days_issue_is_closed_and_the_alert_fires_after_the_report(store, tmp_path) -> None:
    """The loop's own `close` behaviour, exercised for *this* workflow (§3)."""
    make_origin(tmp_path, REPO)
    gitea = FakeGitea()
    issue = gitea.seed_issue(REPO, 910, "Fleet recap 2026-09-04", labels=["fleet:recap"])
    cfg = make_config(
        tmp_path,
        repos=[REPO],
        change_classes={"report": {"evidence": [REPORT_EVIDENCE]}},
    )
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=WORKFLOWS)
    loop.notifier = RecordingNotifier()

    run = await store.create_run(REPO, issue.number, "recap", title="fleet recap")
    await store.upsert_route(
        {
            "repo": REPO,
            "issue": issue.number,
            "labels_seen": ["fleet:recap"],
            "workflow": "recap",
            "change_class": "report",
            "risk": [],
            "owner": "agent",
            "required_evidence": [REPORT_EVIDENCE],
            "decided_by": "triage:rules",
        }
    )
    attempt = await store.create_attempt(run.id, 1, branch="", harness="fake", node="test-node")
    await store.update_attempt_state(attempt.id, State.RUNNING)
    await gitea.comment(REPO, issue.number, BRIEF)

    result = SentinelResult(
        attempt_id=attempt.id,
        outcome=Outcome.DONE,
        commits=0,
        pushed=True,
        evidence=[REPORT_EVIDENCE],
        reason="report posted",
    )
    await store.update_attempt_state(attempt.id, State.VERIFYING, outcome=Outcome.DONE)
    attempt = await store.get_attempt(attempt.id)
    await loop.advance(run, attempt, after="fix", result=result, sentinel=None)

    assert (await gitea.get_issue(REPO, issue.number)).state == "closed"
    assert loop.notifier.sent and loop.notifier.sent[0][0] == "fleet recap"
    kinds = [e.payload.get("type") for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE)]
    assert "notify" in kinds
    assert (await store.get_attempt(attempt.id)).state is State.DONE


@pytest.mark.parametrize("bad", ["", "not a zone at all"])
def test_a_config_with_a_bad_timezone_does_not_load(bad: str) -> None:
    with pytest.raises(ValueError):
        Config(timezone=bad)
