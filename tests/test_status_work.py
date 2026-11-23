"""Current work must not be inferred from capped historical outcome lists."""

from fleet.cli import tui
from fleet.cli.render import strip
from fleet.model import EventKind, Policy, State


async def parked(store, issue, *, verdict=None):
    run = await store.create_run("cornerstone/status-test", issue, "bugfix")
    attempt = await store.create_attempt(run.id, 1, branch=f"fix/{issue}")
    await store.update_attempt_state(attempt.id, State.PARKED)
    if verdict:
        await store.add_event(attempt.id, EventKind.VERDICT, {"verdict": verdict})
    return run, attempt


async def test_waiting_counts_are_uncapped_and_do_not_expire_with_age(store):
    for issue in range(60):
        await parked(store, issue)
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.attempts SET ended_at = now() - interval '7 days'")
    stats = await store.stats_for_watch()
    assert len(stats["parked"]) == 50
    assert stats["waiting"] == {"questions": 0, "held": 0, "parked": 60, "total": 60}
    assert tui.waiting_counts(stats) == (0, 0, 60)
    assert stats["work"] == {"state": "idle", "running": 0, "queued": 0, "paused": 0, "waiting": 0}
    assert "IDLE" in strip(tui.header_line(stats, {"daemon": "up"}, 240))


async def test_current_waiting_excludes_superseded_and_terminal_history(store):
    superseded_run, _ = await parked(store, 1, verdict="held")
    await store.create_attempt(superseded_run.id, 2, branch="fix/1")
    finished_run, _ = await parked(store, 2, verdict="held")
    await store.set_run_state(finished_run.id, State.DONE)
    _, declined = await parked(store, 3, verdict="held")
    await store.update_attempt_state(declined.id, State.DECLINED)
    _, advisory = await parked(store, 4, verdict="advisory")
    _, held = await parked(store, 5, verdict="held")
    await parked(store, 6)
    # A fresh run for the same issue supersedes the earlier parked run too.
    await parked(store, 7, verdict="held")
    replacement = await store.create_run("cornerstone/status-test", 7, "bugfix")
    await store.create_attempt(replacement.id, 1, branch="fix/7-new")

    stats = await store.stats_for_watch()
    assert stats["waiting"] == {"questions": 0, "held": 1, "parked": 2, "total": 3}
    assert {h["attempt"] for h in stats["held"] if h["waiting"]} == {held.id}
    assert advisory.id not in {h["attempt"] for h in stats["held"] if h["waiting"]}
    assert held.id not in {p["attempt"] for p in stats["parked"] if p["waiting"]}
    assert len(stats["held"]) == 6, "historical verdicts remain available"
    assert tui.waiting_total(stats) == 3


def test_historical_outcomes_do_not_flash_as_requests():
    stats = {
        "waiting": {"questions": 0, "held": 0, "parked": 0, "total": 0},
        "held": [{"attempt": "old.1", "verdict": "held", "waiting": False}],
        "parked": [{"attempt": "old.1", "waiting": False}],
    }
    assert tui.waiting_banner(stats) == ""
    pane = "\n".join(strip(row) for row in tui.held_pane(stats, 100, 8))
    assert "history" in pane
    assert "APPROVE" not in pane and "[PARKED]" not in pane


def test_current_blockers_stay_visible_above_long_review_history():
    stats = {
        "held": [
            {"attempt": f"old{i}.1", "name": "old-review", "verdict": "advisory", "waiting": False}
            for i in range(20)
        ] + [{"attempt": "review.1", "name": "current-review", "verdict": "held", "waiting": True}],
        "parked": [{"attempt": "current-park.1", "waiting": True, "reason": "needs attention"}],
    }
    pane = "\n".join(strip(row) for row in tui.held_pane(stats, 100, 5))
    assert "current-review" in pane and "current-park.1" in pane
    assert pane.index("current-review") < pane.index("current-park.1")


async def test_queued_and_paused_work_is_not_reported_as_running(store):
    run = await store.create_run("cornerstone/status-test", 1, "bugfix")
    attempt = await store.create_attempt(run.id, 1, branch="fix/1", policy=Policy(paused=True))
    assert (await store.stats_for_watch())["work"] == {
        "state": "paused", "running": 0, "queued": 0, "paused": 1, "waiting": 0,
    }
    await store.set_policy(attempt.id, Policy(paused=False))
    assert (await store.stats_for_watch())["work"]["state"] == "queued"
    await store.update_attempt_state(attempt.id, State.RUNNING)
    assert (await store.stats_for_watch())["work"]["state"] == "running"


def test_parked_backlog_is_not_an_approval_request():
    stats = {
        "waiting": {"questions": 0, "held": 14, "parked": 180, "total": 194},
        "held": [{"attempt": "held.3", "verdict": "held", "waiting": True,
                  "reason": "Missing evidence: tests-red-green", "tier": "blocking"}],
        "parked": [{"attempt": "stopped.2", "waiting": True, "reason": "wall clock exceeded"}],
    }
    banner = strip(tui.waiting_banner(stats))
    assert "194 blocked" in banner
    assert "14 review holds" in banner and "180 parked" in banner
    assert "waiting on you" not in banner
    pane = "\n".join(strip(row) for row in tui.held_pane(stats, 120, 8))
    assert "[REVIEW]" in pane and "[PARKED]" in pane
    assert "APPROVE" not in pane


def test_approval_questions_keep_the_explicit_approval_action():
    stats = {"questions": [{"qid": "q1", "class": "approve", "summary": "Deploy the verified release?",
                            "options": ["Approve", "Decline"], "ttl_s": 14400}]}
    pane = "\n".join(strip(row) for row in tui.questions_pane(stats, 120, 10))
    assert "[APPROVE]" in pane


def test_legacy_status_history_does_not_inflate_blocked_total():
    stats = {"questions": [], "held": [{"waiting": False}, {"waiting": True}],
             "parked": [{"waiting": False}]}
    assert tui.waiting_counts(stats) == (0, 1, 0)
