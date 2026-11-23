"""Tick isolation (cornerstone/fleet#109).

On 2026-09-04 one bad attempt row — a `LeaseConflict` raised in
`admit_queued` — escaped `tick()`, and for six hours the whole control plane
half-died: CI polling for a pushed PR never ran, no critic was spawned,
questions expired unanswered, and `fleet status` said ok. The second half of
the incident was the restart: the fresh daemon re-adopted a consumed attempt
that already had a successor, and the two flapped on the branch's unique
index.

These tests pin both halves:

* one poisoned attempt must not stop the tick from admitting the others,
  from polling CI, or from running a stage — and it must be recorded
  (`attempt.error`, `failure_class=harness`) with a backoff, parked after N;
* restart recovery (lease expiry / stranded admissions) adopts only the
  run's newest non-terminal attempt; an older row with an expired lease is
  interrupted, not re-adopted;
* a tick that raised is visible in `fleet status` as `degraded`, with the
  message, until the next tick succeeds.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from datetime import UTC, datetime, timedelta

import pytest
from click.testing import CliRunner
from wp2_support import REPO, make_attempt, make_config, make_origin, make_reconcile, seed_model, seed_route

from fleet.cli import cli
from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.model import EventKind, Outcome, State
from fleet.reconcile import ATTEMPT_ERROR_EVENT, TickReport
from fleet.store import TICK_ERROR_KEY


async def _kv_wait(store, key: str, timeout_s: float = 10.0):
    """Poll a kv row until it appears."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        row = await store.kv_get(key, None)
        if row:
            return row
        await asyncio.sleep(0.02)
    raise AssertionError(f"kv row {key!r} never appeared")


async def _kv_wait_absent(store, key: str, timeout_s: float = 10.0):
    """Poll a kv row until it is gone (or cleared to falsy)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not await store.kv_get(key, None):
            return None
        await asyncio.sleep(0.02)
    raise AssertionError(f"kv row {key!r} never cleared")


# ------------------------------------------------------------ admission


async def test_a_poisoned_attempt_does_not_stop_admission_of_the_others(store, tmp_path) -> None:
    """One bad row must not stop the tick from admitting the rest (#109).

    With the bug, the exception escaped `admit_queued` (and with it `tick`),
    so the healthy attempt was never admitted and the tick's later stages
    (review, merge, budgets) never ran.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "First bug", labels=["bug"])
    gitea.seed_issue(REPO, 2, "Second bug", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: FakeHarness([("sleep", 20.0), ("exit", "done", "ran")]),
    )
    created = await loop.label_diff()
    assert len(created) == 2
    attempts = sorted(await store.list_attempts([State.QUEUED]), key=lambda a: a.id)
    poisoned, healthy = attempts[0], attempts[1]

    original = loop.select_model

    async def poison_select(attempt, run=None, *, reserve=0):
        if attempt.id == poisoned.id:
            raise RuntimeError("poisoned row: 'NoneType' object has no attribute 'name'")
        return await original(attempt, run=run, reserve=reserve)

    loop.select_model = poison_select
    try:
        report = TickReport()
        started = await loop.admit_queued(report)  # with the bug this raises RuntimeError
    finally:
        await loop.shutdown()

    assert [a.id for a in started] == [healthy.id]
    assert report.admitted == 1
    ran = await store.get_attempt(healthy.id)
    assert ran.state is State.RUNNING and ran.lease_expires is not None
    still = await store.get_attempt(poisoned.id)
    assert still.state is State.QUEUED, "a failed admission must leave the row admissible, not dead"
    errors = await store.list_events(attempt_id=poisoned.id, kind=ATTEMPT_ERROR_EVENT)
    assert len(errors) == 1
    assert errors[0].payload["failure_class"] == "harness"
    assert "poisoned row" in errors[0].payload["reason"]
    assert loop._backoff.get(poisoned.id) is not None, "a poisoned row must back off, not flap every tick"


async def test_a_persistent_branch_conflict_backs_off_and_parks_the_attempt(store, tmp_path) -> None:
    """A LeaseConflict that keeps recurring is a human's problem, not a 10s flap.

    The incident shape: an older attempt still `running` with a live lease on
    the run's branch, its successor queued. Every tick the successor's
    admission hit the branch's unique index and re-queued it — "flapping
    queued↔admitted every tick" for six hours.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 800, "Shared branch bug", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    model = await seed_model(store)
    await seed_route(store, issue=800)
    run, older = await make_attempt(store, issue=800, branch="fix/issue-800-shared", state=State.RUNNING)
    newer = await store.create_attempt(run.id, 2, branch="fix/issue-800-shared", node="test-node")
    # The zombie keeps its lease: a killed-or-lingering node still holds the branch.
    await loop.lease.acquire(older, model=model, state=None)

    assert await loop.admit_queued(TickReport()) == []
    first = await store.get_attempt(newer.id)
    assert first.state is State.QUEUED
    assert loop._backoff.get(newer.id) is not None, "a branch conflict must back off, not flap every tick"
    assert await store.list_events(attempt_id=newer.id, kind=ATTEMPT_ERROR_EVENT)

    # Two more recurring errors take it to the retry cap: the run parks.
    assert await loop.admit_queued(TickReport()) == []
    assert (await store.get_attempt(newer.id)).state is State.QUEUED
    assert await loop.admit_queued(TickReport()) == []
    parked = await store.get_attempt(newer.id)
    assert parked.state is State.PARKED, "a conflict that keeps recurring must ask for a human"
    errors = await store.list_events(attempt_id=newer.id, kind=ATTEMPT_ERROR_EVENT)
    assert len(errors) == loop.max_same_n_retries
    assert all(e.payload["failure_class"] == "harness" for e in errors)
    # The zombie's lease is untouched: only its own successor was parked.
    assert (await store.get_attempt(older.id)).state is State.RUNNING


# ------------------------------------------------------ restart recovery


async def test_a_superseded_attempt_with_an_expired_lease_is_interrupted_not_readopted(store, tmp_path) -> None:
    """Restart recovery adopts only the run's newest non-terminal attempt (#109).

    The 13:32 restart re-adopted 22e6.2 — a consumed attempt with a successor —
    and gave it a second life beside its own successor. An expired lease on an
    attempt the run has already moved past must interrupt it, not re-queue it:
    re-queueing is what puts a second pod on the branch and starts the flap.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    model = await seed_model(store)
    run, older = await make_attempt(store, issue=900, branch="fix/issue-900-shared", state=State.RUNNING)
    newer = await store.create_attempt(run.id, 2, branch="fix/issue-900-shared", node="test-node")
    # The killed daemon stopped heartbeating; the lease is long expired.
    await loop.lease.acquire(older, model=model, state=None, ttl_s=-120)

    requeued = await loop.lease.expire_stale()

    assert all(a.id != older.id for a in requeued), "a superseded attempt must not be re-adopted"
    old = await store.get_attempt(older.id)
    assert old.state is State.PARKED and old.outcome is Outcome.INTERRUPTED
    assert "superseded" in (old.reason or "")
    live = await store.get_attempt(newer.id)
    assert live.state is State.QUEUED and live.lease_expires is None, "the run's live attempt is untouched"


async def test_a_stranded_admission_of_a_superseded_attempt_is_interrupted_not_requeued(store, tmp_path) -> None:
    """The same rule for the `admitted`-without-a-lease window of a restart."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    run, older = await make_attempt(store, issue=902, branch="fix/issue-902-stranded", state=State.ADMITTED)
    newer = await store.create_attempt(run.id, 2, branch="fix/issue-902-stranded", node="test-node")

    await loop._recover_stranded_admissions()

    old = await store.get_attempt(older.id)
    assert old.state is State.PARKED and old.outcome is Outcome.INTERRUPTED
    assert "superseded" in (old.reason or "")
    assert (await store.get_attempt(newer.id)).state is State.QUEUED


async def test_the_latest_attempt_with_an_expired_lease_still_requeues(store, tmp_path) -> None:
    """The normal kill/resume story is unchanged: same `n`, same branch."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    model = await seed_model(store)
    _run, attempt = await make_attempt(store, issue=901, branch="fix/issue-901-solo", state=State.RUNNING)
    await loop.lease.acquire(attempt, model=model, state=None, ttl_s=-120)

    requeued = await loop.lease.expire_stale()

    assert [a.id for a in requeued] == [attempt.id]
    live = await store.get_attempt(attempt.id)
    assert live.state is State.QUEUED and "re-queued" in (live.reason or "")


# ------------------------------------------------------------ CI polling


async def test_a_raising_attempt_does_not_stop_the_ci_scan(store, tmp_path) -> None:
    """A stage that blows up on one attempt must not abort the scan (#109).

    `poll_ci` walked its attempts in one unguarded loop: one exception (a
    stage handler, a provider surprise after the PR read) escaped `tick()`,
    and every attempt behind it in the list — plus the tick's later stages —
    sat until the next tick died the same way.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Regression one", labels=["bug"])
    gitea.seed_issue(REPO, 2, "Regression two", labels=["bug"])
    run_a, att_a = await make_attempt(store, issue=1, state=State.CI_WAIT)
    run_b, att_b = await make_attempt(store, issue=2, state=State.CI_WAIT)
    pr_a = await gitea.open_or_update_pr(REPO, head=att_a.branch, base="master", title="Fix", body="refs #1")
    pr_b = await gitea.open_or_update_pr(REPO, head=att_b.branch, base="master", title="Fix", body="refs #2")
    await store.add_event(att_a.id, EventKind.PUSH, {"pr": pr_a.number})
    await store.add_event(att_b.id, EventKind.PUSH, {"pr": pr_b.number})
    gitea.set_ci(REPO, pr_a.head_sha, "success")
    gitea.set_ci(REPO, pr_b.head_sha, "success")
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    original = loop.advance

    async def poisoned_advance(run, attempt, *, after, result=None, sentinel=None):
        if attempt.id == att_a.id:
            raise RuntimeError("stage handler blew up")
        return await original(run, attempt, after=after, result=result, sentinel=sentinel)

    loop.advance = poisoned_advance
    report = TickReport()
    polled = await loop.poll_ci(report)  # with the bug this raises RuntimeError

    assert polled == 2, "both attempts were polled before either stage ran"
    bad = await store.get_attempt(att_a.id)
    assert bad.state is State.QUEUED, "the broken attempt goes back to the queue, not the graveyard"
    errors = await store.list_events(attempt_id=att_a.id, kind=ATTEMPT_ERROR_EVENT)
    assert len(errors) == 1 and errors[0].payload["failure_class"] == "harness"
    good = await store.get_attempt(att_b.id)
    assert good.state is State.REVIEW, "the healthy attempt kept walking its stages"
    assert len(await store.list_attempts(run_id=run_a.id)) == 1, "no second attempt row for the broken run"
    assert len(await store.list_attempts(run_id=run_b.id)) == 1


# ------------------------------------------------------- tick error surface


async def test_a_raising_tick_is_recorded_and_cleared_by_the_next(store, tmp_path) -> None:
    """The ledger remembers a raising tick; a good tick clears it (#109).

    `fleet status` said ok through six hours of `tick failed: …` because a
    failing tick left no trace any reader could see.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    real_tick = loop.tick
    state = {"n": 0}

    async def flaky_tick():
        state["n"] += 1
        if state["n"] == 1:
            raise RuntimeError("the tick blew up")
        return await real_tick()

    loop.tick = flaky_tick
    stop = asyncio.Event()
    task = asyncio.create_task(loop.run_forever(stop))
    try:
        row = await _kv_wait(store, TICK_ERROR_KEY)
        assert row["error"] == "the tick blew up"
        assert row["node"] == cfg.node.name
        await _kv_wait_absent(store, TICK_ERROR_KEY)
    finally:
        stop.set()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


@pytest.fixture
def runner():
    return CliRunner()


def invoke(runner: CliRunner, pg_url: str, *args: str):
    return runner.invoke(cli, ["--pg", pg_url, "--by", "test", *args], catch_exceptions=False)


async def test_status_reports_a_fresh_tick_error_as_degraded(store, pg_url, runner) -> None:
    """A tick that raised in the last minute is `degraded`, with the message."""
    await store.kv_set(
        TICK_ERROR_KEY,
        {
            "ts": datetime.now(UTC).isoformat(),
            "error": "tick failed: another attempt is already active on the branch of 22e6.3",
            "node": "test-node",
        },
    )
    document = json.loads(invoke(runner, pg_url, "status", "--json").output)
    assert document["status"]["tick_error"]["error"].startswith("tick failed")
    # The daemon is still ticking: degraded, not down.
    assert document["daemon"] == "up" and document["ok"] is True
    result = invoke(runner, pg_url, "status", "--width", "214")
    assert result.exit_code == 0
    plain = [line for line in result.output.splitlines() if line.strip()]
    assert any("tick degraded" in line for line in plain[:5]), plain[:5]
    header = next(line for line in plain if "fleet" in line)
    assert "DEGRADED" in header


async def test_status_says_nothing_about_an_old_tick_error(store, pg_url, runner) -> None:
    """Older than the window: the dead daemon's last words, not a live state."""
    await store.kv_set(
        TICK_ERROR_KEY,
        {"ts": (datetime.now(UTC) - timedelta(seconds=120)).isoformat(), "error": "old", "node": "test-node"},
    )
    document = json.loads(invoke(runner, pg_url, "status", "--json").output)
    assert document["status"]["tick_error"] is None
    assert "tick degraded" not in invoke(runner, pg_url, "status", "--width", "214").output


async def test_status_shows_no_degraded_line_when_ticks_are_healthy(store, pg_url, runner) -> None:
    await store.kv_set("tick", {"ts": datetime.now(UTC).isoformat(), "node": "test-node"})
    document = json.loads(invoke(runner, pg_url, "status", "--json").output)
    assert document["status"]["tick_error"] is None
    assert "tick degraded" not in invoke(runner, pg_url, "status", "--width", "214").output
