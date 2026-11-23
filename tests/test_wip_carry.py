"""WIP carry (cornerstone/fleet#410): a budget kill must not discard the tree.

The acceptance scenario, end to end with the real sentinel, real git and a real
bare origin: a fake harness writes two files, the wall clock kills it, and the
superseding attempt (n+1 on the same branch) must find both files in its
workspace and a brief that cites the WIP sha — not a fresh clone of the base.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from wp2_support import REPO, git, make_attempt, make_config, make_origin, origin_for, seed_model

from fleet.cli.tui import pod_row
from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.lease import Lease
from fleet.model import FailureClass, Outcome, Policy, State
from fleet.sentinel import Sentinel

# The ledger stores the kind as a plain string; the literal (not the
# `fleet.sentinel.WIP_CARRIED_EVENT` constant) keeps this module collectable
# against a base that predates the carry, so the assertions — not an import —
# go red there.
WIP_CARRIED = "wip.carried"


@pytest.fixture
async def env(store, tmp_path):
    """A store with a leased attempt, a bare origin, and a sentinel wired to both."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    model = await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    lease = Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s)
    sentinel = Sentinel(store, cfg, lease=lease, gitea=gitea, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)
    leased = await lease.acquire(attempt, model=model, ctx_reserve=2000, state=State.RUNNING)
    return {
        "cfg": cfg,
        "store": store,
        "gitea": gitea,
        "lease": lease,
        "sentinel": sentinel,
        "run": run,
        "attempt": leased,
        "model": model,
        "origin": tmp_path / "origins" / f"{REPO}.git",
    }


async def _park_and_supersede(env: dict, attempt) -> None:
    """The loop's consume step in two lines: park n, queue n+1 on the same branch."""
    store = env["store"]
    await store.update_attempt_state(
        attempt.id, State.PARKED, failure_class=FailureClass.TASK, reason="superseded by the test"
    )
    second = await store.create_attempt(
        env["run"].id, 2, branch=attempt.branch, harness="fake", node="test-node"
    )
    env["second"] = second


async def test_wall_clock_kill_carries_wip_into_the_next_attempt(env) -> None:
    """The acceptance test: two files written, then a wall-clock kill.

    The next attempt's workspace must contain both files, and its brief must
    cite the WIP sha.
    """
    store = env["store"]
    run, attempt, s = env["run"], env["attempt"], env["sentinel"]
    await store.set_policy(attempt.id, Policy(wall_s=1, stall_s=600))

    result = await s.run_attempt(
        run,
        attempt,
        model=env["model"],
        harness=FakeHarness(
            [
                ("touch", "src/alpha.py", "ALPHA = 1\n"),
                ("touch", "src/beta.py", "BETA = 2\n"),
                ("sleep", 30.0),
            ]
        ),
    )
    assert result.outcome is Outcome.ERROR
    assert result.failure_class is FailureClass.TASK
    assert "wall clock" in result.reason

    # The work is durable on the branch, not only on the node.
    events = await store.list_events(attempt_id=attempt.id, kind=WIP_CARRIED, limit=5)
    assert len(events) == 1
    wip_sha = events[0].payload["sha"]
    assert wip_sha
    origin_head = git("rev-parse", "--verify", f"refs/heads/{attempt.branch}", cwd=env["origin"]).strip()
    assert origin_head == wip_sha
    subject = git("log", "--format=%s", "-1", origin_head, cwd=env["origin"]).strip()
    assert subject == f"wip: attempt 1 parked — {result.reason}"

    # The superseding attempt continues the branch: both files are in its tree.
    # The pod finishes the carried work — it edits one file and commits.
    await _park_and_supersede(env, attempt)
    second = env["second"]
    leased2 = await env["lease"].acquire(second, model=env["model"], ctx_reserve=2000, state=State.RUNNING)
    result2 = await s.run_attempt(
        run,
        leased2,
        model=env["model"],
        harness=FakeHarness(
            [
                ("touch", "src/alpha.py", "ALPHA = 2  # finished the carried WIP\n"),
                ("commit", "finish the carried work"),
                ("exit", "done", "continued the WIP"),
            ]
        ),
    )
    assert result2.outcome is Outcome.DONE

    ws2 = Path(env["cfg"].node.workdir) / f"{run.id}.2"
    # alpha.py was carried and then edited; beta.py was carried untouched.
    assert "ALPHA = 2" in (ws2 / "src" / "alpha.py").read_text(encoding="utf-8")
    assert (ws2 / "src" / "beta.py").read_text(encoding="utf-8") == "BETA = 2\n"
    # The WIP commit is in the workspace's own history, not rebased away.
    history = git("log", "--format=%s", cwd=ws2)
    assert f"wip: attempt 1 parked — {result.reason}" in history

    # The brief names the WIP commit and tells the pod to continue, not restart.
    brief = (ws2 / "CONTEXT.md").read_text(encoding="utf-8")
    assert f"WIP commit: `{wip_sha}`" in brief
    assert "Continue; do not restart" in brief
    assert f"Previous attempt: `{attempt.id}`" in brief


async def test_watch_stats_and_pod_row_name_the_carried_wip(env) -> None:
    """`fleet status` must show `wip-carried: <sha>` on the superseding attempt."""
    store = env["store"]
    run, attempt, s = env["run"], env["attempt"], env["sentinel"]
    await store.set_policy(attempt.id, Policy(wall_s=1, stall_s=600))
    await s.run_attempt(
        run,
        attempt,
        model=env["model"],
        harness=FakeHarness([("touch", "src/alpha.py", "ALPHA = 1\n"), ("sleep", 30.0)]),
    )
    events = await store.list_events(attempt_id=attempt.id, kind=WIP_CARRIED, limit=5)
    wip_sha = events[0].payload["sha"]

    await _park_and_supersede(env, attempt)
    second = env["second"]
    await env["lease"].acquire(second, model=env["model"], ctx_reserve=2000, state=State.RUNNING)

    stats = await store.stats_for_watch()
    row = next(p for p in stats["active"] if p["id"] == second.id)
    assert row["wip_carried"] == wip_sha

    line = pod_row(stats, row, 160)
    assert f"wip-carried:{wip_sha[:7]}" in line


async def test_wip_commit_skips_fenced_paths(env) -> None:
    """A fenced write stays in the tree and out of the WIP commit — no laundering."""
    store = env["store"]
    run, attempt, s = env["run"], env["attempt"], env["sentinel"]
    await store.set_policy(attempt.id, Policy(wall_s=1, stall_s=600))
    await s.run_attempt(
        run,
        attempt,
        model=env["model"],
        harness=FakeHarness(
            [
                ("touch", ".env", "TOKEN=should-never-ship\n"),
                ("touch", "src/thing.py", "VALUE = 2\n"),
                ("sleep", 30.0),
            ]
        ),
    )
    events = await store.list_events(attempt_id=attempt.id, kind=WIP_CARRIED, limit=5)
    assert len(events) == 1
    assert events[0].payload["excluded"] == [".env"]

    ws1 = Path(env["cfg"].node.workdir) / f"{run.id}.1"
    committed = git("show", "--name-only", "--format=", "HEAD", cwd=ws1).split()
    assert "src/thing.py" in committed
    assert ".env" not in committed
    # The fenced file survives on the node for inspection, but never ships.
    assert (ws1 / ".env").exists()


async def test_clean_tree_budget_kill_carries_nothing(env) -> None:
    """Work already committed and pushed is not committed twice as WIP."""
    store = env["store"]
    run, attempt, s = env["run"], env["attempt"], env["sentinel"]
    await store.set_policy(attempt.id, Policy(wall_s=1, stall_s=600))
    result = await s.run_attempt(
        run,
        attempt,
        model=env["model"],
        harness=FakeHarness(
            [
                ("touch", "src/thing.py", "VALUE = 2\n"),
                ("commit", "the fix"),
                ("push",),
                ("sleep", 30.0),
            ]
        ),
    )
    assert result.failure_class is FailureClass.TASK
    assert "wall clock" in result.reason
    assert not await store.list_events(attempt_id=attempt.id, kind=WIP_CARRIED, limit=5)
    origin_head = git("rev-parse", "--verify", f"refs/heads/{attempt.branch}", cwd=env["origin"]).strip()
    assert origin_head == result.head_sha


def test_pod_row_without_wip_is_unchanged() -> None:
    """The marker appears only when something was carried."""
    stats = {}
    attempt = {
        "id": "r.1",
        "run_id": "r",
        "name": "a run",
        "state": "running",
        "wall_s": 10,
        "tokens_in": 0,
        "tokens_out": 0,
        "tokens_cache": 0,
        "activity": "editing",
        "wip_carried": None,
    }
    assert "wip-carried" not in pod_row(stats, attempt, 160)
