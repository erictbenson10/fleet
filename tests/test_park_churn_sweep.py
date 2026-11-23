"""The park-churn sweep: budget-parked branches that churn without converging.

A budget kill (wall clock, tokens) parks the tree as a WIP commit so the next
attempt resumes it — the chain is how multi-hour work lands. But a chain whose
parks rewrite each other, whose attempts die in setup, or that re-presents the
same blockers is a retry loop, not progress. Every tick the sweep judges each
branch's trailing window of `wip.carried` parks on four triggers — empty
attempts, displacement/path oscillation, repeated located `[BLOCKING]`
findings, repeated failing CI contexts — and parks the branch's latest attempt
under `needs-human` with the evidence when any one fires.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from wp2_support import (
    REPO,
    make_attempt,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
)

from fleet.config import Config
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State
from fleet.reconcile import PARK_CHURN_EVENT
from fleet.sentinel import WIP_CARRIED_EVENT

FLEET_NAME = "fleet"
FLEET_EMAIL = "user@example.com"


def _text(n: int, *, start: int = 0) -> str:
    return "".join(f"line{i}\n" for i in range(start, start + n))


def _fleet_commit(
    sha: str,
    parents: list[str],
    *,
    additions: int = 0,
    deletions: int = 0,
    files: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "sha": sha,
        "author_name": FLEET_NAME,
        "author_email": FLEET_EMAIL,
        "parents": parents,
        "message": f"wip: {sha}",
        "additions": additions,
        "deletions": deletions,
        "files": files or [],
    }


async def _seed(
    store: Any,
    tmp_path: Path,
    pg_url: str,
    *,
    state: State = State.REVIEW,
    issue: int = 1,
    branch: str | None = None,
    attempts: int = 1,
    park_churn: dict[str, Any] | None = None,
) -> tuple[Any, list[Any], FakeGitea, Config]:
    """A run with `attempts` attempts on one branch plus a seeded FakeGitea.

    Predecessors are parked — the shape a budget-kill chain really has — and
    only the latest attempt is live, which also respects the one-active-attempt
    per branch unique index.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path, pg_url=pg_url, **({"park_churn": park_churn} if park_churn else {}))
    gitea = FakeGitea()
    gitea.seed_issue(REPO, issue, "a prod job keeps failing", labels=["bug"])
    await seed_model(store)
    run, first = await make_attempt(
        store, issue=issue, state=state if attempts == 1 else State.PARKED, branch=branch
    )
    all_attempts = [first]
    for n in range(2, attempts + 1):
        all_attempts.append(
            await store.create_attempt(
                run.id,
                n,
                branch=first.branch,
                harness="fake",
                node="test-node",
                state=state if n == attempts else State.PARKED,
            )
        )
    return run, all_attempts, gitea, cfg


async def _park(store: Any, attempt: Any, branch: str, sha: str) -> None:
    await store.add_event(
        attempt.id,
        WIP_CARRIED_EVENT,
        {"sha": sha, "branch": branch, "reason": "wall clock exceeded: 3600s", "committed": True},
    )


def _seed_oscillating(gitea: FakeGitea, prefix: str) -> tuple[str, str, str]:
    """Three parks rewriting one file: path 180, displacement 5, efficiency ~0.03."""
    p1, p2, p3 = f"{prefix}-park1", f"{prefix}-park2", f"{prefix}-park3"
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=60, files=["a.py"]))
    gitea.seed_compare(REPO, p1, p2, [_fleet_commit(p2, [p1], additions=60, files=["a.py"])])
    gitea.seed_compare(REPO, p2, p3, [_fleet_commit(p3, [p2], additions=60, files=["a.py"])])
    gitea.seed_file_content(REPO, "a.py", p1, _text(100))
    gitea.seed_file_content(REPO, "a.py", p3, _text(100) + _text(5, start=100))
    return p1, p2, p3


def _seed_progressing(gitea: FakeGitea, prefix: str) -> tuple[str, str, str]:
    """Three parks, each landing new files: efficiency 0.67, nothing rewritten."""
    p1, p2, p3 = f"{prefix}-park1", f"{prefix}-park2", f"{prefix}-park3"
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=60, files=["f1.py"]))
    gitea.seed_compare(REPO, p1, p2, [_fleet_commit(p2, [p1], additions=60, files=["f2.py"])])
    gitea.seed_compare(REPO, p2, p3, [_fleet_commit(p3, [p2], additions=60, files=["f3.py"])])
    gitea.seed_file_content(REPO, "f1.py", p1, _text(60))
    gitea.seed_file_content(REPO, "f1.py", p3, _text(60))
    gitea.seed_file_content(REPO, "f2.py", p3, _text(60))
    gitea.seed_file_content(REPO, "f3.py", p3, _text(60))
    return p1, p2, p3


async def _churn_events(store: Any, attempt: Any) -> list[Any]:
    return await store.list_events(attempt_id=attempt.id, kind=PARK_CHURN_EVENT)


@pytest.mark.asyncio
async def test_oscillation_parks_the_branch_with_evidence(store, tmp_path, pg_url) -> None:
    """Net 5 lines over a 180-line path: the attempts rewrote each other, so the
    latest attempt parks under `needs-human` with the numbers in the comment."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    p1, p2, p3 = _seed_oscillating(gitea, "osc")
    for attempt, sha in zip(attempts, (p1, p2, p3), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 1

    assert (await store.get_attempt(attempts[-1].id)).state == State.PARKED
    assert "needs-human" in gitea.labels_for(REPO, 1)
    comments = await gitea.list_comments(REPO, 1)
    assert any("Park-churn" in c.body and "oscillation" in c.body for c in comments)
    assert any("efficiency 0.03" in c.body for c in comments)
    events = await _churn_events(store, attempts[-1])
    assert len(events) == 1
    assert events[0].payload["trigger"] == "oscillation"
    assert events[0].payload["path_lines"] == 180
    assert events[0].payload["displacement_lines"] == 5
    assert events[0].payload["park_shas"] == [p1, p2, p3]


@pytest.mark.asyncio
async def test_consecutive_empty_attempts_trigger(store, tmp_path, pg_url) -> None:
    """Two bounded parks under the floor: the budget went to setup, not the fix."""
    run, attempts, gitea, cfg = await _seed(
        store, tmp_path, pg_url, attempts=3, park_churn={"window": 2}
    )
    branch = attempts[0].branch
    bound, p2, p3 = "empty-park0", "empty-park1", "empty-park2"
    gitea.seed_compare(
        REPO, bound, p2, [_fleet_commit(p2, [bound], additions=3, deletions=2, files=["a.py"])]
    )
    gitea.seed_compare(
        REPO, p2, p3, [_fleet_commit(p3, [p2], additions=1, deletions=1, files=["a.py"])]
    )
    for attempt, sha in zip(attempts, (bound, p2, p3), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 1

    events = await _churn_events(store, attempts[-1])
    assert events[0].payload["trigger"] == "empty-attempts"
    assert (await store.get_attempt(attempts[-1].id)).state == State.PARKED


@pytest.mark.asyncio
async def test_an_unbounded_first_park_cannot_prove_emptiness(store, tmp_path, pg_url) -> None:
    """Without an older park bounding the walk, the oldest judged attempt's real
    commits are unknowable — a small park commit there must not read as empty."""
    run, attempts, gitea, cfg = await _seed(
        store, tmp_path, pg_url, attempts=2, park_churn={"window": 2}
    )
    branch = attempts[0].branch
    p1, p2 = "unbound-park1", "unbound-park2"
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=1, deletions=1, files=["a.py"]))
    gitea.seed_compare(
        REPO, p1, p2, [_fleet_commit(p2, [p1], additions=1, deletions=1, files=["a.py"])]
    )
    for attempt, sha in zip(attempts, (p1, p2), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert (await store.get_attempt(attempts[-1].id)).state == State.REVIEW
    assert await _churn_events(store, attempts[-1]) == []


@pytest.mark.asyncio
async def test_a_progressing_chain_is_left_alone(store, tmp_path, pg_url) -> None:
    """Efficiency 0.67, no verdicts, no failing CI: the chain is converging, so
    the sweep touches nothing."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    shas = _seed_progressing(gitea, "prog")
    for attempt, sha in zip(attempts, shas, strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert (await store.get_attempt(attempts[-1].id)).state == State.REVIEW
    assert await _churn_events(store, attempts[-1]) == []
    assert await gitea.list_comments(REPO, 1) == []


@pytest.mark.asyncio
async def test_repeated_blockers_trigger_despite_a_moving_tree(store, tmp_path, pg_url) -> None:
    """The tree advances but the newest two verdicts repeat the same located
    blockers (line numbers normalized away, WARN noise ignored): stuck."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    shas = _seed_progressing(gitea, "blk")
    for attempt, sha in zip(attempts, shas, strict=True):
        await _park(store, attempt, branch, sha)
    await store.add_event(
        attempts[0].id,
        EventKind.VERDICT,
        {
            "verdict": "held",
            "reason": "Findings:\n- [BLOCKING] src/a.py:42 — button rendered twice\n- [WARN] x.py — slow",
        },
    )
    await store.add_event(
        attempts[1].id,
        EventKind.VERDICT,
        {"verdict": "held", "reason": "Findings:\n- [BLOCKING] src/a.py:57 — button rendered twice"},
    )
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 1

    events = await _churn_events(store, attempts[-1])
    assert events[0].payload["trigger"] == "repeat-blockers"


@pytest.mark.asyncio
async def test_changed_blockers_do_not_trigger(store, tmp_path, pg_url) -> None:
    """Different located blockers across the two verdicts: the review moved, so
    the review trigger stays quiet."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    shas = _seed_progressing(gitea, "blk2")
    for attempt, sha in zip(attempts, shas, strict=True):
        await _park(store, attempt, branch, sha)
    await store.add_event(
        attempts[0].id,
        EventKind.VERDICT,
        {"verdict": "held", "reason": "Findings:\n- [BLOCKING] src/a.py:42 — button rendered twice"},
    )
    await store.add_event(
        attempts[1].id,
        EventKind.VERDICT,
        {"verdict": "held", "reason": "Findings:\n- [BLOCKING] src/b.py:9 — query unindexed"},
    )
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert await _churn_events(store, attempts[-1]) == []


@pytest.mark.asyncio
async def test_repeated_ci_failure_triggers(store, tmp_path, pg_url) -> None:
    """The same contexts failing on every park in a full window: stuck on CI the
    agent cannot fix from the branch."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    shas = _seed_progressing(gitea, "ci")
    for attempt, sha in zip(attempts, shas, strict=True):
        await _park(store, attempt, branch, sha)
    for sha in shas:
        gitea.set_ci(REPO, sha, "failure", {"ingest-ci": "failure", "mcp-ci": "success"})
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 1

    events = await _churn_events(store, attempts[-1])
    assert events[0].payload["trigger"] == "repeat-ci"
    assert "ingest-ci" in events[0].payload["detail"]


@pytest.mark.asyncio
async def test_ci_that_moves_does_not_trigger(store, tmp_path, pg_url) -> None:
    """Failing contexts that change across the window — or clear — are motion,
    not a stuck signature."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    shas = _seed_progressing(gitea, "ci2")
    for attempt, sha in zip(attempts, shas, strict=True):
        await _park(store, attempt, branch, sha)
    gitea.set_ci(REPO, shas[0], "failure", {"ingest-ci": "failure"})
    gitea.set_ci(REPO, shas[1], "failure", {"mcp-ci": "failure"})
    gitea.set_ci(REPO, shas[2], "success", {"ingest-ci": "success", "mcp-ci": "success"})
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert await _churn_events(store, attempts[-1]) == []


@pytest.mark.asyncio
async def test_the_walk_counts_fleet_commits_and_skips_merges_and_others(store, tmp_path, pg_url) -> None:
    """Between-park authorship: fleet commits count by name *or* email, while
    other authors' commits and merges are the base moving, not the attempt."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    p1, p2, p3 = "walk-park1", "walk-park2", "walk-park3"
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=60, files=["a.py"]))
    gitea.seed_compare(
        REPO,
        p1,
        p2,
        [
            _fleet_commit(p2, [p1], additions=60, files=["a.py"]),
            {
                "sha": "eric1",
                "author_name": "operator",
                "author_email": "e@x.test",
                "parents": ["x"],
                "additions": 500,
                "deletions": 500,
                "files": ["big.py"],
            },
            _fleet_commit("merg1", ["x", "y"], additions=500, deletions=500, files=["big.py"]),
        ],
    )
    gitea.seed_compare(
        REPO,
        p2,
        p3,
        [
            _fleet_commit(p3, [p2], additions=60, files=["a.py"]),
            {
                "sha": "fx1",
                "author_name": "fleet",
                "author_email": "other@x.test",
                "parents": ["x"],
                "additions": 10,
                "files": ["b.py"],
            },
            {
                "sha": "fx2",
                "author_name": "bot",
                "author_email": FLEET_EMAIL,
                "parents": ["x"],
                "additions": 10,
                "files": ["c.py"],
            },
        ],
    )
    gitea.seed_file_content(REPO, "a.py", p1, _text(100))
    gitea.seed_file_content(REPO, "a.py", p3, _text(100) + _text(5, start=100))
    gitea.seed_file_content(REPO, "b.py", p3, _text(10))
    gitea.seed_file_content(REPO, "c.py", p3, _text(10))
    for attempt, sha in zip(attempts, (p1, p2, p3), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 1

    events = await _churn_events(store, attempts[-1])
    assert events[0].payload["trigger"] == "oscillation"
    # 3 x 60 park lines + 10 + 10 fleet walk lines; the 2000 base lines excluded.
    assert events[0].payload["path_lines"] == 200
    # Net 5 on a.py plus the two new 10-line files.
    assert events[0].payload["displacement_lines"] == 25


@pytest.mark.asyncio
async def test_a_partial_walk_is_skipped_not_judged(store, tmp_path, pg_url) -> None:
    """A comparison that omits its walk is a lookup failure, not an empty diff:
    the branch is skipped and the live attempt keeps its state."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    p1, p2, p3 = "part-park1", "part-park2", "part-park3"
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=60, files=["a.py"]))
    gitea.seed_compare(REPO, p1, p2, None)  # partial
    gitea.seed_compare(REPO, p2, p3, [_fleet_commit(p3, [p2], additions=60, files=["a.py"])])
    for attempt, sha in zip(attempts, (p1, p2, p3), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert (await store.get_attempt(attempts[-1].id)).state == State.REVIEW
    assert await _churn_events(store, attempts[-1]) == []


@pytest.mark.asyncio
async def test_a_walk_missing_the_park_is_skipped(store, tmp_path, pg_url) -> None:
    """A walk that does not contain the park it bounds is incomplete: judging
    the attempt without its own savepoint would undercount toward a false
    empty verdict, so the branch is skipped."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    p1, p2, p3 = "nopark-park1", "nopark-park2", "nopark-park3"
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=60, files=["a.py"]))
    gitea.seed_compare(REPO, p1, p2, [_fleet_commit("stranger", [p1], additions=60, files=["a.py"])])
    gitea.seed_compare(REPO, p2, p3, [_fleet_commit(p3, [p2], additions=60, files=["a.py"])])
    for attempt, sha in zip(attempts, (p1, p2, p3), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert await _churn_events(store, attempts[-1]) == []


@pytest.mark.asyncio
async def test_a_non_file_blob_is_skipped(store, tmp_path, pg_url) -> None:
    """Displacement needs exact bytes: a touched path that reads as a non-file
    at either end skips the branch instead of half-diffing it."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    p1, p2, p3 = "blob-park1", "blob-park2", "blob-park3"
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=60, files=["a.py"]))
    gitea.seed_compare(REPO, p1, p2, [_fleet_commit(p2, [p1], additions=60, files=["a.py"])])
    gitea.seed_compare(REPO, p2, p3, [_fleet_commit(p3, [p2], additions=60, files=["a.py"])])
    gitea.seed_file_content(REPO, "a.py", p1, {"type": "dir"})
    gitea.seed_file_content(REPO, "a.py", p3, _text(100))
    for attempt, sha in zip(attempts, (p1, p2, p3), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert await _churn_events(store, attempts[-1]) == []


@pytest.mark.asyncio
async def test_an_over_cap_window_is_skipped(store, tmp_path, pg_url) -> None:
    """Two blob fetches per file bounds the read: past the file cap the branch
    waits rather than verdicts."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    p1, p2, p3 = "cap-park1", "cap-park2", "cap-park3"
    many = [f"bulk{i}.py" for i in range(51)]
    gitea.seed_commit(REPO, _fleet_commit(p1, ["base"], additions=60, files=many))
    gitea.seed_compare(REPO, p1, p2, [_fleet_commit(p2, [p1], additions=60, files=["a.py"])])
    gitea.seed_compare(REPO, p2, p3, [_fleet_commit(p3, [p2], additions=60, files=["a.py"])])
    for attempt, sha in zip(attempts, (p1, p2, p3), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert await _churn_events(store, attempts[-1]) == []
    assert "file_content" not in gitea.calls


@pytest.mark.asyncio
async def test_the_sweep_says_it_once(store, tmp_path, pg_url) -> None:
    """The ledger verdict dedupes: a second tick parks nothing and comments nothing."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, attempts=3)
    branch = attempts[0].branch
    shas = _seed_oscillating(gitea, "once")
    for attempt, sha in zip(attempts, shas, strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 1
    assert await loop.sweep_park_churn() == 0

    assert len(await _churn_events(store, attempts[-1])) == 1
    comments = await gitea.list_comments(REPO, 1)
    assert sum("Park-churn" in c.body for c in comments) == 1


@pytest.mark.asyncio
async def test_a_running_chain_is_not_judged(store, tmp_path, pg_url) -> None:
    """The latest attempt mid-flight: the chain is still moving, so the sweep
    reads nothing and judges nothing."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, state=State.RUNNING, attempts=3)
    branch = attempts[0].branch
    for attempt, sha in zip(attempts, ("run-p1", "run-p2", "run-p3"), strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert (await store.get_attempt(attempts[-1].id)).state == State.RUNNING
    assert "compare" not in gitea.calls
    assert "get_commit" not in gitea.calls


@pytest.mark.asyncio
async def test_a_landed_chain_is_never_churn(store, tmp_path, pg_url) -> None:
    """The latest attempt done: the chain converged by definition, whatever the
    old parks look like."""
    run, attempts, gitea, cfg = await _seed(store, tmp_path, pg_url, state=State.DONE, attempts=3)
    branch = attempts[0].branch
    shas = _seed_oscillating(gitea, "done")
    for attempt, sha in zip(attempts, shas, strict=True):
        await _park(store, attempt, branch, sha)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 0

    assert await _churn_events(store, attempts[-1]) == []
    assert await gitea.list_comments(REPO, 1) == []


@pytest.mark.asyncio
async def test_parks_are_bounded_per_tick(store, tmp_path, pg_url) -> None:
    """Two churning branches, one park of budget: the first (sorted) branch
    parks and the other waits for the next tick."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, pg_url=pg_url, park_churn={"max_parks_per_tick": 1})
    gitea = FakeGitea()
    await seed_model(store)
    latests: list[Any] = []
    for issue in (1, 2):
        gitea.seed_issue(REPO, issue, "a prod job keeps failing", labels=["bug"])
        run, first = await make_attempt(store, issue=issue, state=State.PARKED)
        second = await store.create_attempt(
            run.id, 2, branch=first.branch, harness="fake", node="test-node", state=State.PARKED
        )
        third = await store.create_attempt(
            run.id, 3, branch=first.branch, harness="fake", node="test-node", state=State.REVIEW
        )
        shas = _seed_oscillating(gitea, f"b{issue}")
        for attempt, sha in zip((first, second, third), shas, strict=True):
            await _park(store, attempt, first.branch, sha)
        latests.append(third)
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    assert await loop.sweep_park_churn() == 1

    states = [(await store.get_attempt(a.id)).state for a in latests]
    assert sorted(states) == [State.PARKED, State.REVIEW]
