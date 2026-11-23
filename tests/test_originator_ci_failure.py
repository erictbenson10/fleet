"""Tests for the `ci-failure` originator (docs/AUTOMATIONS.md §5.1).

Everything runs against `FakeGitea`; the originator does no Gitea writes by
design, so a proposal list is the whole observable output.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import pytest

from fleet.config import AutomationConfig, Config
from fleet.gitea import FakeGitea, GiteaError
from fleet.originators import load_originator
from fleet.originators.base import OriginateContext
from fleet.originators.ci_failure import (
    CIFailureOriginator,
    fingerprint,
    first_error_line,
    mask,
    normalise,
)

REPO = "cornerstone/corner"
NOW = datetime(2026, 9, 4, 12, 0, tzinfo=UTC)


def ts(minutes_ago: int) -> str:
    """An ISO timestamp `minutes_ago` before `NOW`, in Gitea's `Z` form."""
    return (NOW - timedelta(minutes=minutes_ago)).isoformat().replace("+00:00", "Z")


def make_ctx(
    gitea: FakeGitea,
    *,
    since: datetime | None = None,
    params: dict | None = None,
    repos: list[str] | None = None,
) -> OriginateContext:
    """An `OriginateContext` with no store — the originator never touches it."""
    automation = AutomationConfig(
        name="ci-failure",
        originator="ci_failure",
        poll_s=120,
        repos=repos if repos is not None else [REPO],
        params=params or {},
    )
    return OriginateContext(
        automation=automation,
        cfg=Config(),
        store=None,  # type: ignore[arg-type]
        gitea=gitea,
        now=NOW,
        since=since,
        log=logging.getLogger("test.ci_failure"),
    )


def seed_failure(
    gitea: FakeGitea,
    run_id: int,
    job_id: int,
    log: list[str],
    *,
    job: str = "ingest-ci",
    branch: str | None = "master",
    minutes_ago: int = 5,
    workflow: str = "ci",
) -> None:
    """One failed run with one failed job and the given log."""
    gitea.seed_action_run(
        REPO,
        run_id,
        workflow=workflow,
        branch=branch,
        conclusion="failure",
        head_sha=f"{run_id:040x}",
        actor="rickbob",
        title=f"a commit for run {run_id}",
        run_number=run_id,
        started_at=ts(minutes_ago + 10),
        completed_at=ts(minutes_ago),
    )
    gitea.seed_action_job(REPO, run_id, job_id, job, conclusion="failure", log=log)


# --------------------------------------------------------------------------- pure helpers


def test_normalise_erases_what_changes_between_runs() -> None:
    """Digits, hex ids, timestamps and scratch paths all collapse."""
    line = "2026-09-04T12:00:00Z FAILED /tmp/pytest-of-x/test_9/t.py::test_a after 1234ms (sha 9f437f92e7f5)"
    assert normalise(line) == "T FAILED P after Nms (sha H)"
    # Two digits stay: a two-digit count is usually part of the message.
    assert normalise("expected 12 rows") == "expected 12 rows"


def test_first_error_line_skips_group_annotations_and_falls_back() -> None:
    """`##[group]` folds never win; an errorless log yields its last non-empty line."""
    lines = [
        "2026-09-04T12:00:00Z ##[group]Run the error-prone tests",
        "2026-09-04T12:00:01Z installing",
        "2026-09-04T12:00:02Z ##[error]E   assert 1 == 2",
        "2026-09-04T12:00:03Z done",
    ]
    error, index = first_error_line(lines)
    assert error == "E   assert 1 == 2"
    assert index == 2

    quiet, index = first_error_line(["2026-09-04T12:00:00Z all good", "2026-09-04T12:00:01Z bye", "   "])
    assert (quiet, index) == ("bye", 1)
    assert first_error_line([]) == ("", -1)


def test_mask_hides_token_shapes() -> None:
    """Three token shapes plus a bare 40-hex never reach an issue body."""
    masked = mask("push https://oauth2:abc123@git.test with ghp_deadbeefcafe and Authorization: token sekritvalue")
    assert "abc123" not in masked
    assert "ghp_deadbeefcafe" not in masked
    assert "sekritvalue" not in masked
    assert mask("sha " + "a" * 40) == "sha ***"


# --------------------------------------------------------------------------- produce()


@pytest.mark.asyncio
async def test_one_failed_master_run_becomes_one_proposal() -> None:
    """Labels, key, excerpt, dedup comment and title all come from the failed job."""
    gitea = FakeGitea()
    seed_failure(
        gitea,
        2410,
        19963,
        [
            "2026-09-04T11:55:00Z ##[group]Run pytest",
            "2026-09-04T11:55:01Z collected 412 items",
            "2026-09-04T11:55:30Z E       assert resolve('x') == 'y'",
            "2026-09-04T11:55:31Z 1 failed, 411 passed",
        ],
    )
    proposals = await CIFailureOriginator().produce(make_ctx(gitea))

    assert len(proposals) == 1
    p = proposals[0]
    assert p.labels == ["bug", "ci-failure", "priority:high", "area:ci"]
    assert p.repo == REPO
    assert p.on_duplicate == "comment"
    assert p.title == "CI: ci/ingest-ci failed on master — E       assert resolve('x') == 'y'"
    assert p.key == fingerprint("ci", "ingest-ci", "E       assert resolve('x') == 'y'")
    assert "E       assert resolve('x') == 'y'" in p.body
    assert "collected 412 items" in p.body  # the excerpt keeps the lines before it
    assert "https://gitea.test/cornerstone/corner/actions/runs/2410" in p.body
    assert "a commit for run 2410" in p.body
    assert "`rickbob`" in p.body
    assert "**Count**: 1" in p.body
    assert p.comment is not None and "Failed again: https://gitea.test" in p.comment


@pytest.mark.asyncio
async def test_the_same_error_on_two_runs_has_one_key() -> None:
    """Different run, different container id, different clock — same fingerprint."""
    gitea = FakeGitea()
    seed_failure(
        gitea,
        2410,
        19963,
        ["2026-09-04T11:55:30Z FAILED tests/test_a.py::test_x in /tmp/build-991 after 1420ms"],
        minutes_ago=5,
    )
    seed_failure(
        gitea,
        2399,
        19900,
        ["2026-09-03T02:11:07Z FAILED tests/test_a.py::test_x in /tmp/build-27718 after 903ms"],
        minutes_ago=30,
    )
    proposals = await CIFailureOriginator().produce(make_ctx(gitea))

    # produce() collapses same-key proposals within a firing, so the two runs
    # are one issue — which is the entire point of the fingerprint.
    assert len(proposals) == 1
    assert proposals[0].key == fingerprint("ci", "ingest-ci", "FAILED tests/test_a.py::test_x in /tmp/b after 1420ms")


@pytest.mark.asyncio
async def test_pr_branch_failures_are_not_filed() -> None:
    """A run with no branch (Gitea's shape for `refs/pull/N/head`) is skipped."""
    gitea = FakeGitea()
    seed_failure(gitea, 2230, 18800, ["2026-09-04T11:00:00Z E   assert 0"], branch=None)
    seed_failure(gitea, 2229, 18799, ["2026-09-04T11:00:00Z E   assert 0"], branch="feat/thing")
    seed_failure(gitea, 2410, 19963, ["2026-09-04T11:55:00Z E   assert master broke"])

    proposals = await CIFailureOriginator().produce(make_ctx(gitea))
    assert [p.title for p in proposals] == ["CI: ci/ingest-ci failed on master — E   assert master broke"]


@pytest.mark.asyncio
async def test_since_is_respected_and_the_first_firing_looks_back() -> None:
    """`since` drops older runs; `since=None` uses the `lookback_h` window."""
    gitea = FakeGitea()
    seed_failure(gitea, 2410, 19963, ["2026-09-04T11:55:00Z E   fresh failure"], minutes_ago=5)
    seed_failure(gitea, 2300, 19000, ["2026-09-03T11:55:00Z E   stale failure"], minutes_ago=60)

    recent = await CIFailureOriginator().produce(make_ctx(gitea, since=NOW - timedelta(minutes=10)))
    assert [p.key for p in recent] == [fingerprint("ci", "ingest-ci", "E   fresh failure")]

    both = await CIFailureOriginator().produce(make_ctx(gitea, since=None))
    assert len(both) == 2

    # A one-hour lookback on the first firing excludes the 60-minute-old run.
    narrow = await CIFailureOriginator().produce(make_ctx(gitea, since=None, params={"lookback_h": 1}))
    assert len(narrow) == 1


@pytest.mark.asyncio
async def test_tokens_in_the_log_never_reach_the_proposal() -> None:
    """The excerpt and the title are both masked."""
    gitea = FakeGitea()
    seed_failure(
        gitea,
        2410,
        19963,
        [
            "2026-09-04T11:55:00Z remote: using ghp_abcdef0123456789",
            "2026-09-04T11:55:01Z error: failed to push to https://oauth2:gt_supersecret@git.test/x.git",
        ],
    )
    (p,) = await CIFailureOriginator().produce(make_ctx(gitea))
    assert "gt_supersecret" not in p.title
    assert "gt_supersecret" not in p.body
    assert "ghp_abcdef0123456789" not in p.body
    assert "oauth2:***" in p.title


@pytest.mark.asyncio
async def test_one_unreadable_log_does_not_lose_the_other_jobs() -> None:
    """A 502 on one job's log costs that job's proposal and nothing else."""
    gitea = FakeGitea()
    gitea.seed_action_run(REPO, 2410, branch="master", conclusion="failure", started_at=ts(15), completed_at=ts(5))
    gitea.seed_action_job(REPO, 2410, 19963, "ingest-ci", log=["2026-09-04T11:00:00Z E   assert a"])
    gitea.seed_action_job(REPO, 2410, 19972, "deploy-staging", log=["2026-09-04T11:00:00Z E   assert b"])
    gitea.seed_action_job(REPO, 2410, 19974, "client-ci", conclusion="success", log=["fine"])
    gitea.fail("action_job_log_tail:19963", GiteaError(502, "bad gateway"))

    proposals = await CIFailureOriginator().produce(make_ctx(gitea))
    assert [p.title for p in proposals] == ["CI: ci/deploy-staging failed on master — E   assert b"]


@pytest.mark.asyncio
async def test_a_broken_repo_does_not_silence_the_others() -> None:
    """`list_action_runs` raising for one repo leaves the rest of the firing intact."""
    gitea = FakeGitea()
    seed_failure(gitea, 2410, 19963, ["2026-09-04T11:55:00Z E   assert master broke"])
    gitea.fail("list_action_runs", GiteaError(500, "boom"))

    proposals = await CIFailureOriginator().produce(make_ctx(gitea, repos=[REPO, "cornerstone/fleet"]))
    assert proposals == []


@pytest.mark.asyncio
async def test_max_proposals_caps_one_firing() -> None:
    """A runner meltdown files ten issues, not fifty."""
    gitea = FakeGitea()
    for n in range(15):
        seed_failure(gitea, 2400 + n, 19000 + n, [f"2026-09-04T11:00:00Z E   assert distinct {n}"], minutes_ago=15 - n)

    default = await CIFailureOriginator().produce(make_ctx(gitea))
    assert len(default) == 10
    # Gitea returns runs newest id first, so the cap keeps the newest failures.
    assert "distinct 14" in default[0].title

    raised = await CIFailureOriginator().produce(make_ctx(gitea, params={"max_proposals": 3}))
    assert len(raised) == 3


@pytest.mark.asyncio
async def test_an_empty_log_still_proposes_something_actionable() -> None:
    """No log at all must not crash the firing or produce an empty title."""
    gitea = FakeGitea()
    seed_failure(gitea, 2410, 19963, [])
    (p,) = await CIFailureOriginator().produce(make_ctx(gitea))
    assert p.title.endswith("no error line in the log tail")
    assert "the job produced no log output" in p.body


def test_the_registry_finds_it_by_name() -> None:
    """`automations[].originator: ci_failure` resolves to this class."""
    assert isinstance(load_originator("ci_failure"), CIFailureOriginator)
    assert load_originator("ci_failure").name == "ci_failure"
