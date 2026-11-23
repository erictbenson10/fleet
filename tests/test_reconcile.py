"""Reconcile loop tests (spec §9, acceptance §10.2, §10.5, §10.7).

Everything here runs against a real Postgres, a real git remote (a local bare
repo) and `FakeGitea`; only the model is absent, replaced by a scripted harness
that drives the sentinel's real hooks.
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from wp2_support import (
    REPO,
    critic_harness,
    fixing_harness,
    git,
    make_attempt,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
    seed_route,
    with_acceptance_plan,
)

from fleet import daemon
from fleet.admit import admit
from fleet.gitea import FakeGitea
from fleet.harness.base import HarnessResult
from fleet.harness.fake import FakeHarness
from fleet.model import EventKind, FailureClass, ModelRef, Outcome, Policy, State, Verdict
from fleet.reconcile import (
    ADVISORY_LABEL,
    HELD_LABEL,
    HUMAN_REBASE_MARKER,
    NEEDS_HUMAN_LABEL,
    PARKED_EVENT,
    VERDICT_RE,
    Reconcile,
    TickReport,
    fallback_workflow,
    parse_review,
    parse_verdict,
    staging_smoke,
    triage,
)
from fleet.sentinel import Sentinel, branch_name
from fleet.store import TICK_REPORT_KEY, Store  # noqa: I001


async def test_retry_backoff_comes_from_config_when_env_unset(store, tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FLEET_RETRY_BACKOFF_S", raising=False)
    make_origin(tmp_path)
    cfg = make_config(tmp_path, retry_backoff_s=7)
    await seed_model(store)
    loop = Reconcile(
        store,
        cfg,
        gitea=FakeGitea(),
        node=cfg.node.name,
        origin_for=lambda repo: str(tmp_path / "origins" / f"{repo}.git"),
        harness_factory=lambda attempt: FakeHarness([("exit", "done", "nothing to do")]),
        critic_factory=lambda attempt, pod: critic_harness("advisory", "no critic wired"),
    )
    assert loop.retry_backoff == 7


async def test_retry_backoff_env_overrides_config(store, tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLEET_RETRY_BACKOFF_S", "3")
    make_origin(tmp_path)
    cfg = make_config(tmp_path, retry_backoff_s=7)
    await seed_model(store)
    loop = Reconcile(
        store,
        cfg,
        gitea=FakeGitea(),
        node=cfg.node.name,
        origin_for=lambda repo: str(tmp_path / "origins" / f"{repo}.git"),
        harness_factory=lambda attempt: FakeHarness([("exit", "done", "nothing to do")]),
        critic_factory=lambda attempt, pod: critic_harness("advisory", "no critic wired"),
    )
    assert loop.retry_backoff == 3  # env still wins over cfg.retry_backoff_s


@pytest.fixture
async def world(store, tmp_path):
    """A reconcile loop over one repo with one `bug` issue."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop, "tmp_path": tmp_path}


# ------------------------------------------------------------------ triage v1


@pytest.mark.parametrize(
    "labels,change_class,owner",
    [
        (["bug"], "code-shaped", "agent"),
        (["bug", "geometry"], "risky-diff", "agent"),
        # The namespaced form is what corner actually labels its UI bugs with.
        # A bare "ui" in the risk list used to match none of them, so every UI
        # bug routed `code-shaped` and shipped with no screenshot required.
        (["bug", "area:ui"], "ui", "agent"),
        (["bug", "migration"], "human-only", "human"),
        (["bug", "security"], "human-only", "human"),
        (["bug", "money"], "human-only", "human"),
        (["bug", "pii"], "human-only", "human"),
    ],
)
def test_triage_rules(tmp_path, labels, change_class, owner) -> None:
    cfg = make_config(tmp_path)
    route = triage(cfg, REPO, 7, labels, decided_by="triage:rules")
    assert (route.change_class, route.owner) == (change_class, owner)
    assert route.required_evidence == cfg.required_evidence(change_class)


# ------------------------------------------------------- §10.2 the label diff


async def test_label_diff_creates_one_run_per_issue_and_is_idempotent(world) -> None:
    gitea: FakeGitea = world["gitea"]
    store = world["store"]
    gitea.seed_issue(REPO, 2, "Second bug", labels=["bug"])
    loop: Reconcile = world["loop"]

    created = await loop.label_diff()
    assert len(created) == 2
    runs = await store.list_runs(open_only=True)
    assert sorted(r.issue for r in runs) == [1, 2]
    assert len(await store.list_attempts([State.QUEUED])) == 2

    # A second pass sees no label change and does nothing.
    assert await loop.label_diff() == []
    assert len(await store.list_runs(open_only=True)) == 2


async def test_human_relabel_updates_the_route(world) -> None:
    store = world["store"]
    loop: Reconcile = world["loop"]
    await loop.label_diff()
    route = await store.get_route(REPO, 1)
    assert (route.owner, route.decided_by) == ("agent", "triage:rules")

    await world["gitea"].set_labels(REPO, 1, add=["area:ui"])
    await loop.label_diff()
    route = await store.get_route(REPO, 1)
    assert route.change_class == "ui"
    assert route.owner == "agent"
    assert route.decided_by == "human:relabel"
    assert sorted(route.labels_seen) == ["area:ui", "bug"]


def test_ui_label_matches_namespaced_taxonomies(tmp_path) -> None:
    """`area:ui` must route as UI, and a UI route must demand a screenshot.

    This is the regression that shipped silently: the risk list said `ui`, the
    target repo labels `area:ui`, nothing matched, and every UI bug was fixed
    as `code-shaped` with no visual evidence required. The failure had no
    symptom other than UI fixes nobody had looked at.
    """
    cfg = make_config(tmp_path)
    route = triage(cfg, REPO, 7, ["bug", "area:ui"], decided_by="triage:rules")
    assert route.change_class == "ui"
    assert "screenshot" in route.required_evidence, "a UI route demands no screenshot"

    # Back-compat: a deployment whose risk list still says the bare name keeps
    # working — the predicate matches the form, the config picks the string.
    bare = make_config(tmp_path, labels={"trigger": ["bug"], "skip": [], "risk": ["ui"]})
    assert triage(bare, REPO, 7, ["bug", "ui"], decided_by="triage:rules").change_class == "ui"

    # An unrelated namespaced label must not be mistaken for the UI one.
    other = triage(cfg, REPO, 7, ["bug", "area:pipeline"], decided_by="triage:rules")
    assert other.change_class == "code-shaped"


async def test_skip_label_creates_no_run(world) -> None:
    await world["gitea"].set_labels(REPO, 1, add=["blocked"])
    loop: Reconcile = world["loop"]
    assert await loop.label_diff() == []
    assert await world["store"].list_runs(open_only=True) == []


async def test_an_issue_without_a_trigger_label_creates_no_run(world) -> None:
    """The trigger label is the whole contract: no label, no route, no run."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    gitea.seed_issue(REPO, 7, "Nobody labelled this", body="just an issue", labels=[])
    gitea.seed_issue(REPO, 8, "Labelled but not a trigger", body="", labels=["area:client"])

    created = await loop.label_diff()
    assert [r.issue for r in created] == [1]  # only the `bug` issue from the fixture
    assert [r.issue for r in await store.list_runs(open_only=True)] == [1]
    assert await store.get_route(REPO, 7) is None
    assert await store.get_route(REPO, 8) is None
    assert sorted((await store.get_route(REPO, 1)).labels_seen) == ["bug"]


async def test_config_trigger_labels_are_authoritative(store, tmp_path, caplog) -> None:
    """A shadowed node must stay shadowed.

    `workflows/bugfix.yaml` declares `trigger.labels: [bug]`, and the loop used
    to *union* that with `config.labels.trigger`. So a node deliberately
    configured onto `[fleet]` — the whole shadow-mode safety switch — picked up
    every `bug` issue anyway, putting two agents on issues agent-dispatch owns.
    Config decides what may start a run; a workflow only says which workflow a
    triggered label routes to.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path, labels={"trigger": ["fleet"]})
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Owned by agent-dispatch", body="", labels=["bug"])
    gitea.seed_issue(REPO, 2, "Ours to run", body="", labels=["fleet"])
    with caplog.at_level("WARNING"):
        loop = make_reconcile(store, cfg, gitea, tmp_path)  # loads the real workflows/ dir

    assert loop.workflows["bugfix"].trigger.labels == ["bug"]  # the file still says bug
    assert loop.trigger_labels() == {"fleet": "bugfix"}
    assert "workflow bugfix is skipped" in caplog.text

    created = await loop.label_diff()
    assert [r.issue for r in created] == [2]
    assert await store.get_route(REPO, 1) is None  # the `bug` issue is not even routed
    assert [r.issue for r in await store.list_runs(open_only=True)] == [2]


def _write_workflow(directory, name: str, labels: list[str]) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.yaml").write_text(
        f"name: {name}\ntrigger:\n  labels: {labels}\nstages:\n  - id: fix\n",
        encoding="utf-8",
    )


async def test_a_workflow_selects_which_workflow_a_configured_label_routes_to(store, tmp_path, caplog) -> None:
    """`trigger.labels` still routes — it just cannot widen what config allows."""
    make_origin(tmp_path)
    wf_dir = tmp_path / "workflows"
    _write_workflow(wf_dir, "bugfix", ["bug"])
    _write_workflow(wf_dir, "chore", ["chore"])
    _write_workflow(wf_dir, "docsfix", ["docs"])  # claims a label config does not list
    cfg = make_config(tmp_path, labels={"trigger": ["bug", "chore", "release"]})
    gitea = FakeGitea()
    with caplog.at_level("WARNING"):
        loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(wf_dir))

    assert loop.trigger_labels() == {
        "bug": "bugfix",  # claimed by a workflow
        "chore": "chore",  # claimed by a different workflow
        "release": "bugfix",  # configured, unclaimed -> the default workflow
    }
    assert "docs" not in loop.trigger_labels()
    assert "workflow docsfix is skipped" in caplog.text


async def test_a_server_that_ignores_the_labels_filter_still_only_runs_labelled_issues(store, tmp_path) -> None:
    """Gitea drops an unknown label from the filter and answers with *every* open
    issue — the live 16-stray-runs bug. The filter is a hint; the issue's own
    labels are the authority."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)

    class UnfilteredGitea(FakeGitea):
        async def list_issues(self, repo, *, labels=None, state="open"):  # noqa: ARG002 - the filter is the point
            return await super().list_issues(repo, labels=None, state=state)

    gitea = UnfilteredGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="", labels=["bug"])
    for n in range(2, 12):
        gitea.seed_issue(REPO, n, f"Untouched issue {n}", body="", labels=[])

    loop = make_reconcile(store, cfg, gitea, tmp_path)
    created = await loop.label_diff()
    assert [r.issue for r in created] == [1]
    assert [r.issue for r in await store.list_runs(open_only=True)] == [1]
    assert len(await store.list_attempts()) == 1


async def test_create_run_refuses_an_untriggered_issue_even_when_called_directly(store, tmp_path) -> None:
    """The last gate before a clone: `_maybe_create_run` re-asserts the invariant."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    issue = gitea.seed_issue(REPO, 4, "No trigger here", body="", labels=["area:client"])
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    route = await store.upsert_route(
        triage(cfg, REPO, 4, ["area:client"], decided_by="triage:rules", workflow="bugfix")
    )
    assert route.owner == "agent"
    assert await loop._maybe_create_run(REPO, issue, route) is None  # noqa: SLF001 - the invariant is the unit
    assert await store.list_runs(open_only=True) == []


async def test_human_owned_route_creates_no_run(world) -> None:
    await world["gitea"].set_labels(REPO, 1, add=["migration"])
    loop: Reconcile = world["loop"]
    assert await loop.label_diff() == []
    route = await world["store"].get_route(REPO, 1)
    assert route.owner == "human"


# ------------------------------------------------ the fix stage's tool policy


async def test_a_run_carries_the_tool_allowlist_its_workflow_declares(store, tmp_path) -> None:
    """The fix stage's `pod.tools` is the attempt's `policy.tools` — not `[]`.

    The dispatcher reads an empty allowlist as "nothing declared yet → allow",
    so before cornerstone/fleet#97 every attempt ran with the full tool surface
    no matter what its workflow declared: the stated policy was decorative.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Allowlist check", body="", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path)  # loads the real workflows/ dir
    declared = loop.workflows["bugfix"].stage("fix").pod.tools
    assert declared  # the packaged workflow does declare an allowlist

    created = await loop.label_diff()
    assert [r.issue for r in created] == [1]
    (attempt,) = await store.list_attempts()
    assert attempt.policy.tools == list(declared)


async def test_the_fix_stage_tool_list_copies_onto_the_attempt(store, tmp_path) -> None:
    make_origin(tmp_path)
    wf_dir = tmp_path / "workflows"
    wf_dir.mkdir()
    (wf_dir / "bugfix.yaml").write_text(
        "name: bugfix\n"
        "trigger:\n"
        "  labels: [bug]\n"
        "stages:\n"
        "  - id: fix\n"
        "    pod:\n"
        "      tools: [git.status, git.commit, tests.run]\n",
        encoding="utf-8",
    )
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Scoped tools", body="", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(wf_dir))

    created = await loop.label_diff()
    assert [r.issue for r in created] == [1]
    (attempt,) = await store.list_attempts()
    assert attempt.policy.tools == ["git.status", "git.commit", "tests.run"]


async def test_a_workflow_without_declared_tools_keeps_the_open_policy(store, tmp_path) -> None:
    """No `pod.tools` on the fix stage → an empty list → the dispatcher still allows all.

    A daemon with no `workflows/` directory (the fallback shape) and a workflow
    that simply does not declare tools must not suddenly refuse calls.
    """
    make_origin(tmp_path)
    wf_dir = tmp_path / "workflows"
    wf_dir.mkdir()
    (wf_dir / "bugfix.yaml").write_text(
        "name: bugfix\ntrigger:\n  labels: [bug]\nstages:\n  - id: fix\n", encoding="utf-8"
    )
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Undeclared tools", body="", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(wf_dir))

    created = await loop.label_diff()
    assert [r.issue for r in created] == [1]
    (attempt,) = await store.list_attempts()
    assert attempt.policy.tools == []
    assert attempt.policy.allows("git.push")  # empty allowlist still means "allow"


async def test_a_consumed_attempt_leaves_the_allowlist_on_its_retry(store, tmp_path) -> None:
    """A failed attempt parks `n` and queues `n+1` on the same branch.

    The retry is a new attempt, so the workflow's allowlist must land on it
    too — otherwise every retried attempt (the common case: `attempts: 3`)
    runs with `tools = []`, which the dispatcher reads as "allow all" (#97).
    """
    wf_dir = tmp_path / "workflows"
    wf_dir.mkdir()
    (wf_dir / "bugfix.yaml").write_text(
        "name: bugfix\n"
        "trigger:\n"
        "  labels: [bug]\n"
        "stages:\n"
        "  - id: fix\n"
        "    attempts: 3\n"
        "    pod:\n"
        "      tools: [git.status, git.commit, tests.run]\n",
        encoding="utf-8",
    )
    cfg = make_config(tmp_path)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(wf_dir))

    run, attempt = await make_attempt(store)
    await loop._consume_attempt(run, attempt, "tests failed", FailureClass.TASK)  # noqa: SLF001 - the invariant is the unit

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2]
    (retry,) = (a for a in attempts if a.n == 2)
    assert retry.state is State.QUEUED
    assert retry.policy.tools == ["git.status", "git.commit", "tests.run"]


async def test_admission_refreshes_the_allowlist_from_the_current_workflow(store, tmp_path) -> None:
    """A workflow edit must reach attempts that were queued before it deployed.

    `policy.tools` is copied onto the attempt at creation and re-read on every
    tool call, so adding a tool to `workflows/*.yaml` (ci.status, #228) left
    every already-queued attempt — and each of its retries — denied the very
    call its prompt told it to make. Admission re-copies the stage's list; the
    rest of the policy (interactive, limits) is untouched.
    """
    make_origin(tmp_path)
    wf_dir = tmp_path / "workflows"
    wf_dir.mkdir()
    (wf_dir / "bugfix.yaml").write_text(
        "name: bugfix\ntrigger:\n  labels: [bug]\nstages:\n  - id: fix\n    pod:\n"
        "      tools: [git.status, git.commit, tests.run, ci.status]\n",
        encoding="utf-8",
    )
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(wf_dir))
    _, attempt = await _fresh_attempt_on_issue(store, gitea, 31)
    stale = Policy(tools=["git.status", "git.commit", "tests.run"], interactive=True, wall_s=123)
    await store.set_policy(attempt.id, stale, by="test:stale")

    started = await loop.admit_queued()
    try:
        assert [a.id for a in started] == [attempt.id]
        policy = await store.get_policy(attempt.id)
        assert policy.tools == ["git.status", "git.commit", "tests.run", "ci.status"]
        assert policy.allows("ci.status")
        assert (policy.interactive, policy.wall_s) == (True, 123), "only the allowlist is refreshed"
        events = await store.list_events(attempt_id=attempt.id, kind=EventKind.POLICY, limit=5)
        assert events and events[0].payload["by"] == "fleet:admit"
    finally:
        await loop.shutdown()


async def test_admission_leaves_an_undeclared_allowlist_alone(store, tmp_path) -> None:
    """A stage with no `pod.tools` must not wipe a list a human set on the row."""
    make_origin(tmp_path)
    wf_dir = tmp_path / "workflows"
    wf_dir.mkdir()
    (wf_dir / "bugfix.yaml").write_text(
        "name: bugfix\ntrigger:\n  labels: [bug]\nstages:\n  - id: fix\n", encoding="utf-8"
    )
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(wf_dir))
    _, attempt = await _fresh_attempt_on_issue(store, gitea, 32)
    await store.set_policy(attempt.id, Policy(tools=["git.status"]), by="human:operator")

    started = await loop.admit_queued()
    try:
        assert [a.id for a in started] == [attempt.id]
        assert (await store.get_policy(attempt.id)).tools == ["git.status"]
    finally:
        await loop.shutdown()


# ------------------------------------------------- §10.5 the W1 happy path


async def test_happy_path_merges_and_closes(world) -> None:
    """§10.5 end to end: fix → verify → push → CI → independent critic → merge → close."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]

    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert len(attempts) == 1
    assert attempts[0].state is State.CI_WAIT

    # The branch is on the remote with `closes` already neutralised, and a PR is open.
    origin = world["tmp_path"] / "origins" / f"{REPO}.git"
    assert attempts[0].branch in git("branch", "--list", cwd=origin)
    pr = await gitea.get_pr_for_branch(REPO, attempts[0].branch)
    assert pr is not None and "refs #1" in pr.body

    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success", "lint": "skipped"})
    await loop.tick()
    await loop.wait_idle()

    attempt = await store.get_attempt(attempts[0].id)
    run = await store.get_run(attempt.run_id)
    assert attempt.state is State.DONE
    assert attempt.outcome is Outcome.DONE

    verdicts = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=5)
    assert verdicts and verdicts[0].payload["verdict"] == str(Verdict.APPROVED)
    assert verdicts[0].payload["independent"] is True, "critic prompt differs from the author's"

    merged = [p for p in gitea.prs.get(REPO, []) if p.merged]
    assert len(merged) == 1
    assert (await gitea.get_issue(REPO, 1)).state == "closed"
    bodies = [c.body for c in gitea.comments_for(REPO, 1)]
    assert any(f"<!-- fleet:outcome run={run.id} -->" in b for b in bodies)
    assert any("**approved**" in b for b in bodies)


async def test_ci_red_starts_the_next_attempt(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    first = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, first.branch)
    gitea.set_ci(REPO, pr.head_sha, "failure", {"fleet-ci": "failure"})
    # A raw failure alone may be infrastructure; repair requires test evidence.
    gitea.diagnostics = {
        (REPO, pr.head_sha): {
            "jobs": [
                {"id": 1, "run_id": 2, "status": "failure", "log_excerpt": "FAILED tests/test_security.py::test_gate"}
            ],
            "errors": [],
        }
    }

    await loop.poll_ci()
    attempts = await store.list_attempts(run_id=first.run_id)
    assert [a.n for a in attempts] == [1, 2]
    assert attempts[0].state is State.PARKED
    assert attempts[1].state is State.QUEUED
    assert attempts[1].branch == first.branch  # the branch is reused, not recreated


async def test_verify_gate_failure_never_pushes(store, tmp_path) -> None:
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Needs evidence", labels=["bug"])
    # A harness that changes code but records no evidence at all.
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: fixing_harness(evidence=()))
    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2]
    assert attempts[0].state is State.PARKED
    assert "missing evidence: tests-red-green" in attempts[0].reason
    assert gitea.prs.get(REPO) in (None, [])
    origin = tmp_path / "origins" / f"{REPO}.git"
    assert attempts[0].branch not in git("branch", "--list", cwd=origin)


# ------------------------------------------------------ §10.7 attempt counting


async def test_infra_failure_retries_the_same_n(world) -> None:
    store, loop = world["store"], world["loop"]
    loop.harness_factory = lambda a: FakeHarness([("raise", ConnectionError, "connection refused by 10.0.3.31")])
    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert len(attempts) == 1, "an infra failure must never consume an attempt"
    assert attempts[0].n == 1
    assert attempts[0].state is State.QUEUED
    assert attempts[0].branch  # kept for the retry
    failures = await store.list_events(attempt_id=attempts[0].id, kind=EventKind.FAILURE, limit=10)
    assert any(e.payload.get("failure_class") == FailureClass.INFRA for e in failures)


async def test_task_failure_increments_n_and_third_parks(world) -> None:
    store, loop = world["store"], world["loop"]
    # A different summary per attempt, so the fingerprints differ and the
    # attempt ceiling — not the fingerprint rule — is what parks the run.
    variants = {1: "no idea alpha", 2: "no idea beta", 3: "no idea gamma"}
    loop.harness_factory = lambda a: FakeHarness([("tokens", 100, 10), ("exit", "done", variants[a.n])])

    for _ in range(3):
        await loop.tick()
        await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2, 3]
    assert [a.state for a in attempts] == [State.PARKED, State.PARKED, State.PARKED]
    assert attempts[2].failure_class is FailureClass.TASK
    assert "attempt 3 of 3" in attempts[2].reason
    run = await store.get_run(attempts[0].run_id)
    assert run.closed_at is not None

    # A fourth tick starts nothing: the run is closed and no attempt is queued.
    await loop.tick()
    await loop.wait_idle()
    assert len(await store.list_attempts()) == 3


# ------------------------------- fleet-testbed#34: a finished turn is a result


class PodThatDrivesFleetMcp:
    """A pod shaped like a real dsh session.

    Everything it does — commit, push, evidence, PR — goes through `fleet-mcp`,
    which runs in **another process** and writes straight to the ledger, so none
    of it touches the sentinel's in-process hooks. It reports no token usage,
    because dsh has no usage envelope, and it ends with prose on stdout.
    """

    # Not literally "dsh": that name makes the sentinel require a real dsh
    # template home on the box. Everything else about the shape is dsh's.
    name = "pod"

    def __init__(self, store, tmp_path, *, summary: str) -> None:
        self.store = store
        self.tmp_path = tmp_path
        self.summary = summary
        self.hooks = None

    def attach(self, hooks) -> None:
        self.hooks = hooks

    async def run(self, *, workdir, task_path, dsh_home, model, mcp_cmd, limits, on_heartbeat) -> HarnessResult:
        await on_heartbeat()
        (workdir / "src" / "thing.py").write_text("VALUE = 2\n", encoding="utf-8")
        git("add", "-A", cwd=workdir)
        git("commit", "-m", "fix the thing", cwd=workdir)
        branch = git("rev-parse", "--abbrev-ref", "HEAD", cwd=workdir).strip()
        git("push", "-u", "origin", f"{branch}:{branch}", cwd=workdir)
        sha = git("rev-parse", "HEAD", cwd=workdir).strip()
        attempt_id = self.hooks.attempt_id
        await self.store.add_event(attempt_id, EventKind.PUSH, {"branch": branch, "sha": sha, "remote": "origin"})
        await self.store.add_event(attempt_id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": True})
        await self.store.add_event(attempt_id, EventKind.TOOL_CALL, {"tool": "gitea.pr.open", "ok": True, "pr": 35})
        return HarnessResult(outcome=Outcome.DONE, summary=self.summary, exit_code=0)


async def test_a_finished_turn_with_no_token_accounting_is_verified_and_pushed(world, monkeypatch) -> None:
    """The first shadow run's bug (fleet-testbed#34): the agent committed,
    pushed, opened a PR and said so, dsh exited 0 — and because dsh reports no
    tokens the loop recorded `failure_class=harness` and re-admitted the *same*
    attempt seven times, making the agent redo the fix six times over."""
    import fleet.failure as failure_mod

    # Every run now looks longer than the zero-token window, so the rule is live.
    monkeypatch.setattr(failure_mod, "ZERO_TOKEN_STALL_S", 0)
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    loop.harness_factory = lambda a: with_acceptance_plan(FakeHarness(
        [
            ("touch", "src/thing.py", "VALUE = 2\n"),
            ("commit", "fix the thing"),
            ("evidence", "tests-red-green", True, "/tmp/report.txt"),
            ("exit", "done", "build-log evidence ok, tests-red-green ok, push ok, route evidence satisfied"),
        ]
    ), store, a)

    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert len(attempts) == 1, "a finished turn must not be re-admitted at the same n"
    assert attempts[0].state is State.CI_WAIT, "verifying -> push -> ci_wait, exactly once"
    assert attempts[0].failure_class is None
    assert await store.list_events(attempt_id=attempts[0].id, kind=EventKind.FAILURE, limit=10) == []
    assert await gitea.get_pr_for_branch(REPO, attempts[0].branch) is not None


async def test_a_pod_that_pushed_through_fleet_mcp_is_not_pushed_again(world, monkeypatch) -> None:
    """The work of a real pod lives in the ledger, not in the sentinel's hooks:
    it still ends `ci_wait`, with one PR and no second push of the same head."""
    import fleet.failure as failure_mod

    monkeypatch.setattr(failure_mod, "ZERO_TOKEN_STALL_S", 0)
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    loop.harness_factory = lambda a: with_acceptance_plan(
        PodThatDrivesFleetMcp(store, world["tmp_path"], summary="pushed, PR #35 open"), store, a
    )

    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.state for a in attempts] == [State.CI_WAIT]
    assert attempts[0].failure_class is None
    assert await store.list_events(attempt_id=attempts[0].id, kind=EventKind.FAILURE, limit=10) == []
    pushes = [
        e
        for e in await store.list_events(attempt_id=attempts[0].id, kind=EventKind.PUSH, limit=20)
        if e.payload.get("sha")
    ]
    assert len(pushes) == 1, "the remote already had this head; the loop must not push it a second time"
    assert len(gitea.prs.get(REPO, [])) == 1


async def test_no_commits_with_a_final_message_is_a_task_failure_not_a_harness_one(world, monkeypatch) -> None:
    """rc=0, nothing committed, no marker: the run happened and produced no
    change. That consumes an attempt; it is not the runner's fault."""
    import fleet.failure as failure_mod

    monkeypatch.setattr(failure_mod, "ZERO_TOKEN_STALL_S", 0)
    store, loop = world["store"], world["loop"]
    loop.harness_factory = lambda a: FakeHarness([("exit", "done", "I could not reproduce the report")])

    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2], "a task failure consumes attempt n"
    assert attempts[0].failure_class is FailureClass.TASK
    assert attempts[0].reason.startswith("no changes produced: I could not reproduce the report")


async def test_same_n_retries_are_capped_then_parked(world) -> None:
    """`infra`/`harness` never consume an attempt, so a misclassification is an
    unbounded loop. Distinct reasons dodge the fingerprint guard; the cap is the
    floor under it."""
    store, loop = world["store"], world["loop"]
    loop.max_same_n_retries = 2
    seen = {"n": 0}

    def harness(_attempt):
        seen["n"] += 1
        # Distinct *words*: `normalize_error` folds every digit run together, so
        # "take 1" and "take 2" would be the same fingerprint and park early.
        take = ("alpha", "beta", "gamma", "delta")[seen["n"] - 1]
        return FakeHarness([("raise", RuntimeError, f"a runner fault nobody can place, {take}")])

    loop.harness_factory = harness

    for _ in range(3):
        await loop.tick()
        await loop.wait_idle()

    attempts = await store.list_attempts()
    assert len(attempts) == 1 and attempts[0].n == 1, "a harness failure never consumes an attempt"
    assert seen["n"] == 3, "the original run plus exactly max_same_n_retries retries"
    assert attempts[0].state is State.PARKED
    assert "harness retries exhausted" in attempts[0].reason
    parked = await store.list_events(attempt_id=attempts[0].id, kind=PARKED_EVENT, limit=5)
    assert parked and parked[0].payload["failure_class"] == str(FailureClass.HARNESS)


async def test_an_empty_error_is_retried_to_the_cap_not_parked_as_a_repeat(world) -> None:
    """A storm of failures that captured no text at all hashed to one
    fingerprint and parked 100 attempts that had never reached a model. The
    fingerprint guard is for the classes that consume an attempt; a harness
    that will not boot is bounded by the same-`n` cap and nothing else."""
    store, loop = world["store"], world["loop"]
    loop.max_same_n_retries = 2
    seen = {"n": 0}

    def harness(_attempt):
        seen["n"] += 1
        return FakeHarness([("raise", RuntimeError, "")])  # no message at all

    loop.harness_factory = harness

    for _ in range(3):
        await loop.tick()
        await loop.wait_idle()

    attempts = await store.list_attempts()
    assert len(attempts) == 1 and attempts[0].n == 1, "a harness failure never consumes an attempt"
    assert seen["n"] == 3, "the original run plus exactly max_same_n_retries retries"
    assert attempts[0].state is State.PARKED
    assert "harness retries exhausted" in attempts[0].reason
    assert "same failure twice" not in attempts[0].reason
    # Every failure event is readable, and hashable on something that is not
    # shared with every other exception that said nothing.
    failures = await store.list_events(attempt_id=attempts[0].id, kind=EventKind.FAILURE, limit=20)
    assert failures and all(e.payload["reason"].strip() for e in failures)
    assert all("RuntimeError" in e.payload["reason"] for e in failures)
    assert all(e.payload["fingerprint"] for e in failures if "fingerprint" in e.payload)


async def test_a_reasoning_only_turn_is_a_model_failure_and_parks_on_the_repeat(world) -> None:
    """The other half of the rule: `model`/`task` still park on a repeat, so a
    pod that only ever thinks stops after the second identical verdict."""
    store, loop = world["store"], world["loop"]
    loop.harness_factory = lambda a: FakeHarness(
        [("tokens", 4000, 200), ("exit", "done", "dsh: reasoning: I'll start by reading through CONTEXT.md")]
    )

    for _ in range(2):
        await loop.tick()
        await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.failure_class for a in attempts] == [FailureClass.MODEL, FailureClass.MODEL]
    assert attempts[1].state is State.PARKED
    assert "same failure twice" in attempts[1].reason
    assert "model produced reasoning only" in attempts[1].reason


async def test_same_fingerprint_twice_parks(world) -> None:
    store, loop = world["store"], world["loop"]
    loop.harness_factory = lambda a: FakeHarness([("tokens", 100, 10), ("exit", "done", "the same dead end")])

    for _ in range(2):
        await loop.tick()
        await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2], "the second identical failure parks instead of retrying"
    assert attempts[1].state is State.PARKED
    assert "same failure twice" in attempts[1].reason
    assert "fingerprint" in attempts[1].reason


# ------------------------------------------------------------------ questions


async def test_question_cleanup_archives_finished_attempt_before_ttl(world) -> None:
    store, loop = world["store"], world["loop"]
    run = await store.create_run(REPO, 6901, "bugfix")
    attempt = await store.create_attempt(run.id)
    qid = await store.open_question(attempt.id, {"summary": "stale", "ttl_s": 14400})
    async with store.transaction() as conn:
        await conn.execute("UPDATE fleet.attempts SET state = 'parked' WHERE id = $1", attempt.id)
    from fleet.reconcile import TickReport

    report = TickReport()
    assert await loop.expire_questions(report) == 0
    assert report.questions_archived == 1 and report.questions_expired == 0
    assert await store.list_open_questions() == []
    history = await store.list_events(attempt.id, kind="question")
    assert history[0].payload["qid"] == qid and history[0].payload["archived"] is True
    assert await store.list_events(attempt.id, kind="answer") == []


async def test_expiring_a_question_answered_in_the_meantime_keeps_the_human_answer(world) -> None:
    """The window between listing open questions and writing "(expired)".

    A human answering inside it used to produce a second `answer` event; since
    cornerstone/fleet#69 the store refuses that, and the expiry must treat the
    refusal as "nothing to do" — raising out of a tick takes the rest of the
    loop with it (cornerstone/fleet#109).
    """
    from datetime import UTC, datetime, timedelta

    from fleet.model import Question

    store, loop = world["store"], world["loop"]
    run = await store.create_run(REPO, 6900, "bugfix")
    attempt = await store.create_attempt(run.id)
    qid = await store.open_question(attempt.id, {"summary": "which button?"})
    await store.answer_question(qid, "header", by="operator")

    stale = Question(qid=qid, attempt_id=attempt.id, ts=datetime.now(UTC) - timedelta(hours=9), ttl_s=1)
    loop.store.list_open_questions = lambda: _just([stale])  # type: ignore[method-assign]

    assert await loop.expire_questions() == 0
    answers = await store.list_events(kind="answer", limit=5)
    assert [e.payload["answer"] for e in answers] == ["header"]
    assert (await store.get_attempt(attempt.id)).state is not State.PARKED


async def _just(value):
    return value


async def test_question_ttl_parks_the_attempt(world) -> None:
    import asyncio

    store, loop = world["store"], world["loop"]
    # Age the ledger timestamp after the harness starts waiting. A real 1s
    # deadline races the sentinel: if it wins, completion archives the question
    # before reconcile can expire it. Test each owner of that race separately.
    loop.harness_factory = lambda a: FakeHarness(
        [("ask", {"summary": "which button?"}), ("exit", "done", "answered")]
    )
    await loop.tick()
    try:
        for _ in range(80):
            questions = await store.list_open_questions()
            if questions:
                break
            await asyncio.sleep(0.1)
        assert len(questions) == 1, "the harness should be waiting for an answer"
        async with store.transaction() as conn:
            await conn.execute(
                "UPDATE fleet.events SET ts = now() - interval '5 hours' "
                "WHERE kind = 'question' AND payload->>'qid' = $1", questions[0].qid,
            )
        assert await loop.expire_questions() == 1, "the question should have aged past its TTL"
        await loop.wait_idle()
    finally:
        await loop.shutdown()
    attempt = (await store.list_attempts())[0]
    assert attempt.state is State.PARKED, "questions.fallback is `park`"
    assert await store.list_open_questions() == []
    answers = await store.list_events(attempt.id, kind="answer")
    assert len(answers) == 1 and answers[0].payload["by"] == "fleet:ttl"


async def test_harness_timeout_archives_question_before_reconcile_can_expire_it(world) -> None:
    store, loop = world["store"], world["loop"]
    loop.cfg.questions.min_ttl_s = 0
    loop.harness_factory = lambda a: FakeHarness(
        [("ask", {"summary": "which button?", "ttl_s": 1}), ("exit", "done", "answered")]
    )
    await loop.tick()
    try:
        await loop.wait_idle()
        attempt = (await store.list_attempts())[0]
        assert attempt.state is State.PARKED
        assert await store.list_open_questions() == []
        history = await store.list_events(attempt.id, kind="question")
        assert len(history) == 1 and history[0].payload["archived"] is True
        assert await loop.expire_questions() == 0
        assert await store.list_events(attempt.id, kind="answer") == []
    finally:
        await loop.shutdown()


# ------------------------------------------------------- admission & budgets


async def test_reservation_and_seats_include_subagent_headroom(world) -> None:
    loop: Reconcile = world["loop"]
    cfg = world["cfg"]
    assert cfg.model_plane.subagent_headroom == 4
    assert loop.reservation() == cfg.model_plane.reserve_for("fix") * 5
    assert loop.seats() == 5

    await loop.tick()
    await loop.wait_idle()
    attempt = (await world["store"].list_attempts())[0]
    assert attempt.ctx_reserve == loop.reservation()


async def test_max_seqs_blocks_a_second_lease(store, tmp_path) -> None:
    make_origin(tmp_path)
    # Five seats per lease, a pool of five: exactly one attempt may run.
    cfg = make_config(tmp_path, model_plane={"max_seqs": 5})
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "First bug", labels=["bug"])
    gitea.seed_issue(REPO, 2, "Second bug", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: FakeHarness([("sleep", 5.0)]))
    await loop.label_diff()
    await loop.admit_queued()
    running = await store.list_attempts([State.RUNNING])
    assert len(running) == 1
    assert len(await store.list_attempts([State.QUEUED])) == 1
    await loop.shutdown()


CODS_REPO = "cornerstone/cods"


async def _cods_priority_queue(store, tmp_path, *, cods_actor="webhook"):
    """Two eligible jobs; CODS comes later in the ledger's normal order."""
    origin = make_origin(tmp_path)
    git("clone", "--bare", str(origin), str(tmp_path / "origins" / f"{CODS_REPO}.git"), cwd=tmp_path)
    cfg = make_config(tmp_path, repos=[REPO, CODS_REPO], model_plane={"max_seqs": 5})
    await seed_model(store)
    gitea = FakeGitea()
    attempts = []
    for repo, issue, run_id, actor in [(REPO, 1, "0001", "codex"), (CODS_REPO, 2, "ffff", cods_actor)]:
        gitea.seed_issue(repo, issue, f"Bug {issue}", labels=["bug"])
        await seed_route(store, repo=repo, issue=issue)
        run = await store.create_run(repo, issue, "bugfix", run_id=run_id, overrides={"by": actor})
        attempts.append(await store.create_attempt(run.id, 1, branch=f"fix/issue-{issue}", harness="fake"))
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: FakeHarness([("sleep", 30.0)]))
    assert loop.seats() == cfg.model_plane.max_seqs, "there is exactly one job's capacity"
    assert [a.id for a in await store.list_attempts([State.QUEUED])] == [a.id for a in attempts]
    return loop, gitea, attempts


@pytest.mark.parametrize("cods_actor", ["webhook", "operator", "api", "codex", None])
async def test_later_cods_work_gets_the_single_available_seat(store, tmp_path, cods_actor) -> None:
    """Repository priority wins even over a different repo submitted by Codex."""
    loop, _, (ordinary, cods) = await _cods_priority_queue(store, tmp_path, cods_actor=cods_actor)
    try:
        assert (await store.get_run(ordinary.run_id)).overrides["by"] == "codex"
        assert [a.id for a in await loop.admit_queued()] == [cods.id]
        assert [a.id for a in await store.list_attempts([State.RUNNING])] == [cods.id]
        assert (await store.get_attempt(ordinary.id)).state is State.QUEUED
        assert await loop.admit_queued() == [], "priority never bypasses the seat limit"
    finally:
        await loop.shutdown()


@pytest.mark.parametrize("blocker", ["paused", "skip_label", "human_owner"])
async def test_blocked_cods_work_obeys_admission_and_does_not_block_others(store, tmp_path, blocker) -> None:
    loop, gitea, (ordinary, cods) = await _cods_priority_queue(store, tmp_path)
    if blocker == "paused":
        await store.set_policy(cods.id, Policy(paused=True), by="operator")
    elif blocker == "skip_label":
        await gitea.set_labels(CODS_REPO, 2, add=["blocked"])
    else:
        await seed_route(store, repo=CODS_REPO, issue=2, owner="human")
    try:
        assert [a.id for a in await loop.admit_queued()] == [ordinary.id]
        after = await store.get_attempt(cods.id)
        assert after.state is State.QUEUED and after.lease_expires is None
    finally:
        await loop.shutdown()


async def test_cods_priority_does_not_preempt_an_existing_worker(store, tmp_path) -> None:
    loop, _, (ordinary, cods) = await _cods_priority_queue(store, tmp_path)
    await store.set_policy(cods.id, Policy(paused=True), by="operator")
    try:
        assert [a.id for a in await loop.admit_queued()] == [ordinary.id]
        ordinary_task = loop._tasks[ordinary.id]
        await store.set_policy(cods.id, Policy(paused=False), by="operator")
        assert await loop.admit_queued() == []
        assert loop._tasks[ordinary.id] is ordinary_task
        assert not ordinary_task.done()
        assert (await store.get_attempt(ordinary.id)).state is State.RUNNING
        assert (await store.get_attempt(cods.id)).state is State.QUEUED
    finally:
        await loop.shutdown()


async def test_cods_retry_keeps_priority_on_the_original_run(store, tmp_path) -> None:
    loop, _, (ordinary, cods) = await _cods_priority_queue(store, tmp_path)
    run = await store.get_run(cods.run_id)
    await loop._consume_attempt(run, cods, "needs another fix", FailureClass.TASK)
    try:
        started = await loop.admit_queued()
        assert [(a.run_id, a.n) for a in started] == [(cods.run_id, 2)]
        assert (await store.get_run(cods.run_id)).repo == CODS_REPO
        assert (await store.get_attempt(ordinary.id)).state is State.QUEUED
    finally:
        await loop.shutdown()


async def test_cods_review_starts_before_ordinary_review(store, tmp_path, monkeypatch) -> None:
    loop, _, (ordinary, cods) = await _cods_priority_queue(store, tmp_path)
    for attempt in (ordinary, cods):
        await store.update_attempt_state(attempt.id, State.REVIEW)
    reviewed = []

    async def record_review(run, attempt):
        reviewed.append(attempt.id)
        await store.update_attempt_state(attempt.id, State.DONE)
        return Verdict.APPROVED

    monkeypatch.setattr(loop, "run_critic", record_review)
    try:
        assert await loop.review() == 1
        await loop.wait_idle()
        assert reviewed == [cods.id]
        assert (await store.get_attempt(ordinary.id)).state is State.REVIEW
        assert await loop.review() == 1
        await loop.wait_idle()
        assert reviewed == [cods.id, ordinary.id]
    finally:
        await loop.shutdown()


@pytest.mark.parametrize("initial_state", [State.REVIEW, State.CI_WAIT])
async def test_cods_review_reserves_capacity_before_background_fix(store, tmp_path, monkeypatch, initial_state):
    loop, gitea, (ordinary, cods) = await _cods_priority_queue(store, tmp_path)
    await store.update_attempt_state(cods.id, initial_state)
    if initial_state is State.CI_WAIT:
        pr = await gitea.open_or_update_pr(CODS_REPO, head=cods.branch, base="master", title="CODS fix", body="")
        gitea.set_ci(CODS_REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    entered = asyncio.Event()
    finish_review = asyncio.Event()

    async def held_critic(run, attempt):
        assert attempt.id == cods.id
        entered.set()
        await finish_review.wait()
        await store.update_attempt_state(attempt.id, State.DONE)
        return Verdict.APPROVED

    monkeypatch.setattr(loop, "run_critic", held_critic)
    try:
        report = await loop.tick()
        await asyncio.wait_for(entered.wait(), timeout=5)
        assert report.admitted == 0 and report.reviewed == 1
        assert (await store.get_attempt(ordinary.id)).state is State.QUEUED
        assert await loop.admit_queued() == [], "a running CODS review retains priority"
        finish_review.set()
        await loop.wait_idle()
        assert [a.id for a in await loop.admit_queued()] == [ordinary.id]
    finally:
        finish_review.set()
        await loop.shutdown()


async def test_admission_keeps_a_review_reservation_free_while_a_review_waits(store, tmp_path) -> None:
    """A review is the only thing that turns a pod-hour into a merge (#242).

    While anything is waiting on review, a fix pod must not refill the last
    free KV of a deployment: admission keeps one review reservation free per
    deployment, so the slot a finishing fix pod frees reaches the waiting
    review before a queued fix pod. The headroom is a room check only — the
    admitted pod's lease still books its own reservation, not the headroom.
    """
    make_origin(tmp_path)
    # The pool holds the holder's 10_000 plus one more 10_000, but less than
    # one review reservation (10_000) on top: 29_000 = 10_000 + 10_000 + 9_000.
    cfg = make_config(
        tmp_path,
        model_plane={
            "kv_pool_tokens": {"test-ic": 29_000},
            "ctx_reserve": {"triage": 1_000, "fix": 2_000, "review": 2_000},
            "subagent_headroom": 4,
            "probe_interval_s": 86_400,
        },
    )
    model = await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 101, "Holder bug", labels=["bug"])
    gitea.seed_issue(REPO, 103, "Queued bug", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: FakeHarness([("sleep", 30.0)]))

    _run_h, holder = await make_attempt(store, issue=101)
    await store.set_lease(holder.id, "test-node", 60, model=model, ctx_reserve=10_000)
    _run_r, waiting = await make_attempt(store, issue=102, state=State.REVIEW)
    await seed_route(store, issue=103)
    _run_q, queued = await make_attempt(store, issue=103)
    try:
        # With the review waiting, the last lease is the review's, not a
        # queued fix pod's.
        assert await loop.admit_queued() == []
        assert (await store.get_attempt(queued.id)).state is State.QUEUED

        # The moment the review leaves, the same pod is admissible — and its
        # lease books only its own 10_000, not the review headroom.
        await store.update_attempt_state(waiting.id, State.MERGED)
        started = await loop.admit_queued()
        assert [a.id for a in started] == [queued.id]
        leased = await store.get_attempt(queued.id)
        assert leased.state is State.RUNNING
        assert leased.ctx_reserve == 10_000
    finally:
        await loop.shutdown()


async def test_budget_crossing_writes_one_event_per_level(world) -> None:
    store, loop = world["store"], world["loop"]
    run, attempt = await _seed_spend(store, loop, tokens=800_000)  # 80% of 1,000,000
    await loop.check_budgets()
    await loop.check_budgets()
    crossings = [e for e in await store.list_events(kind=EventKind.BUDGET, limit=50) if e.payload.get("crossing")]
    assert [e.payload["crossing"] for e in crossings] == [80]

    await store.add_tokens(attempt.id, 300_000, 0, 0)
    await loop.check_budgets()
    crossings = [e for e in await store.list_events(kind=EventKind.BUDGET, limit=50) if e.payload.get("crossing")]
    assert sorted(e.payload["crossing"] for e in crossings) == [80, 100]


async def test_budget_exhaustion_is_a_ledger_event_written_once(world) -> None:
    """cornerstone/fleet#105: an exhausted gate is a ledger record the operator
    can see — written once, not a per-tick debug line."""
    store, loop = world["store"], world["loop"]
    run, attempt = await _seed_spend(store, loop, tokens=950_000)  # 95% of 1,000,000
    await loop.check_budgets()
    assert await store.list_events(kind=EventKind.BUDGET_EXHAUSTED) == []

    await store.add_tokens(attempt.id, 100_000, 0, 0)  # 1,050,000 >= 1,000,000
    await loop.check_budgets()
    await loop.check_budgets()  # a second tick must not write a second event
    exhausted = await store.list_events(kind=EventKind.BUDGET_EXHAUSTED)
    assert [e.payload for e in exhausted] == [{"tier": "ic", "spent": 1_050_000, "ceiling": 1_000_000}]


async def _seed_spend(store, loop, *, tokens: int):
    from wp2_support import make_attempt

    run, attempt = await make_attempt(store, issue=99, title="spender")
    await store.set_lease(attempt.id, "test-node", 60, model=await store.get_model("test-ic"))
    await store.add_tokens(attempt.id, tokens, 0, 0)
    return run, attempt


# ------------------------------------------------------ questions in prose


async def test_a_question_written_in_prose_ends_the_run_instead_of_burning_attempts(world) -> None:
    """cornerstone/fleet#76: the pod listed its options in the final message
    rather than calling `ask`. Nothing was recorded and nobody was asked, so the
    attempt is declined once — not retried into the attempt ceiling — and the
    question is put on the issue where a human can answer it."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    loop.harness_factory = lambda a: FakeHarness(
        [
            ("tokens", 4000, 900),
            ("exit", "done", "Options:\n1. Ask a human\n2. Reject the issue\n3. Implement my best guess"),
        ]
    )

    await loop.tick()
    await loop.wait_idle()
    await loop.tick()  # a second tick must not admit the same issue again
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.state for a in attempts] == [State.DECLINED]
    assert attempts[0].outcome is Outcome.DECLINED
    assert attempts[0].failure_class is None
    bodies = [c.body for c in gitea.comments_for(REPO, 1)]
    assert any("`ask`" in b and "> 1. Ask a human" in b for b in bodies)


# --------------------------------------------------------------------- eject


async def test_eject_declines_a_running_attempt(world) -> None:
    store, loop = world["store"], world["loop"]
    loop.harness_factory = lambda a: FakeHarness([("sleep", 30.0)])
    await loop.tick()
    running = await store.list_attempts([State.RUNNING])
    assert len(running) == 1

    await loop.eject(running[0].id, "not a real bug", by="operator")
    attempt = await store.get_attempt(running[0].id)
    assert attempt.state is State.DECLINED
    assert attempt.outcome is Outcome.DECLINED
    assert "operator" in attempt.reason
    assert attempt.lease_expires is None


# ------------------------------------------------- deployment pinning & drain


async def test_admission_spreads_across_deployments_and_keeps_the_pin(store, tmp_path) -> None:
    """Two deployments of one logical model: two attempts land on different ones."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store, "test-ic@a")
    await seed_model(store, "test-ic@b")
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "First bug", labels=["bug"])
    gitea.seed_issue(REPO, 2, "Second bug", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: FakeHarness([("sleep", 5.0)]))
    await loop.label_diff()
    await loop.admit_queued()

    running = await store.list_attempts([State.RUNNING])
    assert len(running) == 2
    assert {a.model_name for a in running} == {"test-ic@a", "test-ic@b"}
    assert all(a.model_endpoint for a in running)
    await loop.shutdown()

    # A retry of the same attempt keeps its deployment.
    pinned = running[0]
    assert (await loop.select_model(pinned)).name == pinned.model_name

    # An unhealthy pin is abandoned rather than retried into the ground.
    await store.record_probe(pinned.model_name, False)
    assert (await loop.select_model(pinned)).name != pinned.model_name


async def test_deployments_group_by_group_name(store, tmp_path) -> None:
    """A deployment whose name says nothing still joins its group via `group_name`."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store, "vllm-north", group_name="test-ic")
    await seed_model(store, "vllm-south", group_name="test-ic")
    # Same naming convention, but pinned to a different group: not a candidate.
    await seed_model(store, "test-ic@decoy", group_name="something-else")
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "First bug", labels=["bug"])
    gitea.seed_issue(REPO, 2, "Second bug", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: FakeHarness([("sleep", 5.0)]))
    await loop.label_diff()
    await loop.admit_queued()

    running = await store.list_attempts([State.RUNNING])
    assert {a.model_name for a in running} == {"vllm-north", "vllm-south"}
    await loop.shutdown()


async def test_a_deployment_row_probes_under_its_group_name(store, tmp_path, monkeypatch) -> None:
    """The live 404: `@a` probed as `Qwen3.8-27B-FP8@a`, which vLLM has never heard of.

    The probe goes through the real body-building code against a transport that
    behaves like vLLM — 404 for anything but the served name — so a regression
    here fails as "no healthy deployment", exactly as it did on the box.
    """
    import json

    import httpx

    import fleet.admit as admit_mod
    from fleet.model import ModelRef, Tier
    from fleet.probe import probe_model

    asked: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        name = json.loads(request.read().decode())["model"]
        asked.append(name)
        if name != "Qwen3.8-27B-FP8":
            return httpx.Response(404, json={"object": "error", "message": f"model {name} does not exist"})
        return httpx.Response(200, json={"id": "cmpl-1", "choices": []})

    async def probe(model):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await probe_model(model, client=client)

    monkeypatch.setattr(admit_mod, "probe_model", probe)

    make_origin(tmp_path)
    cfg = make_config(tmp_path, models={"ic": "Qwen3.8-27B-FP8"})
    for suffix, port in (("a", 8001), ("b", 8002)):
        await store.upsert_model(
            ModelRef(
                name=f"Qwen3.8-27B-FP8@{suffix}",
                group_name="Qwen3.8-27B-FP8",
                endpoint=f"http://10.0.3.31:{port}/v1",
                tier=Tier.IC,
                ctx_tokens=262_144,
            )
        )

    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    picked = await loop._pick_deployment("Qwen3.8-27B-FP8")  # noqa: SLF001 - the selection is the unit
    assert picked is not None and picked.name == "Qwen3.8-27B-FP8@a"
    assert asked == ["Qwen3.8-27B-FP8"], "the deployment row name must not reach the model plane"
    assert (await store.get_model("Qwen3.8-27B-FP8@a")).probe_ok is True


async def test_a_tick_is_the_heartbeat_the_cli_reads(store, tmp_path, pg_url) -> None:
    """One kv key, one spelling: the loop writes it and `fleet status --pg` reads it."""
    from fleet.cli.client import PgClient

    cfg = make_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    client = PgClient(pg_url)
    try:
        assert client.healthz()["daemon"] == "down"  # nothing has ticked yet
        await loop.tick()
        health = client.healthz()
    finally:
        client.close()
    assert health["ok"] is True
    assert health["daemon"] == "up"
    assert health["tick_age_s"] is not None and health["node"] == cfg.node.name


async def test_attempts_record_the_merit_ledger_keys(world) -> None:
    """13b — prompt, effort and area are stamped at creation and again at lease."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    gitea.seed_issue(REPO, 2, "Slow report", labels=["bug", "area:client"])
    await loop.label_diff()

    by_run = {}
    for attempt in await store.list_attempts([State.QUEUED]):
        by_run[(await store.get_run(attempt.run_id)).issue] = attempt
    assert by_run[1].area is None  # no area:* label on issue 1
    assert by_run[2].area == "client"
    # the fix stage's prompt file, keyed by content
    assert by_run[2].prompt_version.startswith("fix@")
    assert by_run[1].effort == "medium"  # `harness.effort`, and the cap dsh is offered

    # An attempt that predates the columns is stamped when it is leased.
    async with store.pool.acquire() as conn:
        await conn.execute("UPDATE fleet.attempts SET prompt_version = NULL, area = NULL WHERE id = $1", by_run[2].id)
    leased = {a.run_id: a for a in await loop.admit_queued()}
    relit = leased[by_run[2].run_id]
    assert relit.area == "client" and relit.prompt_version.startswith("fix@")
    await loop.shutdown()


async def test_ledger_effort_comes_from_the_harness_config(store, tmp_path) -> None:
    # `high` is a real dsh level the endpoint 400s on, so it has to be declared
    # in `effort_levels` before config will accept it — see the sentinel tests.
    cfg = make_config(tmp_path, harness={"ic": "fake", "effort": "high", "effort_levels": ["high", "medium"]})
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    assert loop._ledger_keys("bugfix", ["area:ingest", "bug"])["effort"] == "high"
    assert loop._ledger_keys("bugfix", ["bug"])["area"] is None


async def test_draining_stops_admission_but_not_running_work(world) -> None:
    store, loop = world["store"], world["loop"]
    await loop.label_diff()
    loop.draining = True
    assert await loop.admit_queued() == []
    assert await store.list_attempts([State.QUEUED])

    loop.draining = False
    await store.kv_set("draining", True)
    assert await loop.is_draining() is True
    assert await loop.admit_queued() == []

    await store.kv_set("draining", False)
    assert await loop.admit_queued()
    await loop.wait_idle()


# --------------------------------------------- a pod fleet stopped is not a failure
#
# 2026-09-04, CT 100: systemd logged "Stopping fleetd" at 07:06:37Z and in the
# two seconds from 07:06:50Z ten running attempts were written to the ledger as
# `task: no changes produced` (1-2 tool calls) or `model: model produced
# reasoning only, no result` (0 tool calls), 150k-1.16M tokens each, several of
# them then parked on a repeated fingerprint. Nothing had failed: dsh stops
# after the current tool call, so a drained pod exits 0 with nothing to show and
# reads exactly like an agent that could not do the job.


async def test_a_drain_interrupts_a_running_pod_instead_of_failing_it(world) -> None:
    """Same `n`, `infra`, no fingerprint, no park — see the incident above."""
    store, loop = world["store"], world["loop"]
    loop.harness_factory = lambda attempt: FakeHarness([("sleep", 30.0), ("exit", "done", "")])
    await loop.label_diff()
    started = await loop.admit_queued()
    assert started, "the attempt must be running before the drain"
    attempt = started[0]
    await asyncio.sleep(0.4)

    await loop.shutdown()  # what `fleetd` does once the drain window closes

    after = await store.get_attempt(attempt.id)
    assert after.state is State.QUEUED, "an interrupted pod is re-queued, never failed"
    assert after.n == attempt.n, "an interruption must never consume an attempt"
    assert after.lease_expires is None, "the lease is released so the next tick re-admits"

    failures = await store.list_events(attempt_id=attempt.id, kind=EventKind.FAILURE, limit=20)
    assert failures, "the ledger has to say why the pod stopped"
    assert all(e.payload.get("failure_class") == str(FailureClass.INFRA) for e in failures)
    assert all("interrupted" in str(e.payload.get("reason", "")) for e in failures)
    assert not any(e.payload.get("fingerprint") for e in failures), "never fingerprinted"
    assert not [e for e in await store.list_events(attempt_id=attempt.id, limit=50) if e.kind == PARKED_EVENT]


async def test_a_pause_interrupts_a_running_pod_instead_of_failing_it(world) -> None:
    """`policy.paused` stops the turn; it does not judge it."""
    store, loop = world["store"], world["loop"]
    loop.harness_factory = lambda attempt: FakeHarness([("sleep", 30.0), ("exit", "done", "")])
    await loop.label_diff()
    started = await loop.admit_queued()
    assert started
    attempt = started[0]
    await store.set_policy(attempt.id, Policy(paused=True), by="operator")
    await asyncio.wait_for(loop.wait_idle(), timeout=30)

    after = await store.get_attempt(attempt.id)
    assert after.state is State.QUEUED and after.n == attempt.n
    failures = await store.list_events(attempt_id=attempt.id, kind=EventKind.FAILURE, limit=20)
    assert failures
    assert all(e.payload.get("failure_class") == str(FailureClass.INFRA) for e in failures)
    assert any("paused" in str(e.payload.get("reason", "")) for e in failures)
    assert not any(e.payload.get("fingerprint") for e in failures)
    assert not [e for e in await store.list_events(attempt_id=attempt.id, limit=50) if e.kind == PARKED_EVENT]

    # …and a paused attempt is not admitted again on the next tick, or the pause
    # would be a provisioning loop rather than a pause.
    assert await loop.admit_queued() == []


async def test_expired_lease_stops_setup_before_readmission(world, monkeypatch) -> None:
    """A context fetch stuck before heartbeats must not strand a queued attempt."""
    store, loop = world["store"], world["loop"]
    entered = asyncio.Event()
    cancelling = asyncio.Event()
    finish_cleanup = asyncio.Event()

    async def stalled_context(self, *args, **kwargs):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelling.set()
            await finish_cleanup.wait()

    monkeypatch.setattr(Sentinel, "write_context_pack", stalled_context)
    await loop.label_diff()
    attempt = (await loop.admit_queued())[0]
    stale_task = loop._tasks[attempt.id]
    expiry = None
    try:
        await asyncio.wait_for(entered.wait(), timeout=10)
        await store.set_lease(attempt.id, loop.node, -1, state=None)
        loop._backoff[attempt.id] = time.monotonic() + 3600
        expiry = asyncio.create_task(loop.expire_leases())
        await asyncio.wait_for(cancelling.wait(), timeout=10)
        assert not expiry.done(), "expiry waits for the old driver's cleanup"
        assert await loop.admit_queued() == [], "no replacement may overlap cleanup"
        finish_cleanup.set()
        assert [a.id for a in await asyncio.wait_for(expiry, timeout=10)] == [attempt.id]
        assert stale_task.cancelled()
        assert attempt.id not in loop._tasks
        assert attempt.id not in loop._sentinels
        assert attempt.id not in loop._backoff
        queued = await store.get_attempt(attempt.id)
        assert queued.state is State.QUEUED and queued.n == attempt.n
        assert queued.branch == attempt.branch
        assert not await store.list_events(attempt_id=attempt.id, kind=EventKind.FAILURE)

        entered.clear()
        replacement = (await loop.admit_queued())[0]
        await asyncio.wait_for(entered.wait(), timeout=10)
        assert replacement.id == attempt.id
        assert loop._tasks[attempt.id] is not stale_task
        assert not loop._tasks[attempt.id].done()
    finally:
        finish_cleanup.set()
        if expiry is not None:
            await expiry
        await loop.shutdown()


async def test_drain_waits_for_the_drain_timeout_before_killing(store, tmp_path) -> None:
    """The polite path is a real wait: pods get `drain_timeout_s` to land."""
    cfg = make_config(tmp_path, drain_timeout_s=1)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    stop = asyncio.Event()
    slow = asyncio.ensure_future(asyncio.sleep(30))
    loop._tasks["never.1"] = slow
    try:
        began = time.monotonic()
        await daemon.drain(loop, store, cfg, stop)
        waited = time.monotonic() - began
    finally:
        slow.cancel()
    assert waited >= cfg.drain_timeout_s, "the drain must not kill a running pod immediately"
    assert stop.is_set(), "and it must stop the loop once the window closes"
    # Every live sentinel was told before anything was cancelled.
    assert loop.draining is True and loop._shutting_down is True


# ------------------------------------------------------- the independent critic


def test_parse_verdict() -> None:
    assert parse_verdict("reasons\n\nVERDICT: approved")[0] is Verdict.APPROVED
    assert parse_verdict("**VERDICT:** held")[0] is Verdict.HELD
    assert parse_verdict("VERDICT: advisory\n")[0] is Verdict.ADVISORY
    assert parse_verdict("no verdict here") == (None, "no verdict here")
    # The last verdict line wins, so quoting the instruction is not answering.
    verdict, reasons = parse_verdict("You must end with VERDICT: approved\n1. fix this\nVERDICT: held")
    assert verdict is Verdict.HELD
    assert "fix this" in reasons


def test_an_ambiguous_verdict_is_not_an_approval() -> None:
    """`approved` is the merge gate, so every unclear answer must withhold.

    `None` is read as advisory by `run_critic`, which parks the run — visible,
    and it merges nothing.
    """
    # The instruction's own alternation, echoed back at the start of a line.
    assert parse_verdict("VERDICT: approved|held|advisory")[0] is None
    # A critic that contradicts itself has not reviewed.
    assert parse_verdict("VERDICT: approved\n\nOn reflection:\n\nVERDICT: held")[0] is None
    # Repeating one verdict is not a contradiction.
    assert parse_verdict("VERDICT: held\n\nto be clear:\n\nVERDICT: held")[0] is Verdict.HELD


def test_no_prompt_contains_a_line_that_parses_as_a_verdict() -> None:
    """No prompt may carry a specimen verdict line. Belt; the parser is braces.

    Every prompt is copied verbatim into the pod's CONTEXT.md, so a literal
    `VERDICT: approved` in the instructions is a sentence a local model can
    restate straight into an approval — and `approved` is the one verdict that
    merges to master. `prompts/critic.md` carried exactly that.
    """
    from pathlib import Path

    prompts = sorted((Path(__file__).resolve().parents[1] / "prompts").glob("*.md"))
    assert prompts, "the prompts directory should not be empty"
    for prompt in prompts:
        text = prompt.read_text(encoding="utf-8")
        assert VERDICT_RE.search(text) is None, f"{prompt.name} carries a specimen verdict line"
        assert parse_verdict(text)[0] is None, f"{prompt.name} parses as a verdict"


def test_a_fenced_verdict_is_an_example_not_an_answer() -> None:
    """The parser stays strict even once the prompts are clean."""
    assert (
        parse_verdict("I was told to write:\n\n```\nVERDICT: approved\n```\n\nbut I could not read the diff.")[0]
        is None
    )


def test_fallback_workflow_has_the_w1_shape() -> None:
    wf = fallback_workflow()
    # `adversarial-review` (#199) is declared for every workflow and is a no-op
    # for every route the risk rules do not select.
    assert wf.stage_ids() == [
        "triage",
        "fix",
        "verify",
        "push",
        "ci",
        "review",
        "adversarial-review",
        "merge",
        "smoke",
        "close",
    ]
    assert wf.stage("review").verdicts == {"approved": "merge", "held": "fix", "advisory": "park"}
    assert wf.next_after("ci").id == "review"
    assert [s.id for s in wf.stages_after("review")] == ["adversarial-review", "merge", "smoke", "close"]


class RecordingHarness:
    """A fixing harness that keeps the context pack it was given."""

    name = "recording"

    def __init__(self, seen: list[str]) -> None:
        self.seen = seen
        self.inner = fixing_harness()
        self.inner.steps[0] = ("touch", "src/thing.py", f"VALUE = {len(seen) + 2}\n")

    def attach(self, hooks) -> None:
        self.inner.attach(hooks)

    async def run(self, **kw):
        self.seen.append(kw["task_path"].read_text())
        return await self.inner.run(**kw)


async def _green(world) -> None:
    """Push the current attempt through CI green so the critic runs next tick."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})


async def test_two_holds_then_approval_merges(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    # This scenario explicitly permits three critic passes; the default cap is two.
    loop.workflows["bugfix"].stage("review").max_holds = 3
    contexts: list[str] = []
    loop.harness_factory = lambda a: with_acceptance_plan(RecordingHarness(contexts), store, a)
    verdicts = iter(
        [
            critic_harness("held", "1. The test does not assert the fixed value."),
            critic_harness("held", "1. Still no assertion on the boundary case."),
            critic_harness("approved", "Now asserts the fixed value."),
        ]
    )
    loop.critic_factory = lambda a, pod: next(verdicts)

    for _ in range(3):
        await _green(world)
        await loop.tick()
        await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2, 3]
    assert [a.state for a in attempts] == [State.PARKED, State.PARKED, State.DONE]
    assert "review held" in attempts[0].reason

    # The critic's hold was the next attempt's input.
    assert "Reviewer hold" in contexts[1]
    assert "does not assert the fixed value" in contexts[1]
    assert "Still no assertion" in contexts[2]
    assert any(p.merged for p in gitea.prs.get(REPO, []))


async def test_two_holds_park_with_the_held_label(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    def revision(attempt):
        harness = fixing_harness()
        harness.steps[0] = ("touch", "src/thing.py", f"VALUE = {attempt.n + 1}\n")
        return with_acceptance_plan(harness, store, attempt)
    loop.harness_factory = revision
    loop.critic_factory = lambda a, pod: critic_harness("held", "1. Not there yet.")

    for _ in range(2):
        await _green(world)
        await loop.tick()
        await loop.wait_idle()

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2]
    assert attempts[1].state is State.PARKED
    assert "held 2 times (max 2)" in attempts[1].reason
    assert HELD_LABEL in gitea.labels_for(REPO, 1)
    assert not any(p.merged for p in gitea.prs.get(REPO, []))


async def test_same_configuration_critic_is_only_advisory(store, tmp_path) -> None:
    """A reviewer that is the author's configuration is not a second opinion."""
    make_origin(tmp_path)
    # A workflow whose review stage uses the *same* prompt as the fix stage.
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "fix.md").write_text("Fix the bug.\n", encoding="utf-8")
    (tmp_path / "workflows").mkdir()
    (tmp_path / "workflows" / "bugfix.yaml").write_text(
        "\n".join(
            [
                "name: bugfix",
                "trigger: { labels: [bug] }",
                "stages:",
                "  - id: fix",
                "    prompt: prompts/fix.md",
                "    attempts: 3",
                '    pod: { harness: "${harness.ic}", model: "${models.ic}" }',
                "  - id: verify",
                "    gates: [tests-red-green]",
                "  - id: push",
                "  - id: ci",
                "    wait: combined_status",
                "  - id: review",
                "    independent_of: fix",
                "    verdicts: { approved: merge, held: fix, advisory: park }",
                '    pod: { harness: fake, model: "${models.ic}", prompt: prompts/fix.md, read_only: true }',
                "  - id: merge",
                "    requires: [approved, ci_green, no_overlap, evidence_complete]",
                "  - id: close",
                "    by: author",
            ]
        ),
        encoding="utf-8",
    )
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved", "Looks fine to me."),
        workflows_dir=str(tmp_path / "workflows"),
    )
    assert loop.workflows["bugfix"].stage("review").pod.model == cfg.models.ic

    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    await loop.tick()
    await loop.wait_idle()

    attempt = await store.get_attempt(attempt.id)
    assert attempt.state is State.PARKED
    verdicts = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=5)
    assert verdicts[0].payload["verdict"] == str(Verdict.ADVISORY)
    assert verdicts[0].payload["independent"] is False
    assert ADVISORY_LABEL in gitea.labels_for(REPO, 1)
    assert not any(p.merged for p in gitea.prs.get(REPO, []))
    assert (await gitea.get_issue(REPO, 1)).state == "open"


async def test_critic_failure_is_not_a_verdict_or_a_merge(world) -> None:
    """An infra-class critic failure is a crash, not a review (#256).

    The old shape read a crashed critic as an advisory verdict and parked the
    run on it — a human then had to un-park. The attempt must stay `review` and
    be re-driven next tick instead. Either way it must never merge.
    """
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    loop.critic_factory = lambda a, pod: FakeHarness([("raise", ConnectionError, "model plane unreachable")])
    await _green(world)
    await loop.tick()
    await loop.wait_idle()

    attempt = (await store.list_attempts())[0]
    assert attempt.state is State.REVIEW
    assert await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=5) == []
    interrupted = await store.list_events(attempt_id=attempt.id, kind="review.interrupted", limit=5)
    assert len(interrupted) == 1
    assert interrupted[0].payload["failure_class"] == "infra"
    assert "critic pod failed" in interrupted[0].payload["reason"]
    assert not any(p.merged for p in gitea.prs.get(REPO, []))


# ------------------------------------ Gitea outages must withhold, not advance
#
# The failure this control plane has been burned by is an infrastructure failure
# wearing a legitimate outcome's clothes: a dead token reads as "close the
# issue", a 502 reads as "no changes". Until these tests existed, not one test
# in the suite made a Gitea call raise inside the reconcile loop, so every one
# of the paths below was asserted only by reading the source.


async def _drive_to_review(world):
    """Run the loop up to the point where the critic has approved and merge is next."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    return attempt, pr


async def test_merge_that_gitea_refuses_parks_instead_of_re_reviewing(world) -> None:
    """A 502 at the merge step must not become an unbounded critic retry storm.

    `merge_pr` cannot return False against the real client — every non-2xx is
    raised — so this is the shape production actually sees. Uncaught, it unwound
    through the critic task's catch-all and left the attempt in `review`, which
    the next tick re-reviewed: a fresh pod, a fresh verdict, a duplicate comment,
    every tick, forever.
    """
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    gitea.fail("merge_pr")

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED, "an unconfirmable merge must park, not sit in review"
    assert "merge failed" in (after.reason or "")
    assert not [p for p in gitea.prs.get(REPO, []) if p.merged], "nothing was merged"
    assert (await gitea.get_issue(REPO, 1)).state == "open"

    # A second tick must not run the critic again or write a second verdict.
    critic_calls_before = gitea.calls.get("comment", 0)
    await loop.tick()
    await loop.wait_idle()
    verdicts = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=10)
    assert len(verdicts) == 1, "the critic must not be re-run once the run is parked"
    assert gitea.calls.get("comment", 0) == critic_calls_before, "no duplicate review comment"


async def test_close_that_fails_does_not_claim_the_issue_was_closed(world) -> None:
    """The merge is real and irreversible; the close is not. Do not claim both."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    gitea.fail("close_issue")

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert [p for p in gitea.prs.get(REPO, []) if p.merged], "the merge itself still happened"
    assert (await gitea.get_issue(REPO, 1)).state == "open", "the issue really is still open"
    assert after.state is not State.DONE, "the ledger must not read `done` over an open issue"
    assert after.state is State.ESCALATED
    assert "still open" in (after.reason or "")
    failures = await store.list_events(attempt_id=attempt.id, kind=EventKind.FAILURE, limit=10)
    assert any(e.payload.get("stage") == "close" for e in failures), "the close failure is in the ledger"


async def test_ci_status_that_cannot_be_read_withholds_the_merge(world) -> None:
    """ "Cannot confirm green" is not "green". The single most load-bearing gate."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)
    gitea.fail("combined_status")

    ok, why = await loop._require_ci_green(run, attempt)
    assert ok is False, "an unreadable CI status is not a green one"
    assert "CI status unavailable" in why

    # And the whole gate refuses too, so nothing reaches `merge_pr`.
    all_ok, _ = await loop.merge_requirements(run, attempt, loop.workflow_for(run).stage("merge"))
    assert all_ok is False
    assert not [p for p in gitea.prs.get(REPO, []) if p.merged]


async def test_ci_poll_outage_leaves_the_attempt_where_it_was(world) -> None:
    """A CI poll that cannot reach Gitea changes nothing at all."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    assert attempt.state is State.CI_WAIT
    gitea.fail("combined_status")

    def ci_results(events):
        # `EventKind.CI` also carries the `ci_wait` state transition; only an
        # event with a `status` is a reading of what CI actually said.
        return [e for e in events if "status" in e.payload]

    before = ci_results(await store.list_events(attempt_id=attempt.id, kind=EventKind.CI, limit=20))
    report = await loop.tick()
    await loop.wait_idle()

    assert report.ci_polled == 0
    after = await store.get_attempt(attempt.id)
    assert after.state is State.CI_WAIT, "an unreachable CI endpoint is not a CI result"
    assert after.n == attempt.n, "an outage never consumes an attempt"
    now = ci_results(await store.list_events(attempt_id=attempt.id, kind=EventKind.CI, limit=20))
    assert len(now) == len(before) == 0, "an outage records no CI verdict"


async def test_label_listing_outage_creates_no_run_and_does_not_stop_other_labels(store, tmp_path) -> None:
    """A 5xx on one label query must not route an issue, and must not halt the tick."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    gitea.fail("list_issues")

    report = await loop.label_diff()

    assert report == []
    assert await store.list_runs() == [], "an unreachable Gitea is not an empty backlog"

    gitea.heal("list_issues")
    created = await loop.label_diff()
    assert len(created) == 1, "the run appears once Gitea answers again"


async def test_admitted_without_a_lease_is_re_queued_not_stranded(world) -> None:
    """A daemon that dies between `admitted` and the lease leaves an invisible row.

    `list_expired_leases` only sees rows that have a lease and admission only
    sees `queued`, so the attempt belonged to no sweep at all.
    """
    store, loop = world["store"], world["loop"]
    await loop.label_diff()
    attempt = (await store.list_attempts())[0]
    await store.update_attempt_state(attempt.id, State.ADMITTED, reason="simulated crash window")

    await loop._recover_stranded_admissions()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.QUEUED
    assert after.n == attempt.n, "recovery never costs an attempt"


async def test_a_park_is_never_silent_even_when_gitea_is_down(world, caplog) -> None:
    """A park is how the loop asks for a human. It must survive Gitea being unwell.

    Both outward signals used to be best-effort Gitea calls, so a park during an
    outage left the state in the ledger and told nobody to go and look.
    """
    import logging

    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)

    alerts: list[tuple[str, str | None]] = []

    async def record_alert(message, *, title=None, **kw):
        alerts.append((message, title))
        return False  # ntfy disabled, exactly as on a box with no topic configured

    loop.notifier.alert = record_alert
    gitea.fail("set_labels")  # the label cannot land

    with caplog.at_level(logging.WARNING, logger="fleet.reconcile"):
        await loop._park(run, attempt, "smoke failed: nothing to smoke", None, label=HELD_LABEL)

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED

    # 1. the ledger, which does not depend on Gitea
    parked = [e for e in await store.list_events(attempt_id=attempt.id, limit=50) if e.kind == PARKED_EVENT]
    assert len(parked) == 1
    assert parked[0].payload["reason"] == "smoke failed: nothing to smoke"
    assert parked[0].payload["labelled"] is False, "the event records that the label did not land"
    assert parked[0].payload["issue"] == run.issue

    # 2. the daemon log, at WARNING so it is not lost in the tick chatter
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING and "parked" in r.getMessage()]
    assert warnings, caplog.text
    assert run.repo in warnings[0].getMessage() and "smoke failed" in warnings[0].getMessage()

    # 3. the notifier, which logs the message itself when ntfy is off
    assert len(alerts) == 1
    assert "parked" in alerts[0][0]
    assert alerts[0][1] == "fleet: run parked"


async def test_a_park_records_a_label_that_did_land(world) -> None:
    store, loop = world["store"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)
    await loop._park(run, attempt, "held by the critic", None, label=HELD_LABEL)
    parked = [e for e in await store.list_events(attempt_id=attempt.id, limit=50) if e.kind == PARKED_EVENT]
    assert parked[0].payload["labelled"] is True
    assert HELD_LABEL in (await world["gitea"].get_issue(REPO, 1)).labels


async def test_a_park_that_cannot_label_is_visible_in_the_stats(world) -> None:
    """#106: the parked event's `labelled=false` must surface in the watch stats.

    The event already recorded it, but `fleet held` drew from the attempts
    table and dropped it — the park with no human signal was the one that said
    nothing.
    """
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)
    gitea.fail("set_labels")  # the repo lacks the label (or Gitea is unwell)

    await loop._park(run, attempt, "held by the critic", None, label=HELD_LABEL)

    stats = await store.stats_for_watch()
    parked = [p for p in stats["parked"] if p["attempt"] == attempt.id]
    assert len(parked) == 1
    assert parked[0]["labelled"] is False
    assert parked[0]["label"] == HELD_LABEL


async def test_a_park_that_labelled_is_not_flagged(world) -> None:
    """labelled=true is the normal case: the stats carry it, nothing is flagged."""
    store, loop = world["store"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)

    await loop._park(run, attempt, "held by the critic", None, label=HELD_LABEL)

    stats = await store.stats_for_watch()
    parked = [p for p in stats["parked"] if p["attempt"] == attempt.id]
    assert parked[0]["labelled"] is True


async def test_a_park_without_a_parked_event_has_no_label_flag(world) -> None:
    """A parked attempt with no `parked` event (predating it) must not be flagged."""
    store = world["store"]
    attempt, _ = await _drive_to_review(world)

    await store.update_attempt_state(attempt.id, State.PARKED, reason="parked by hand")

    stats = await store.stats_for_watch()
    parked = [p for p in stats["parked"] if p["attempt"] == attempt.id]
    assert len(parked) == 1
    assert parked[0]["labelled"] is None


async def test_daemon_startup_ensures_labels_on_every_configured_repo(store, pg_url, tmp_path, monkeypatch) -> None:
    """#106: a repo without `review:held` parks with labelled=false and no human
    signal, so the daemon creates the labels it applies on every configured repo
    before the first tick — one idempotent POST per missing one."""
    from fleet.daemon import MANAGED_LABELS, run

    cfg = make_config(tmp_path, pg_url, repos=[REPO, "cornerstone/corner"])
    fake = FakeGitea()
    monkeypatch.setattr(daemon, "build_gitea", lambda _cfg: fake)

    rc = await run(cfg, once=True, config_path=str(tmp_path / "config.yaml"))

    assert rc == 0
    assert {repo for repo, _ in fake.ensure_calls} == {REPO, "cornerstone/corner"}
    for _repo, names in fake.ensure_calls:
        assert names == MANAGED_LABELS


async def test_daemon_startup_warns_and_starts_when_labels_cannot_be_ensured(
    store, pg_url, tmp_path, monkeypatch, caplog
) -> None:
    """A repo the token cannot write (or Gitea down) must not hold the daemon
    back: the missing label then shows as labelled=false in `fleet held`."""
    import logging

    from fleet.daemon import run

    cfg = make_config(tmp_path, pg_url, repos=[REPO])
    fake = FakeGitea()
    fake.fail("ensure_labels")
    monkeypatch.setattr(daemon, "build_gitea", lambda _cfg: fake)

    with caplog.at_level(logging.WARNING, logger="fleet.daemon"):
        rc = await run(cfg, once=True, config_path=str(tmp_path / "config.yaml"))

    assert rc == 0
    assert any("could not ensure" in r.getMessage() for r in caplog.records), caplog.text


async def test_kv_pool_is_per_deployment_and_admits_eight(store: Store, tmp_path: Path) -> None:
    """The pool guard has to *apply*, and the numbers have to be the real ones.

    `pool_for` was keyed by the group in config and called with the deployment
    row name, so it returned 0 — "no pool declared", i.e. unlimited — for every
    `…@a` row. Nothing capped concurrency at all.
    """
    from fleet.config import ModelPlaneConfig

    plane = ModelPlaneConfig(
        kv_pool_tokens={"Q@a": 542_222, "Q@b": 1_586_044},
        ctx_reserve={"fix": 65_536},
        subagent_headroom=3,
    )
    a = ModelRef(name="Q@a", group_name="Q", endpoint="http://a/v1", ctx_tokens=262_144)
    b = ModelRef(name="Q@b", group_name="Q", endpoint="http://b/v1", ctx_tokens=262_144)
    assert plane.pool_for(a) == 542_222
    assert plane.pool_for(b) == 1_586_044
    # A group-keyed pool still resolves for a deployment that has none of its own.
    assert ModelPlaneConfig(kv_pool_tokens={"Q": 999}).pool_for(a) == 999

    reserve = plane.reserve_for("fix") * (1 + plane.subagent_headroom)
    assert reserve == 262_144
    assert plane.pool_for(a) // reserve == 2
    assert plane.pool_for(b) // reserve == 6  # eight pods at once, across the two


async def test_seats_available_reads_the_deployments_own_pool(store: Store, tmp_path: Path) -> None:
    cfg = make_config(
        tmp_path,
        model_plane={
            "kv_pool_tokens": {"test-ic@a": 262_144},
            "max_seqs": 256,
            "ctx_reserve": {"triage": 65_536, "fix": 65_536, "review": 65_536},
            "subagent_headroom": 3,
            "probe_interval_s": 86_400,
        },
    )
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    model = await seed_model(store, "test-ic@a", group_name="test-ic")

    assert await loop._seats_available(model, loop.reservation()) is True

    _run, attempt = await make_attempt(store, issue=901)
    await store.set_lease(attempt.id, "test-node", 60, model=model, ctx_reserve=loop.reservation())
    # One lease fills this deployment's pool exactly; the next must be refused.
    assert await loop._seats_available(model, loop.reservation()) is False


async def test_admission_spills_to_the_deployment_that_has_room(store: Store, tmp_path: Path) -> None:
    """A full deployment must not block the one next to it.

    Selection returned the least-reserved deployment and admission then refused
    it when its pool was full, giving up for the tick. On the live fleet that
    plateaued at four pods: both deployments held two leases, the smaller one
    (542K KV) was full, it kept winning the tie on name order, and six free
    slots on the larger one (1.58M) were never used.
    """
    cfg = make_config(
        tmp_path,
        model_plane={
            "kv_pool_tokens": {"test-ic@a": 262_144, "test-ic@b": 1_048_576},
            "max_seqs": 256,
            "ctx_reserve": {"triage": 65_536, "fix": 65_536, "review": 65_536},
            "subagent_headroom": 3,
            "probe_interval_s": 86_400,
        },
    )
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    small = await seed_model(store, "test-ic@a", group_name="test-ic")
    await seed_model(store, "test-ic@b", group_name="test-ic")
    reserve = loop.reservation()

    # `@a` sorts first while both are empty, and its pool holds exactly one.
    _run, first = await make_attempt(store, issue=910)
    assert (await loop.select_model(first, reserve=reserve)).name == "test-ic@a"
    await store.set_lease(first.id, "test-node", 60, model=small, ctx_reserve=reserve)

    # Now `@a` is full. The next attempt must land on `@b`, not nowhere.
    _run2, second = await make_attempt(store, issue=911)
    picked = await loop.select_model(second, reserve=reserve)
    assert picked is not None, "a full deployment blocked admission instead of spilling"
    assert picked.name == "test-ic@b"


async def test_a_pinned_but_full_deployment_re_spreads(store: Store, tmp_path: Path) -> None:
    cfg = make_config(
        tmp_path,
        model_plane={
            "kv_pool_tokens": {"test-ic@a": 262_144, "test-ic@b": 1_048_576},
            "max_seqs": 256,
            "ctx_reserve": {"triage": 65_536, "fix": 65_536, "review": 65_536},
            "subagent_headroom": 3,
            "probe_interval_s": 86_400,
        },
    )
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    small = await seed_model(store, "test-ic@a", group_name="test-ic")
    await seed_model(store, "test-ic@b", group_name="test-ic")
    reserve = loop.reservation()

    _run, holder = await make_attempt(store, issue=912)
    await store.set_lease(holder.id, "test-node", 60, model=small, ctx_reserve=reserve)

    _run2, pinned = await make_attempt(store, issue=913)
    pinned = pinned.model_copy(update={"model_name": "test-ic@a"})
    picked = await loop.select_model(pinned, reserve=reserve)
    assert picked is not None and picked.name == "test-ic@b"


async def test_daemon_refuses_to_start_on_an_invalid_workflow(store, pg_url, tmp_path, caplog) -> None:
    """Issue #7: a broken workflow file is a one-line error, not a traceback (issue #7)."""
    import logging

    from fleet.daemon import run

    (tmp_path / "workflows").mkdir()
    (tmp_path / "workflows" / "broken.yaml").write_text(
        "trigger: { labels: [bug] }\nstages:\n  - id: fix\n", encoding="utf-8"
    )
    cfg = make_config(tmp_path, pg_url)
    with caplog.at_level(logging.ERROR, logger="fleet.daemon"):
        rc = await run(cfg, once=True, config_path=str(tmp_path / "config.yaml"))
    assert rc == 1
    messages = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert messages, caplog.text
    assert "broken.yaml" in messages[0] and "name" in messages[0]


# ------------------------------------------------------- §3.5 the open-PR lookup


async def _fresh_attempt_on_issue(store, gitea: FakeGitea, issue: int):
    """A route, an open run, and its fresh (branch-less) first attempt."""
    gitea.seed_issue(REPO, issue, f"Bug on issue {issue}", labels=["bug"])
    await seed_route(store, issue=issue)
    run = await store.create_run(REPO, issue, "bugfix", title=f"Bug on issue {issue}")
    att = await store.create_attempt(run.id, 1, node="test-node")
    return run, att


async def test_an_open_pr_for_the_issue_blocks_a_fresh_attempt(store, tmp_path) -> None:
    """§3.5: the agent already has an open PR for the issue, so a fresh attempt stays queued."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run, att = await _fresh_attempt_on_issue(store, gitea, 20)
    # The PR is on the run's *own* branch — that is what "the agent's open PR
    # for this issue" means, since the branch is `fix/issue-<N>-<slug>`.
    await gitea.open_or_update_pr(
        REPO, head=branch_name(run), base="master", title="fix: bug", body="an earlier attempt's PR"
    )

    assert await loop.admit_queued() == []
    after = await store.get_attempt(att.id)
    assert after.state is State.QUEUED


async def test_a_continuing_attempt_on_the_same_branch_is_admitted(store, tmp_path) -> None:
    """The same branch is what the open PR belongs to: continuing it is not blocked."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run, _ = await _fresh_attempt_on_issue(store, gitea, 21)
    branch = branch_name(run)
    await gitea.open_or_update_pr(REPO, head=branch, base="master", title="fix: bug", body="earlier push")
    cont = await store.create_attempt(run.id, 2, branch=branch, node="test-node")

    started = await loop.admit_queued()
    try:
        assert [a.id for a in started] == [cont.id]
    finally:
        await loop.shutdown()  # stop the drive task; the admission stands in the ledger


async def test_a_raising_open_pr_lookup_withholds_admission(store, tmp_path) -> None:
    """§10.3: a Gitea that cannot answer the open-PR question is a withhold, never a grant."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run, att = await _fresh_attempt_on_issue(store, gitea, 22)
    gitea.fail("get_pr_for_branch")

    assert await loop.admit_queued() == []
    assert (await store.get_attempt(att.id)).state is State.QUEUED

    model = await store.get_model(cfg.models.ic)
    decision = await admit(store, cfg, att, model=model, stage="fix", lookups=loop._lookups(run), run=run)
    assert decision.ok is False
    assert decision.reason.startswith("lookup failed:")


# ------------------------------------------------------- #134 the parked PR


async def test_a_parked_run_with_an_open_pr_does_not_start_a_second_run(world) -> None:
    """#134: parking closes the run, but the PR the parked attempt pushed stays open.

    The issue keeps its trigger label, so the next label scan that sees a
    human change it re-routes the issue — and the old guard (`get_open_run`)
    found no run and opened a second one, on a new branch, as a second PR.
    The scan must instead continue the parked run: same run, same branch, the
    same PR — one open fleet PR on the issue, no second run.
    """
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    # Each attempt has something new to commit: VALUE = n+1.
    from wp2_support import with_acceptance_plan

    loop.harness_factory = lambda a: with_acceptance_plan(FakeHarness(
        [
            ("touch", "src/thing.py", f"VALUE = {a.n + 1}\n"),
            ("commit", f"attempt {a.n}"),
            ("tokens", 1000, 250),
            ("evidence", "tests-red-green", True, "/tmp/tests-red-green.txt"),
            ("exit", "done", f"changed the constant, attempt {a.n}"),
        ]
    ), store, a)

    await loop.tick()
    await loop.wait_idle()
    first = (await store.list_attempts())[0]
    assert first.state is State.CI_WAIT
    pr = await gitea.get_pr_for_branch(REPO, first.branch)
    assert pr is not None  # the run pushed; its PR is open
    run = await store.get_run(first.run_id)

    # The critic held the run and it parked; parking closes the run while the
    # PR stays open — the exact state #134 describes.
    await loop._park(run, first, "held twice by the critic", None, label=HELD_LABEL)
    assert (await store.get_run(run.id)).closed_at is not None
    assert await gitea.get_pr_for_branch(REPO, first.branch) is not None

    # A human edits the title and nudges a label: the label scan re-fires.
    gitea.seed_issue(
        REPO, 1, "Dead package report button, again", body="It does nothing.", labels=["bug", "area:client"]
    )

    await loop.tick()
    await loop.wait_idle()

    runs = [r for r in await store.list_runs(open_only=False) if r.issue == 1]
    assert [r.id for r in runs] == [run.id], "a parked run with an open PR must not start a second run"
    assert runs[0].closed_at is None, "the parked run is continued, not abandoned"
    attempts = await store.list_attempts(run_id=run.id)
    assert [a.n for a in attempts] == [1, 2]
    assert attempts[1].branch == first.branch, "the continuation works the PR's own branch"
    open_prs = [p for p in gitea.prs.get(REPO, []) if p.state == "open"]
    assert len(open_prs) == 1, "exactly one open fleet PR on the issue"
    assert open_prs[0].number == pr.number, "it is the same PR the parked attempt pushed"


async def test_a_merge_closes_other_open_fleet_prs_on_the_issue(world) -> None:
    """#134 (#37, orphaned when #124 landed): a fleet PR left open on an issue
    whose fix has landed is closed with a pointer to the PR that landed."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    # The fleet's earlier PR on this issue: an old run, an old branch, its stamp.
    orphan = await gitea.open_or_update_pr(
        REPO,
        head="fix/issue-1-dead-package-report-button-old",
        base="master",
        title="fix: Dead package report button",
        body="refs #1\n\nan earlier attempt on an older branch\n\n<!-- fleet:run=beef -->",
    )
    assert orphan.number == 1

    await loop.tick()
    await loop.wait_idle()
    first = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, first.branch)
    assert pr is not None and pr.number != orphan.number
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    await loop.tick()
    await loop.wait_idle()

    assert len([p for p in gitea.prs[REPO] if p.merged]) == 1
    open_prs = [p for p in gitea.prs[REPO] if p.state == "open"]
    assert open_prs == [], "no open fleet PR survives the merge"
    superseded = [c for c in gitea.comments_for(REPO, orphan.number) if f"PR #{pr.number}" in c.body]
    assert superseded, "the orphan is closed with a comment naming the PR that replaced it"


def test_branch_name_is_deterministic_for_a_given_issue_and_title() -> None:
    """#134: the slug truncation changed between two batches, so the same issue
    landed on two branches and got two PRs. The branch must be a pure function
    of (issue, title): a later re-run converges on the same branch."""
    from fleet.model import Run, slugify

    title = "Self-hosting: add cornerstone/fleet to repos so the fleet works its own backlog"
    run_a = Run(id="aaaa", repo=REPO, issue=26, workflow="bugfix", name=slugify(title))
    run_b = Run(id="bbbb", repo=REPO, issue=26, workflow="bugfix", name=slugify(title))
    assert branch_name(run_a) == branch_name(run_b) == "fix/issue-26-self-hosting-add-cornerstone-fleet-to"


async def test_a_branch_conflict_does_not_abort_the_whole_tick(store: Store, tmp_path: Path, monkeypatch) -> None:
    """One attempt sharing a branch must not stop CI polling, review and merge.

    `Lease.acquire` catches the store's `BranchConflict` and re-raises it as
    `LeaseConflict`; `admit_queued` caught only the former, so the conflict
    escaped, `tick()` aborted in `run_forever`, and every later stage went with
    it. Observed live on 2026-09-04: fleetd active, unpaused, and doing nothing
    at all for as long as two attempts shared `fix/issue-1337-…` — which is why
    the critic never once ran.
    """
    import fleet.reconcile as reconcile_mod
    from fleet.lease import LeaseConflict
    from fleet.model import Admission

    make_origin(tmp_path)
    loop = make_reconcile(store, make_config(tmp_path), FakeGitea(), tmp_path)
    model = await seed_model(store, "test-ic")
    _run, attempt = await make_attempt(store, issue=700, branch="fix/issue-700-shared")
    loop.gitea.seed_issue(REPO, 700, "Shared branch test", labels=["bug"])

    async def always_admit(*_a: object, **_k: object) -> Admission:
        return Admission(ok=True, reason="", ctx_reserve=1)

    async def pick(*_a: object, **_k: object) -> object:
        return model

    async def conflict(*_a: object, **_k: object) -> None:
        raise LeaseConflict(f"another attempt is already active on the branch of {attempt.id}")

    monkeypatch.setattr(reconcile_mod, "admit", always_admit)
    monkeypatch.setattr(loop, "select_model", pick)
    monkeypatch.setattr(loop.lease, "acquire", conflict)

    started = await loop.admit_queued()  # with the bug this raises LeaseConflict

    assert started == []
    blocked = await store.get_attempt(attempt.id)
    assert blocked is not None and blocked.state is State.QUEUED
    assert "branch" in (blocked.reason or "").lower()


# ----------------------------------------------------------- §8b the smoke stage


async def test_staging_smoke_is_the_v1_no_op_without_smoke_cmd(store, tmp_path) -> None:
    """A repo without a `smoke_cmd` keeps today's behaviour exactly: pass, no run."""
    cfg = make_config(tmp_path)
    run, attempt = await make_attempt(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    ok, detail = await staging_smoke(loop, run, attempt)

    assert ok is True
    assert "no smoke command" in detail


async def test_staging_smoke_runs_the_configured_smoke_cmd(store, tmp_path) -> None:
    """With a `smoke_cmd`, the command runs in the attempt's workspace and passes."""
    cfg = make_config(tmp_path, repos=[{"name": REPO, "smoke_cmd": "echo smoke-ok"}])
    run, attempt = await make_attempt(store)
    (tmp_path / "work" / attempt.id).mkdir(parents=True)  # the attempt's workspace
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    ok, detail = await staging_smoke(loop, run, attempt)

    assert ok is True
    assert "exited 0" in detail


async def test_staging_smoke_a_failing_command_is_a_failure(store, tmp_path) -> None:
    """A non-zero exit is a failed smoke, with the output in the detail."""
    cfg = make_config(tmp_path, repos=[{"name": REPO, "smoke_cmd": "echo broke >&2; exit 3"}])
    run, attempt = await make_attempt(store)
    (tmp_path / "work" / attempt.id).mkdir(parents=True)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    ok, detail = await staging_smoke(loop, run, attempt)

    assert ok is False
    assert "exited 3" in detail
    assert "broke" in detail


async def test_staging_smoke_a_missing_workspace_without_a_branch_is_a_failure(store, tmp_path) -> None:
    """A configured command that cannot run is a failure, never a free pass."""
    cfg = make_config(tmp_path, repos=[{"name": REPO, "smoke_cmd": "echo ok"}])
    run, attempt = await make_attempt(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    ok, detail = await staging_smoke(loop, run, attempt)

    assert ok is False
    assert "does not exist" in detail


async def test_staging_smoke_reads_the_branch_back_when_the_tree_was_swept(store, tmp_path) -> None:
    """A held attempt's tree is the sweep's to take (#419); the smoke re-provisions the branch and cleans up."""
    from wp2_support import git, make_origin

    make_origin(tmp_path)
    cfg = make_config(tmp_path, repos=[{"name": REPO, "smoke_cmd": "cat src/thing.py"}])
    run, attempt = await make_attempt(store, branch="fix/smoke")
    seed = tmp_path / "seed"
    git("checkout", "-b", "fix/smoke", cwd=seed)
    git("push", "origin", "fix/smoke", cwd=seed)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    work = tmp_path / "work"
    assert not (work / attempt.id).exists()

    ok, detail = await staging_smoke(loop, run, attempt)

    assert ok is True, detail
    assert "exited 0" in detail
    assert not (work / f"{attempt.id}.smoke").exists()
    assert not (work / f"{attempt.id}.smoke.dsh").exists()


async def test_staging_smoke_a_command_that_hangs_times_out(store, tmp_path) -> None:
    cfg = make_config(tmp_path, repos=[{"name": REPO, "smoke_cmd": "sleep 30"}])
    run, attempt = await make_attempt(store)
    (tmp_path / "work" / attempt.id).mkdir(parents=True)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    ok, detail = await staging_smoke(loop, run, attempt, timeout_s=1)

    assert ok is False
    assert "timed out" in detail


async def test_smoke_stage_runs_smoke_cmd_and_parks_on_failure(store, tmp_path) -> None:
    """End to end: a configured `smoke_cmd` runs after the merge; a failing one
    records the smoke evidence event and parks the attempt with `review:held`."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, repos=[{"name": REPO, "smoke_cmd": "exit 7"}])
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )

    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED, "a failed smoke parks the run, it does not close"
    assert "smoke failed" in (after.reason or "")
    assert HELD_LABEL in (await gitea.get_issue(REPO, 1)).labels
    evidence = await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=50)
    smoke_events = [e for e in evidence if e.payload.get("type") == "smoke"]
    assert len(smoke_events) == 1
    assert smoke_events[0].payload["ok"] is False
    assert "exited 7" in smoke_events[0].payload["detail"]
    # The merge itself still happened — the smoke is after it, and it stands.
    assert [p for p in gitea.prs.get(REPO, []) if p.merged]


async def test_smoke_stage_a_passing_smoke_cmd_closes_the_run(store, tmp_path) -> None:
    """A passing `smoke_cmd` records a passing smoke event and the run closes."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, repos=[{"name": REPO, "smoke_cmd": "echo ok"}])
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )

    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})

    await loop.tick()
    await loop.wait_idle()

    after = await store.get_attempt(attempt.id)
    assert after.state is State.DONE
    evidence = await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=50)
    smoke_events = [e for e in evidence if e.payload.get("type") == "smoke"]
    assert len(smoke_events) == 1
    assert smoke_events[0].payload["ok"] is True
    assert (await gitea.get_issue(REPO, 1)).state == "closed"


# ------------------------------------------------------- §6a no_overlap reads claims


async def _contending_attempt(store: Any, *, glob: str, issue: int = 2, title: str = "other change") -> tuple[Any, Any]:
    """A second open run in the repo whose attempt is mid-flight (`ci_wait`).

    `ci_wait` is one of the states the old v1 approximation blocked on, so a
    check that passes with it present proves the approximation is gone.
    """
    run, attempt = await make_attempt(store, issue=issue, title=title)
    await store.update_attempt_state(attempt.id, State.CI_WAIT, reason="simulated mid-flight")
    await store.add_claim(attempt.id, REPO, glob)
    return run, attempt


async def test_no_overlap_passes_when_claims_do_not_touch_the_changed_files(world) -> None:
    """The old 'any other open run in the repo' block is gone (spec §6a)."""
    store, loop = world["store"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)

    # The fixing harness committed `src/thing.py`; the ledger carries that
    # payload, which is what the check now compares against.
    changed = await loop._attempt_changed_files(run, attempt)
    assert "src/thing.py" in changed

    # A second open run, mid CI, claiming a directory this attempt never
    # touched. v1 blocked the merge here; claims say there is nothing to fight.
    _, other = await _contending_attempt(store, glob="docs/**")

    ok, why = await loop._require_no_overlap(run, attempt)
    assert ok is True, why
    assert why == "no overlapping claim", "a verified clean pass says it compared and found nothing"
    assert other.id in [c.attempt_id for c in await store.active_claims(REPO)]  # the claim is really active


async def test_no_overlap_fails_when_claims_touch_the_changed_files(world) -> None:
    """A real file overlap holds the merge and names the contending attempt."""
    store, loop = world["store"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)
    _, other = await _contending_attempt(store, glob="src/**")

    ok, why = await loop._require_no_overlap(run, attempt)
    assert ok is False
    assert "src/**" in why
    assert other.id in why, "the reason must name the contending attempt"
    assert attempt.id not in why, "the merging attempt must not be blamed for its own file"


async def test_no_overlap_ignores_the_attempts_own_claims(world) -> None:
    """Claiming the file you are about to merge is not a conflict with yourself."""
    store, loop = world["store"], world["loop"]
    attempt, _ = await _drive_to_review(world)
    run = await store.get_run(attempt.run_id)
    await store.add_claim(attempt.id, REPO, "src/thing.py")

    ok, why = await loop._require_no_overlap(run, attempt)
    assert ok is True, why


async def test_no_overlap_unknown_paths_holds_when_claims_exist(world) -> None:
    """No recorded changed files is *unknown*, not clear: the claims-only check holds.

    The old code passed here — nothing to compare, so nothing to find — which
    let an attempt with no commit paths on record merge over another pod's
    active work (#135).
    """
    store, loop = world["store"], world["loop"]
    await _drive_to_review(world)
    run = await store.create_run(REPO, 3, "bugfix", title="no commit yet")
    attempt = await store.create_attempt(
        run.id, 1, branch="fix/issue-3", harness="fake", node="test-node"
    )
    _, other = await _contending_attempt(store, glob="src/**", issue=4)

    assert await loop._attempt_changed_files(run, attempt) == []
    ok, why = await loop._require_no_overlap(run, attempt)
    assert ok is False
    assert "could not determine changed files" in why
    assert "src/**" in why, "the hold must name what it cannot rule out"
    assert other.id in why, "the hold must name the contending attempt"


async def test_no_overlap_commit_event_without_paths_key_is_unknown(world) -> None:
    """A `git.commit` event with no `paths` payload (the pre-#108 shape) is unknown, not clear."""
    store, loop = world["store"], world["loop"]
    await _drive_to_review(world)
    run = await store.create_run(REPO, 3, "bugfix", title="committed before the ledger kept paths")
    attempt = await store.create_attempt(
        run.id, 1, branch="fix/issue-3", harness="fake", node="test-node"
    )
    await store.add_event(
        attempt.id,
        EventKind.TOOL_CALL,
        {"tool": "git.commit", "ok": True, "sha": "deadbeef", "message": "fix the thing"},
    )
    _, other = await _contending_attempt(store, glob="src/**", issue=4)

    # The commit event is really there; it simply carries no `paths` key, the
    # way every commit recorded before #108 did.
    commits = [
        e.payload
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.TOOL_CALL, limit=50)
        if e.payload.get("tool") == "git.commit" and e.payload.get("ok") is True
    ]
    assert commits == [{"tool": "git.commit", "ok": True, "sha": "deadbeef", "message": "fix the thing"}]
    assert await loop._attempt_changed_files(run, attempt) == []

    ok, why = await loop._require_no_overlap(run, attempt)
    assert ok is False
    assert "could not determine changed files" in why
    assert "src/**" in why
    assert other.id in why


async def test_no_overlap_unknown_paths_passes_when_the_repo_is_quiet(world) -> None:
    """Unknown paths with nobody claiming anything: the claims-only check lets it through — and says so."""
    store, loop = world["store"], world["loop"]
    await _drive_to_review(world)
    run = await store.create_run(REPO, 3, "bugfix", title="no commit yet")
    attempt = await store.create_attempt(
        run.id, 1, branch="fix/issue-3", harness="fake", node="test-node"
    )

    ok, why = await loop._require_no_overlap(run, attempt)
    assert ok is True
    assert "could not determine changed files" in why
    assert "no other active claims" in why, "the fallback must not pass off as a verified clean pass"


async def test_the_shipped_feature_workflow_is_off_until_config_says_otherwise(store, tmp_path, caplog) -> None:
    """`workflows/feature.yaml` ships dark, and routes only its own label.

    Shipping a workflow file must never widen what the fleet picks up — the
    authority is `labels.trigger`. So a repo full of `type:feature` issues stays
    untouched until an operator adds the label, and adding it routes those
    issues to the feature prompt rather than to the bug-fix one.
    """
    from pathlib import Path as _Path

    from fleet.workflow import load_workflows

    make_origin(tmp_path)
    shipped = _Path(__file__).resolve().parents[1] / "workflows"

    off = make_config(tmp_path, labels={"trigger": ["bug"]})
    with caplog.at_level("WARNING"):
        loop = make_reconcile(store, off, FakeGitea(), tmp_path, workflows_dir=str(shipped))
    assert loop.trigger_labels() == {"bug": "bugfix"}
    assert "type:feature" not in loop.trigger_labels()
    assert "workflow feature is skipped" in caplog.text

    on = make_config(tmp_path, labels={"trigger": ["bug", "type:feature"]})
    loop = make_reconcile(store, on, FakeGitea(), tmp_path, workflows_dir=str(shipped))
    assert loop.trigger_labels() == {"bug": "bugfix", "type:feature": "feature"}

    # The stage id the loop looks work up by, and the prompt that differs.
    wfs = load_workflows(str(shipped), on)
    feature = wfs["feature"]
    stage = feature.stage("fix")
    assert stage is not None, "the loop finds the implementation stage by id 'fix'"
    assert _Path(feature.resolve_prompt(stage)).name == "feature.md"
    assert (_Path(shipped).parent / "prompts" / "feature.md").is_file()
    # Same pod spec as the bug-fix workflow: only the instructions differ.
    assert stage.pod.tools == wfs["bugfix"].stage("fix").pod.tools
    assert loop._fix_harness_name("feature") == loop._fix_harness_name("bugfix")


# ------------------------------------------------- self-hosting (cornerstone/fleet#26)

EXAMPLE_CONFIG = Path(__file__).resolve().parents[1] / "config.example.yaml"
FLEET_REPO = "cornerstone/fleet"


def _example_repos() -> list[str]:
    """`repos:` exactly as written in config.example.yaml — the template every node copies."""
    data = yaml.safe_load(EXAMPLE_CONFIG.read_text())
    # Post-#15 an entry is a bare string *or* a {name, smoke_cmd} mapping.
    return [str(repo["name"]) if isinstance(repo, dict) else str(repo) for repo in data["repos"]]


def test_config_example_lists_the_fleet_repo() -> None:
    """The template a node copies must list the fleet's own repo (#26).

    While `repos:` held only cornerstone/corner and cornerstone/bugfix-testbed,
    the label diff in `Reconcile` (spec §9 step 1) never listed an issue in
    cornerstone/fleet, so labelling the fleet's own issues `bug` did nothing.
    """
    assert FLEET_REPO in _example_repos()


async def test_label_diff_self_hosts_the_fleet_repo(store: Store, tmp_path: Path) -> None:
    """The done-when of #26 as one tick: label a fleet-repo issue, get a run.

    The config takes `repos:` from config.example.yaml itself, so this proves
    nothing until the example self-hosts. A `FakeGitea` seeded with a
    `cornerstone/fleet` issue carrying `bug` + `agent-ready` creates exactly
    one run; the same labels plus `needs-human` (in `labels.skip`) create none.
    """
    cfg = make_config(tmp_path, repos=_example_repos())
    assert FLEET_REPO in cfg.repo_names
    make_origin(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(FLEET_REPO, 1, "Dispatch the fleet's own backlog", labels=["bug", "agent-ready"])
    gitea.seed_issue(FLEET_REPO, 2, "Wait for a human first", labels=["bug", "needs-human"])
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    created = await loop.label_diff()
    assert [(r.repo, r.issue) for r in created] == [(FLEET_REPO, 1)]
    runs = await store.list_runs(open_only=True)
    assert [(r.repo, r.issue) for r in runs] == [(FLEET_REPO, 1)]
    assert len(await store.list_attempts([State.QUEUED])) == 1

    # A second tick sees no label change and does nothing.
    assert await loop.label_diff() == []
    assert len(await store.list_runs(open_only=True)) == 1


@pytest.mark.parametrize("workflow", ["supervised-bugfix", "supervised-feature"])
async def test_supervised_workflow_keeps_approved_pr_for_operator(world, workflow):
    """Even a green CI and independent approval must not auto-land this batch."""
    from fleet.workflow import load_workflow

    loop = world["loop"]
    spec = load_workflow(Path(__file__).parents[1] / "workflows" / f"{workflow}.yaml", loop.cfg)
    assert spec.trigger.labels == []
    assert spec.stage("fix").prompt == ("prompts/feature.md" if workflow.endswith("feature") else "prompts/fix.md")
    assert spec.stage("review").verdicts["held"] == "fix"
    assert spec.stage("review").verdicts["advisory"] == "park"
    loop.workflows[workflow] = spec
    queued = await loop.queue_run(REPO, 1, workflow=workflow, by="operator")
    run = await world["store"].get_run(queued["run"])
    assert run.workflow == workflow
    await _green(world)
    await loop.tick()
    await loop.wait_idle()

    attempt = (await world["store"].list_attempts())[0]
    assert attempt.state is State.PARKED
    verdicts = await world["store"].list_events(attempt_id=attempt.id, kind=EventKind.VERDICT)
    assert verdicts[0].payload["verdict"] == str(Verdict.APPROVED)
    assert verdicts[0].payload["independent"] is True
    assert not any(p.merged for p in world["gitea"].prs[REPO])
    assert (await world["gitea"].get_issue(REPO, 1)).state == "open"


async def test_acceptance_plan_gate_reads_ledger_not_claimed_evidence(world):
    from fleet.sentinel import SentinelResult

    store, loop = world["store"], world["loop"]
    run, attempt = await make_attempt(store)
    await store.set_policy(attempt.id, {"tools": ["task.plan", "git.commit"]})
    result = SentinelResult(attempt_id=attempt.id, outcome=Outcome.DONE, commits=1,
                            evidence=["acceptance-plan", "tests-red-green"])
    ok, why = await loop.verify_gates(attempt, result, None)
    assert ok is False and "task.plan" in why
    plan = {
        "expected_behavior": "Click downloads report", "reproduction": "Click currently does nothing",
        "checks": ["pytest tests/report_test.py"], "scope": ["src/report.py"], "risks": "Preserve auth",
    }
    await store.add_event(attempt.id, EventKind.EVIDENCE,
                          {"type": "acceptance-plan", "ok": True, "plan": plan})
    assert await loop.verify_gates(attempt, result, None) == (True, "")
    # A saved plan does not satisfy the independent regression evidence gate.
    route = await seed_route(store, required_evidence=["tests-red-green"])
    ok, why = await loop.verify_gates(attempt, None, route)
    assert ok is False and "tests-red-green" in why
    pr = await loop._open_pr(run, attempt, result)
    assert "Click downloads report" in pr.body


# ---------------------------------------------- #235 the label scan is edge-triggered
#
# Once a route's `labels_seen` matched the issue's labels, `label_diff` never
# looked at the issue again — even after its only run parked or declined. On
# CT 100 that left 55 open `bug` issues with no open run while every tick
# logged `routed: 0, runs_created: 0` and nothing alerted.


async def _finish_the_worlds_run(
    world,
    *,
    state=State.PARKED,
    reason: str,
    outcome: Outcome | None = None,
    hours_ago: float | None = None,
):
    """Route the fixture's issue, let the scan open its run, end that run in
    `state`/`reason`, and (when given) age its `closed_at` back by `hours_ago`."""
    store, loop = world["store"], world["loop"]
    created = await loop.label_diff()
    assert len(created) == 1
    run = created[0]
    attempt = await store.latest_attempt(run.id)
    assert attempt is not None
    await store.update_attempt_state(attempt.id, state, outcome=outcome, reason=reason)
    if hours_ago is not None:
        async with store.pool.acquire() as conn:
            await conn.execute(
                "UPDATE fleet.runs SET closed_at = $2 WHERE id = $1",
                run.id,
                datetime.now(UTC) - timedelta(hours=hours_ago),
            )
    return run


async def test_an_unchanged_route_reopens_a_parked_run_after_the_cooldown(world) -> None:
    """The reported bug: the run parked, the labels never changed, and nothing
    ever looked at the issue again."""
    store, loop = world["store"], world["loop"]
    parked = await _finish_the_worlds_run(world, reason="wall clock: no changes produced", hours_ago=25)

    report = TickReport()
    created = await loop.label_diff(report)

    assert len(created) == 1 and created[0].id != parked.id
    assert report.runs_created == 1
    assert report.unworked == 0, "the re-opened run means the backlog is being worked"
    assert [r.issue for r in await store.list_runs(open_only=True)] == [1]


@pytest.mark.parametrize("state", [State.QUEUED, State.RUNNING, State.REVIEW])
async def test_unworked_excludes_an_issue_with_an_open_run(world, state) -> None:
    store, loop = world["store"], world["loop"]
    run = (await loop.label_diff())[0]
    attempt = await store.latest_attempt(run.id)
    await store.update_attempt_state(attempt.id, state)
    report = TickReport()
    assert await loop.label_diff(report) == []
    assert report.unworked == 0


async def test_an_unchanged_route_does_not_reopen_a_rebase_conflict_park(world) -> None:
    """The rebase-conflict wall is master's own changes: even when the operator
    has not put `needs-human` in `labels.skip`, the cooldown must not re-open a
    run parked with the marker — only the human's relabel does (#265)."""
    loop, gitea = world["loop"], world["gitea"]
    # The skip label is a separate, config-dependent line of defense; take it
    # out so this test proves the guard in `_requeue_due` on its own.
    loop.cfg.labels.skip = [label for label in loop.cfg.labels.skip if label != NEEDS_HUMAN_LABEL]
    parked = await _finish_the_worlds_run(
        world,
        reason=f"merge failed: {HUMAN_REBASE_MARKER}: Gitea 500: rebase: CONFLICT (content) in tests/test_reconcile.py",
        hours_ago=25,
    )

    report = TickReport()
    assert await loop.label_diff(report) == []
    assert report.runs_created == 0, "no re-dispatch against a wall no pod can cross"
    assert report.unworked == 1, "still visible: a human sees it is not being worked"

    # The human's relabel is what re-opens the issue.
    await gitea.set_labels(REPO, 1, add=[NEEDS_HUMAN_LABEL])
    report = TickReport()
    created = await loop.label_diff(report)
    assert len(created) == 1 and created[0].id != parked.id
    assert report.runs_created == 1, "the relabel after the rebase re-opens the run"


async def test_an_unchanged_route_waits_out_the_cooldown_before_reopening(world) -> None:
    """`requeue_after_s` (24 h by default) keeps a just-parked issue from
    churning: a fresh park is counted, not re-run."""
    loop = world["loop"]
    await _finish_the_worlds_run(world, reason="wall clock", hours_ago=1)

    report = TickReport()
    assert await loop.label_diff(report) == []
    assert report.runs_created == 0
    assert report.unworked == 1, "the stalled issue is counted, not hidden"


async def test_an_unchanged_route_keeps_an_already_fixed_decline_terminal(world) -> None:
    """A cooldown must not buy the same 'already fixed' answer every day."""
    loop = world["loop"]
    declined = await _finish_the_worlds_run(
        world, state=State.DECLINED, outcome=Outcome.DECLINED, reason="already fixed on branch", hours_ago=25
    )

    report = TickReport()
    created = await loop.label_diff(report)

    assert created == []
    assert report.runs_created == 0
    assert (await world["store"].latest_run(REPO, 1)).id == declined.id


async def test_an_unchanged_route_does_not_reopen_a_not_fixable_decline(world) -> None:
    """A pod that says the issue itself is not a task has already answered the
    question; re-opening the run would spend another attempt on the same answer."""
    loop = world["loop"]
    await _finish_the_worlds_run(
        world, state=State.DECLINED, outcome=Outcome.DECLINED, reason="not fixable — the issue is wrong", hours_ago=25
    )

    report = TickReport()
    assert await loop.label_diff(report) == []
    assert report.runs_created == 0
    # The decline is terminal, so the issue leaves the trigger backlog with the
    # pod's reason on it (`fleet:declined`) instead of counting as unworked.
    assert report.unworked == 0 and report.settled_unworked == 1
    labels = (await world["gitea"].get_issue(REPO, 1)).labels
    assert "bug" not in labels and "fleet:declined" in labels


async def test_an_unchanged_human_route_never_reopens_and_never_counts(world) -> None:
    """Human-owned routes never had an agent run to lose, so they are neither
    re-run nor noise in the unworked count."""
    store, loop = world["store"], world["loop"]
    await seed_route(store, REPO, 1, owner="human", change_class="human-only")

    report = TickReport()
    assert await loop.label_diff(report) == []
    assert report.unworked == 0


async def test_an_unchanged_route_does_not_reopen_a_done_run(world) -> None:
    """`done` is a completion, not a stall: a human closes the issue or relabels
    it; the scan does not second-guess a finished job every 24 h."""
    loop = world["loop"]
    await _finish_the_worlds_run(world, state=State.DONE, outcome=Outcome.DONE, reason="merged", hours_ago=25)

    report = TickReport()
    assert await loop.label_diff(report) == []


async def test_the_unworked_count_ignores_issues_paused_by_a_skip_label(world) -> None:
    """A skip label is an operator pause, not a stall — counting it would make
    the tick line permanently overstate the backlog."""
    loop, gitea = world["loop"], world["gitea"]
    await _finish_the_worlds_run(world, reason="wall clock")  # a fresh park: cooling down
    await gitea.set_labels(REPO, 1, add=["blocked"])
    await loop.label_diff()  # the relabel re-routes; the skip label stops the run

    report = TickReport()
    assert await loop.label_diff(report) == []  # the route is unchanged and no run exists
    assert report.unworked == 0, "a skip-labelled issue is paused on purpose, not stalled"


async def test_requeue_can_be_switched_off_but_the_backlog_stays_visible(world) -> None:
    loop = world["loop"]
    await _finish_the_worlds_run(world, reason="wall clock", hours_ago=25)
    loop.cfg.requeue_after_s = 0

    report = TickReport()
    assert await loop.label_diff(report) == []
    assert report.runs_created == 0
    assert report.unworked == 1, "switching the re-open off must not hide the backlog"


async def test_the_tick_report_is_stored_for_status_and_carries_unworked(world) -> None:
    """The tick line and `fleet status` read the same count: the last tick's
    report sits in a kv row the API and the `--pg` client both merge in."""
    store, loop = world["store"], world["loop"]
    await _finish_the_worlds_run(world, reason="wall clock", hours_ago=1)  # stalled, cooling down

    report = await loop.tick()

    assert report.unworked == 1
    stored = await store.kv_get(TICK_REPORT_KEY)
    assert isinstance(stored, dict) and stored["unworked"] == 1


async def test_drain_during_model_lookup_prevents_late_admission(world, monkeypatch):
    loop, store = world["loop"], world["store"]
    await loop.label_diff()
    original = loop.select_model

    async def select(*args, **kwargs):
        result = await original(*args, **kwargs)
        loop.begin_drain()
        return result

    monkeypatch.setattr(loop, "select_model", select)
    assert await loop.admit_queued() == []
    assert not loop._tasks
    assert all(a.state.value == "queued" for a in await store.list_attempts())


async def test_graceful_drain_keeps_live_critic_result_valid(store, tmp_path):
    from types import SimpleNamespace

    cfg = make_config(tmp_path, drain_timeout_s=2)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    sentinel = SimpleNamespace(shutting_down=False)
    loop._sentinels["critic"] = sentinel
    work = asyncio.create_task(asyncio.sleep(10))
    loop._tasks["critic"] = work
    stop = asyncio.Event()
    draining = asyncio.create_task(daemon.drain(loop, store, cfg, stop))
    try:
        await asyncio.sleep(0.1)
        assert loop.draining
        assert not sentinel.shutting_down, "a live review must remain valid during graceful drain"
        assert not stop.is_set()
        loop._tasks.clear()
        await asyncio.wait_for(draining, 1)
        assert stop.is_set()
        assert not loop._shutting_down
    finally:
        draining.cancel()
        work.cancel()
        await asyncio.gather(draining, work, return_exceptions=True)


@pytest.mark.parametrize("paused", [True, False])
async def test_parked_pr_continuation_respects_pause_and_attempt_ceiling(world, paused):
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    run = await store.create_run(REPO, 91, "bugfix")
    attempt = await store.create_attempt(run.id, 1 if paused else 3, branch="fix/held", policy=Policy(paused=paused))
    await store.update_attempt_state(attempt.id, State.PARKED, reason="operator hold")
    pr = gitea.seed_pr(REPO, 91, body=f"refs #91\n<!-- fleet:run={run.id} -->", head_branch="fix/held")
    assert await loop._continue_parked_run(REPO, 91, [pr])
    assert len(await store.list_attempts(run_id=run.id)) == 1
    assert (await store.get_run(run.id)).state is State.PARKED


async def test_supersession_does_not_close_a_human_pr_with_a_fleet_marker(world):
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    run = await store.create_run(REPO, 92, "bugfix")
    human = gitea.seed_pr(REPO, 92, user="operator", body=f"refs #92\n<!-- fleet:run={run.id} -->")
    replacement = gitea.seed_pr(REPO, 93, body=f"refs #92\n<!-- fleet:run={run.id} -->")
    await loop._supersede_other_prs(run, replacement)
    assert (await gitea.get_pr(REPO, human.number)).state == "open"


# --------------------------------------------- the review contract and the pin
#
# The corner sweep of 2026-09-06 read 39 PRs the label scan called ready and
# held 9 of them: hallucinated lookup tables, a save path that always threw, a
# rent-unit inversion. What made that review useful was a fixed output shape —
# a verdict word, whether it fixes the issue, findings at file:line, whether the
# tests are real — and what made one of its holds *stick* was nothing: the PR
# body was edited, the head never moved, and the run walked past the hold.


CONTRACT_REVIEW = """\
Verdict: HOLD
Fixes the issue: partial — it clears the symptom but not the reported cause.
Findings:
- [BLOCKING] ingest/lib/resolution.py:88 — `normalize_name` now lowercases before
  the org check, so `LLC` never matches ORG_PATTERNS and every company routes as
  a person.
- [WARN] ingest/lib/resolution.py:12 — the new regex is compiled per call.
- [NIT] tests/test_resolution.py:40 — name the case, not `test_2`.
Tests: ceremonial — `test_normalize` asserts the function returns a string; it
  passes with the fix reverted.
Risk: med — owner classification feeds the campaign targeting tables.
Quality note: Competent as far as it goes, but under-scoped: the author fixed
  the crash in the traceback rather than the classification bug the issue
  described. Nothing was invented. A senior engineer would not have shipped it
  with that test.

VERDICT: held
"""


def test_the_contract_block_parses_to_one_verdict() -> None:
    """The report shape and the machine line are one answer, not two (#197)."""
    review = parse_review(CONTRACT_REVIEW)
    assert review.verdict is Verdict.HELD
    assert review.close is False
    # The findings survive: they are the next attempt's input.
    assert "ORG_PATTERNS" in review.reasons
    assert "Tests: ceremonial" in review.reasons


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ("VERDICT: MERGE", Verdict.APPROVED),
        ("VERDICT: merge-with-nits", Verdict.APPROVED),
        ("VERDICT: HOLD", Verdict.HELD),
        ("VERDICT: CLOSE", Verdict.HELD),
        ("VERDICT: advisory", Verdict.ADVISORY),
        # The words the ledger has always used keep working.
        ("VERDICT: approved", Verdict.APPROVED),
        ("VERDICT: held", Verdict.HELD),
    ],
)
def test_the_reviewers_vocabulary_maps_onto_the_ledgers(answer: str, expected: Verdict) -> None:
    assert parse_verdict(f"reasons\n\n{answer}")[0] is expected


def test_close_is_a_hold_that_says_so() -> None:
    """`CLOSE` never closes anything by itself: it holds, and a human decides."""
    review = parse_review("This duplicates #1420, which merged yesterday.\n\nVERDICT: close")
    assert review.verdict is Verdict.HELD
    assert review.close is True
    assert "closed" in review.reasons


def test_the_contracts_own_alternation_is_not_an_answer() -> None:
    """`MERGE | MERGE-WITH-NITS | HOLD | CLOSE` is the template, spaces and all."""
    assert parse_verdict("Verdict: MERGE | MERGE-WITH-NITS | HOLD | CLOSE")[0] is None
    assert parse_verdict("VERDICT: approved|held|advisory")[0] is None


def test_the_block_field_and_the_machine_line_are_not_a_contradiction() -> None:
    """Two spellings of one answer is one answer; two answers is none."""
    assert parse_verdict("Verdict: MERGE\n\nVERDICT: approved")[0] is Verdict.APPROVED
    assert parse_verdict("Verdict: MERGE\n\nVERDICT: held")[0] is None


async def test_a_verdict_names_the_head_it_reviewed(world) -> None:
    """The reviewed SHA is in the payload and in the comment (#197)."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    loop.critic_factory = lambda a, pod: critic_harness(
        "MERGE",
        "Verdict: MERGE\nFixes the issue: yes — the reported button now fires.\n"
        "Findings:\n- [NIT] src/thing.py:1 — the constant could be named.\n"
        "Tests: real — reverting the fix reddens `test_thing`.\nRisk: low — one call site.\n"
        "Quality note: Competent and correctly scoped. Nothing invented.",
    )
    await _green(world)
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)

    await loop.tick()
    await loop.wait_idle()

    verdicts = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=5)
    assert verdicts[0].payload["verdict"] == str(Verdict.APPROVED)
    assert verdicts[0].payload["head_sha"] == pr.head_sha
    body = "\n".join(c.body for c in await gitea.list_comments(REPO, 1))
    assert pr.head_sha[:12] in body, "a reader must be able to see which commit was reviewed"


async def test_a_hold_is_not_cleared_by_re_reviewing_the_same_head(world) -> None:
    """Only a review of a newer head clears a hold (#197, corner#1519).

    The failure this pins: a run held on a file:line finding, then nudged — a
    label edit, a PR body edit, a re-queue — and reviewed again on the very same
    commit, where a second opinion is just a second roll of the dice.
    """
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _green(world)
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    run = await store.get_run(attempt.run_id)
    await loop._record_verdict(
        run,
        attempt,
        Verdict.HELD,
        "1. The test does not assert the fixed value.",
        independent=True,
        head_sha=pr.head_sha,
        stage=loop.workflows["bugfix"].stage("review"),
    )
    # Back into review on the same commit, as a re-queue would leave it.
    await store.update_attempt_state(attempt.id, State.REVIEW, reason="re-queued by a human")

    def never(attempt_, pod):  # pragma: no cover - the point is that it is not called
        raise AssertionError("the critic must not re-review a head it already held")

    loop.critic_factory = never
    assert await loop.run_critic(run, attempt) is Verdict.HELD

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED
    assert pr.head_sha[:12] in (after.reason or "")
    assert HELD_LABEL in gitea.labels_for(REPO, 1)
    assert not any(p.merged for p in gitea.prs.get(REPO, [])), "nothing merged on a standing hold"


async def test_a_new_head_is_reviewed_again(world) -> None:
    """The pin is on the SHA, not on the run: a real fix gets a real review."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _green(world)
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    run = await store.get_run(attempt.run_id)
    await loop._record_verdict(
        run,
        attempt,
        Verdict.HELD,
        "1. Not there yet.",
        independent=True,
        head_sha="a-head-that-was-fixed",
        stage=loop.workflows["bugfix"].stage("review"),
    )
    await store.update_attempt_state(attempt.id, State.REVIEW, reason="pushed a fix")
    loop.critic_factory = lambda a, pod: critic_harness("MERGE", "The boundary case is asserted now.")

    assert await loop.run_critic(run, attempt) is Verdict.APPROVED
    assert any(p.merged for p in gitea.prs.get(REPO, []))


async def test_a_moved_head_is_not_merged_on_the_old_review(world) -> None:
    """A push after the approval un-reviews the change (#197)."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _green(world)
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    run = await store.get_run(attempt.run_id)
    await loop._record_verdict(
        run,
        attempt,
        Verdict.APPROVED,
        "Looks right.",
        independent=True,
        head_sha="the-sha-that-was-reviewed",
        stage=None,
    )
    await store.update_attempt_state(attempt.id, State.REVIEW, reason="approved")

    await loop.advance(run, attempt, after="review")

    after = await store.get_attempt(attempt.id)
    assert after.state is State.PARKED
    assert "no longer the PR head" in (after.reason or "")
    assert not any(p.merged for p in gitea.prs.get(REPO, []))


async def test_closed_issue_is_not_admitted_even_when_cached_open(world):
    loop, store, gitea = world["loop"], world["store"], world["gitea"]
    runs = await loop.label_diff()
    assert len(runs) == 1
    await gitea.close_issue(REPO, 1)
    started = await loop.admit_queued()
    assert started == []
    attempt = await store.latest_attempt(runs[0].id)
    assert attempt.state is State.DONE
    assert (await store.get_run(runs[0].id)).state is State.DONE
    assert not loop._tasks


async def test_closed_issue_cannot_be_requeued_explicitly(world):
    from fleet.reconcile import RequeueError

    loop, store, gitea = world["loop"], world["store"], world["gitea"]
    run = await _finish_the_worlds_run(world, reason="temporary failure", hours_ago=25)
    before = await store.latest_attempt(run.id)
    await gitea.close_issue(REPO, 1)
    with pytest.raises(RequeueError, match="closed"):
        await loop.requeue_run(run.id, findings="try again")
    assert (await store.latest_attempt(run.id)).id == before.id


async def test_closed_issue_result_does_not_create_a_pr(world):
    from fleet.sentinel import SentinelResult

    loop, store, gitea = world["loop"], world["store"], world["gitea"]
    run = (await loop.label_diff())[0]
    attempt = await store.latest_attempt(run.id)
    await store.update_attempt_state(attempt.id, State.RUNNING)
    await gitea.close_issue(REPO, 1)
    await loop.post_harness(run, attempt, SentinelResult(attempt.id, Outcome.DECLINED, reason="already resolved"))
    assert (await store.get_attempt(attempt.id)).state is State.DONE
    assert await gitea.list_pulls(REPO) == []


async def test_human_can_explicitly_retry_an_intentional_decline(world):
    run = await _finish_the_worlds_run(
        world, state=State.DECLINED, outcome=Outcome.DECLINED, reason="already fixed", hours_ago=25
    )
    result = await world["loop"].requeue_run(run.id, findings="The behavior regressed; see the new reproduction.")
    attempt = await world["store"].latest_attempt(run.id)
    assert result["attempt"] == attempt.id
    assert attempt.state is State.QUEUED


async def test_explicitly_reopened_resolved_issue_can_run_again(world):
    from fleet.resolution import complete_issue_run

    loop, store, gitea = world["loop"], world["store"], world["gitea"]
    run = (await loop.label_diff())[0]
    attempt = await store.latest_attempt(run.id)
    await gitea.close_issue(REPO, 1)
    await complete_issue_run(store, run, attempt, "verified resolved")
    assert await loop.label_diff() == []
    gitea._issue(REPO, 1).state = "open"
    created = await loop.label_diff()
    assert len(created) == 1 and created[0].id != run.id


async def test_direct_queue_refuses_a_closed_issue(world):
    from fleet.queue import QueueError

    await world["gitea"].close_issue(REPO, 1)
    with pytest.raises(QueueError, match="issue is closed"):
        await world["loop"].queue_run(REPO, 1)
    assert await world["store"].get_open_run(REPO, 1) is None


async def test_unavailable_issue_state_withholds_without_burning_a_retry(world):
    loop, store, gitea = world["loop"], world["store"], world["gitea"]
    run = (await loop.label_diff())[0]
    gitea.fail("get_issue")
    assert await loop.admit_queued() == []
    attempt = await store.latest_attempt(run.id)
    assert attempt.state is State.QUEUED
    assert await store.list_events(attempt.id, kind="tick.attempt_error") == []
    assert await store.list_events(attempt.id, kind=EventKind.FAILURE) == []
    assert attempt.reason is None


async def test_reserved_deployment_excludes_pinned_retry_and_does_not_eject_running_work(store, tmp_path):
    from fleet.model import Tier

    make_origin(tmp_path)
    cfg = make_config(tmp_path, models={"ic": "Q"})
    a = ModelRef(name="Q@a", group_name="Q", endpoint="http://a/v1", tier=Tier.IC, ctx_tokens=262144,
                 probe_ok=True, probed_at=datetime.now(UTC))
    b = a.model_copy(update={"name": "Q@b", "endpoint": "http://b/v1"})
    for model in (a, b):
        await store.upsert_model(model)
    run = await store.create_run(REPO, 987, "bugfix")
    attempt = await store.create_attempt(run.id, branch="fix/reserved")
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    attempt.model_name = a.name
    cfg.model_plane.reserved_deployments = [a.name]
    assert not await loop._has_room(a, 0)
    assert not await loop._seats_available(a, 0)
    assert (await loop.select_model(attempt, run)).name == b.name
    await store.update_attempt_state(attempt.id, State.RUNNING)
    cfg.model_plane.reserved_deployments = [a.name, b.name]
    assert await loop.select_model(attempt, run) is None
    assert "reserved for interactive use" in await loop._model_unavailable_reason(run, 0)
    assert (await store.get_attempt(attempt.id)).state == State.RUNNING


@pytest.mark.parametrize("invalid", [None, "head", "body", "failed", "dirty"])
async def test_pr_handoff_preserves_only_the_verified_current_body(world, invalid):
    import hashlib

    from fleet.checklist import render_pr_body
    from fleet.sentinel import SentinelResult

    store, loop, gitea = world["store"], world["loop"], world["gitea"]
    run, attempt = await make_attempt(store)
    authored = render_pr_body(issue=run.issue, root_cause="The author supplied the precise explanation.",
                              tests=["The regression fails before the fix and passes afterwards."])
    pr = await gitea.open_or_update_pr(
        run.repo, head=attempt.branch, base="master", title="Specific fix", body=authored,
    )
    payload = {"type": "pr-body", "ok": invalid != "failed", "pr": pr.number,
               "body_sha256": hashlib.sha256(authored.encode()).hexdigest(),
               "provenance": {"clean": invalid != "dirty", "head_sha": pr.head_sha if invalid != "head" else "old"}}
    await store.add_event(attempt.id, EventKind.EVIDENCE, payload)
    if invalid == "body":
        pr = await gitea.open_or_update_pr(
            run.repo, head=attempt.branch, base="master", title=pr.title, body=authored + "\nUnverified edit",
        )
    result = SentinelResult(attempt_id=attempt.id, outcome=Outcome.DONE, head_sha=pr.head_sha,
                            branch=attempt.branch, summary="A brief final summary.")
    updated = await loop._open_pr(run, attempt, result)
    if invalid is None:
        assert updated.body == authored
        assert updated.title == "Specific fix"
        assert (await loop._open_pr(run, attempt, result)).body == authored
    else:
        assert "A brief final summary." in updated.body
        assert updated.body != authored
