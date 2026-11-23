"""Report-shaped workflows and the `run:` action registry (docs/AUTOMATIONS.md §3, §5.5).

A `recap`/`uitest`/`triage`/`release` run produces no code. Everything here is
about the loop and the sentinel agreeing on that: success is the report, not the
diff, and "no changes produced" must never be what a recap is parked for.

The `recap.yaml` written here is a *fixture*, not the shipped workflow — the
real one belongs to WP-C3.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from wp2_support import REPO, make_config, make_origin, make_reconcile, seed_model

from fleet.actions import ACTIONS, register, resolve_action
from fleet.gitea import FakeGitea
from fleet.harness.base import HarnessResult
from fleet.harness.fake import FakeHarness
from fleet.model import EventKind, FailureClass, Outcome, State
from fleet.sentinel import NO_REPORT_REASON, REPORT_EVIDENCE

REPORT_WORKFLOW: dict[str, Any] = {
    "name": "recap",
    "trigger": {"labels": ["fleet:recap"]},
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


def write_workflow(tmp_path: Path, spec: dict[str, Any] | None = None) -> str:
    directory = tmp_path / "workflows"
    directory.mkdir(exist_ok=True)
    (directory / "recap.yaml").write_text(yaml.safe_dump(spec or REPORT_WORKFLOW), encoding="utf-8")
    return str(directory)


def report_config(tmp_path: Path, **overrides: Any):
    cfg = make_config(
        tmp_path,
        timezone="America/Denver",
        labels={"trigger": ["bug"], "skip": [], "risk": []},
        automations=[
            {"name": "recap", "originator": "recorder", "repo": REPO, "cron": "0 7 * * *", "workflow": "recap"}
        ],
        **overrides,
    )
    classes = dict(cfg.change_classes)
    classes["report"] = type(classes["code-shaped"])(evidence=[REPORT_EVIDENCE])
    return cfg.model_copy(update={"change_classes": classes})


class ReportingHarness(FakeHarness):
    """A pod that posts a comment on its own issue and stops — no commits, ever.

    It writes the `tool.call` event fleet-mcp would have written, because that
    event *is* the evidence the sentinel reads: `gitea.comment` is scoped to the
    attempt's own issue by the tool layer, so seeing the call is seeing the
    comment land in the right place.
    """

    def __init__(self, store: Any, *, tool: str = "gitea.comment", ok: bool = True, post: bool = True) -> None:
        super().__init__([("exit", "done", "posted the recap")])
        self._store = store
        self._tool = tool
        self._ok = ok
        self._post = post

    async def run(self, **kwargs: Any) -> HarnessResult:
        if self._post:
            await self._store.add_event(
                self.hooks.attempt_id, EventKind.TOOL_CALL, {"tool": self._tool, "ok": self._ok}
            )
        return await super().run(**kwargs)


async def drive_recap(store, tmp_path, gitea: FakeGitea, harness_factory: Any, **cfg_kw: Any):
    make_origin(tmp_path)
    await seed_model(store)
    cfg = report_config(tmp_path, **cfg_kw)
    loop = make_reconcile(
        store, cfg, gitea, tmp_path, harness_factory=harness_factory, workflows_dir=write_workflow(tmp_path)
    )
    await loop.tick()
    await loop.wait_idle()
    return loop


# ----------------------------------------------------------------------- §3


async def test_a_posted_report_is_success_not_no_changes_produced(store, tmp_path) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 11, "Fleet recap 2026-09-05", body="the facts", labels=["fleet:recap"])

    await drive_recap(store, tmp_path, gitea, lambda a: ReportingHarness(store))

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1]
    assert attempts[0].state is State.DONE
    assert attempts[0].outcome is Outcome.DONE
    assert attempts[0].failure_class is None
    evidence = await store.list_events(attempt_id=attempts[0].id, kind=EventKind.EVIDENCE, limit=10)
    assert [e.payload.get("type") for e in evidence] == [REPORT_EVIDENCE]


async def test_a_filed_issue_counts_as_a_report_too(store, tmp_path) -> None:
    """`uitest` reports by filing issues; `gitea.issue.create` is the same evidence."""
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 12, "UI test run", body="the suite", labels=["fleet:recap"])

    await drive_recap(store, tmp_path, gitea, lambda a: ReportingHarness(store, tool="gitea.issue.create"))

    attempts = await store.list_attempts()
    assert attempts[0].state is State.DONE


async def test_a_report_run_pins_the_report_change_class_and_its_evidence(store, tmp_path) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 13, "Fleet recap", body="", labels=["fleet:recap"])

    await drive_recap(store, tmp_path, gitea, lambda a: ReportingHarness(store))

    route = await store.get_route(REPO, 13)
    assert route.workflow == "recap"
    assert route.change_class == "report"
    assert route.required_evidence == [REPORT_EVIDENCE]


async def test_a_report_run_ends_at_close_and_never_claims_a_merge(store, tmp_path) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 14, "Fleet recap", body="", labels=["fleet:recap"])

    await drive_recap(store, tmp_path, gitea, lambda a: ReportingHarness(store))

    assert gitea.prs.get(REPO) in (None, [])
    issue = await gitea.get_issue(REPO, 14)
    assert issue.state == "closed"
    outcome = [c.body for c in gitea.comments_for(REPO, 14) if "fleet:outcome" in c.body]
    assert outcome and "Reported by the `recap` workflow" in outcome[0]
    assert "merged" not in outcome[0]


async def test_a_report_pod_that_posted_nothing_fails_with_a_report_specific_reason(store, tmp_path) -> None:
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 15, "Fleet recap", body="", labels=["fleet:recap"])

    await drive_recap(store, tmp_path, gitea, lambda a: ReportingHarness(store, post=False))

    attempts = await store.list_attempts()
    assert attempts[0].failure_class is FailureClass.TASK
    assert NO_REPORT_REASON in (attempts[0].reason or "")
    assert "no changes produced" not in (attempts[0].reason or "")


async def test_verify_gates_do_not_ask_a_report_for_commits(store, tmp_path) -> None:
    from fleet.sentinel import SentinelResult

    make_origin(tmp_path)
    cfg = report_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=write_workflow(tmp_path))
    run = await store.create_run(REPO, 20, "recap", title="Fleet recap")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    result = SentinelResult(attempt_id=attempt.id, outcome=Outcome.DONE, commits=0, evidence=[REPORT_EVIDENCE])

    ok, why = await loop.verify_gates(attempt, result, None, deliverable="report")
    assert (ok, why) == (True, "")

    ok, why = await loop.verify_gates(attempt, result, None)
    assert ok is False
    assert why == "no commits on the branch"


# ------------------------------------------------------------ ACTIONS (§5.5)


def test_staging_smoke_is_registered_as_an_action() -> None:
    assert resolve_action("staging_smoke") is not None
    assert resolve_action("nothing_registered") is None
    assert resolve_action(None) is None


def test_registering_two_actions_under_one_name_is_refused() -> None:
    @register("test_action_clash")
    async def first(reconcile, run, attempt, params):  # noqa: ANN001, ANN202
        return True, "ok"

    try:
        with pytest.raises(ValueError, match="already registered"):

            @register("test_action_clash")
            async def second(reconcile, run, attempt, params):  # noqa: ANN001, ANN202
                return True, "ok"

    finally:
        ACTIONS.pop("test_action_clash", None)


async def test_a_run_stage_resolves_through_actions_and_records_evidence(store, tmp_path) -> None:
    """A stage the loop has no named handler for, but which declares `run:`."""
    seen: list[dict[str, Any]] = []

    @register("test_validate_http")
    async def validate(reconcile, run, attempt, params):  # noqa: ANN001, ANN202
        seen.append(dict(params))
        return True, "client /health 200"

    try:
        spec = {
            "name": "release",
            "trigger": {"labels": ["fleet:release"]},
            "stages": [
                {"id": "validate.http", "run": "test_validate_http", "params": {"url": "https://app.test/health"}},
                {"id": "close", "by": "author"},
            ],
        }
        directory = tmp_path / "workflows"
        directory.mkdir()
        (directory / "release.yaml").write_text(yaml.safe_dump(spec), encoding="utf-8")

        make_origin(tmp_path)
        gitea = FakeGitea()
        gitea.seed_issue(REPO, 30, "Release validation", body="", labels=["fleet:release"])
        cfg = make_config(tmp_path, labels={"trigger": ["fleet:release"], "skip": [], "risk": []})
        loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(directory))
        run = await store.create_run(REPO, 30, "release", title="Release validation")
        attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")

        await loop.advance(run, attempt, after="triage")

        assert seen == [{"url": "https://app.test/health"}]
        evidence = await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=10)
        assert evidence[0].payload["type"] == "validate.http"
        assert evidence[0].payload["ok"] is True
        assert (await gitea.get_issue(REPO, 30)).state == "closed"
    finally:
        ACTIONS.pop("test_validate_http", None)


async def test_a_failing_run_stage_parks_the_run_and_stops_the_walk(store, tmp_path) -> None:
    @register("test_validate_fails")
    async def validate(reconcile, run, attempt, params):  # noqa: ANN001, ANN202
        return False, "5xx on /health"

    try:
        spec = {
            "name": "release",
            "trigger": {"labels": ["fleet:release"]},
            "stages": [{"id": "validate.http", "run": "test_validate_fails"}, {"id": "close", "by": "author"}],
        }
        directory = tmp_path / "workflows"
        directory.mkdir()
        (directory / "release.yaml").write_text(yaml.safe_dump(spec), encoding="utf-8")

        make_origin(tmp_path)
        gitea = FakeGitea()
        gitea.seed_issue(REPO, 31, "Release validation", body="", labels=["fleet:release"])
        cfg = make_config(tmp_path, labels={"trigger": ["fleet:release"], "skip": [], "risk": []})
        loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(directory))
        run = await store.create_run(REPO, 31, "release", title="Release validation")
        attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")

        await loop.advance(run, attempt, after="triage")

        refreshed = await store.get_attempt(attempt.id)
        assert refreshed.state is State.PARKED
        assert "validate.http failed" in (refreshed.reason or "")
        assert (await gitea.get_issue(REPO, 31)).state == "open"
    finally:
        ACTIONS.pop("test_validate_fails", None)


async def test_an_action_that_raises_is_a_failure_not_a_crash(store, tmp_path) -> None:
    @register("test_validate_raises")
    async def validate(reconcile, run, attempt, params):  # noqa: ANN001, ANN202
        raise RuntimeError("dns is down")

    try:
        spec = {
            "name": "release",
            "trigger": {"labels": ["fleet:release"]},
            "stages": [{"id": "validate.http", "run": "test_validate_raises"}],
        }
        directory = tmp_path / "workflows"
        directory.mkdir()
        (directory / "release.yaml").write_text(yaml.safe_dump(spec), encoding="utf-8")

        make_origin(tmp_path)
        gitea = FakeGitea()
        gitea.seed_issue(REPO, 32, "Release validation", body="", labels=["fleet:release"])
        cfg = make_config(tmp_path, labels={"trigger": ["fleet:release"], "skip": [], "risk": []})
        loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=str(directory))
        run = await store.create_run(REPO, 32, "release", title="Release validation")
        attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")

        await loop.advance(run, attempt, after="triage")

        evidence = await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=10)
        assert evidence[0].payload["ok"] is False
        assert "dns is down" in evidence[0].payload["detail"]
    finally:
        ACTIONS.pop("test_validate_raises", None)
