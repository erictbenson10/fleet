"""WP-C5: the `release` automation (docs/AUTOMATIONS.md §5.5).

Two layers. The actions are unit-tested against a fake `Reconcile` and a
scripted HTTP transport — no Postgres, no network, no prod. The stage list is
tested through the real `Reconcile.advance` against the real store, because the
thing most worth proving is not that an action works but that the *workflow*
does what it says: that a red `validate.http` skips the expensive stages, that
the rollback stage only exists on a bad night, and that a rollback nobody armed
does not fire.
"""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from wp2_support import REPO, make_attempt, make_config, make_reconcile, seed_model, seed_route

from fleet.actions import ACTIONS, load_actions, resolve_action
from fleet.actions import release as rel
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State
from fleet.originators import load_originator
from fleet.originators.base import OriginateContext
from fleet.reconcile import HELD_LABEL, NEEDS_HUMAN_LABEL, PARKED_EVENT
from fleet.workflow import load_workflow

WORKFLOW = "workflows/release.yaml"


# ------------------------------------------------------------------- fakes


class FakeStore:
    """Just enough store for an action: events in, events out."""

    def __init__(self) -> None:
        self.events: list[Any] = []
        self._id = 0

    async def add_event(self, attempt_id: str | None, kind: Any, payload: dict[str, Any]) -> None:
        self._id += 1
        self.events.append(_Event(self._id, attempt_id, str(kind), dict(payload)))

    async def list_events(self, *, attempt_id: str | None = None, kind: Any = None, limit: int = 100) -> list[Any]:
        # Newest first, as the real store returns them.
        out = [e for e in self.events if (kind is None or e.kind == str(kind))]
        return list(reversed(out))[:limit]


class _Event:
    def __init__(self, id_: int, attempt_id: str | None, kind: str, payload: dict[str, Any]) -> None:
        self.id, self.attempt_id, self.kind, self.payload = id_, attempt_id, kind, payload


class FakeNotifier:
    def __init__(self) -> None:
        self.alerts: list[tuple[str, str | None]] = []

    async def alert(self, message: str, *, title: str | None = None, **kw: Any) -> bool:
        self.alerts.append((message, title))
        return True


class FakeAutomation:
    def __init__(self, workflow: str = "release", params: dict[str, Any] | None = None, enabled: bool = True) -> None:
        self.name, self.workflow, self.params, self.enabled = "release", workflow, params or {}, enabled


class FakeCfg:
    def __init__(self, automations: list[Any] | None = None) -> None:
        self.automations = automations or []


class FakeRun:
    id, repo, issue, workflow = "run-1", REPO, 42, "release"


class FakeAttempt:
    id, n = "att-1", 1


class FakeReconcile:
    def __init__(self, *, mode: str = "validate", workflows: dict[str, Any] | None = None) -> None:
        self.cfg = FakeCfg([FakeAutomation(params={"mode": mode})])
        self.store = FakeStore()
        self.gitea = FakeGitea()
        self.notifier = FakeNotifier()
        self.workflows = workflows or {}


def transport(routes: dict[str, Any]) -> httpx.MockTransport:
    """Scripted HTTP: URL substring -> (status, json) or a callable."""

    def handler(request: httpx.Request) -> httpx.Response:
        for needle, response in routes.items():
            if needle in str(request.url):
                if callable(response):
                    return response(request)
                status, payload = response
                return httpx.Response(status, json=payload)
        return httpx.Response(404, json={"error": f"unrouted {request.url}"})

    return httpx.MockTransport(handler)


@pytest.fixture
def http(monkeypatch: pytest.MonkeyPatch):
    """Point every client the release actions build at a scripted transport."""

    def install(routes: dict[str, Any]) -> None:
        t = transport(routes)
        monkeypatch.setattr(rel, "_client", lambda params, timeout=None: httpx.AsyncClient(transport=t, timeout=5))

    return install


HEALTHY = {
    "/api/health": (200, {"status": "ok"}),
    "/health/full": (200, {"status": "ok", "checks": {"postgres": "ok", "neo4j": "ok"}}),
    "/health": (200, {"status": "ok"}),
    "/token/": (200, {"access_token": "tok-123"}),
    "/chat": (200, {"message": "OK"}),
}


@pytest.fixture
def creds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(rel.CLIENT_ID_ENV, "fleet-release")
    monkeypatch.setenv(rel.CLIENT_SECRET_ENV, "s3cret")


# ------------------------------------------------------------------ registry


def test_every_release_stage_resolves_to_a_registered_action() -> None:
    """A `run:` name in the workflow that nobody wrote is a silent no-check."""
    load_actions()
    spec = load_workflow(WORKFLOW, make_cfg_stub())
    named = [s.run for s in spec.stages if s.run]
    assert named, "the release workflow declares no run: stages"
    assert [n for n in named if n not in ACTIONS] == []


def make_cfg_stub() -> Any:
    from fleet.config import Config

    return Config()


def test_registration_happens_on_demand_not_by_importing_the_module_by_hand() -> None:
    """`resolve_action` imports `ACTION_MODULES`; nothing else has to."""
    assert resolve_action("validate.http") is not None
    assert resolve_action("validate.nope") is None
    assert resolve_action(None) is None


# -------------------------------------------------------------- validate.http


def test_token_url_matches_deploy_test_sh() -> None:
    assert (
        rel.token_url("https://auth.example.internal/application/o/corner/")
        == "https://auth.example.internal/application/o/token/"
    )


@pytest.mark.parametrize(
    "reply,ok",
    [
        ({"message": "OK"}, True),
        ({"message": "ok."}, True),
        ({"message": "Something went wrong processing your query"}, False),
        ({"message": "The AI backend is currently unreachable"}, False),
        ({"message": "Sure! The owner is Acme LLC."}, False),
        ({"message": ""}, False),
    ],
)
def test_chat_reply_contract_matches_deploy_test_sh(reply: dict[str, str], ok: bool) -> None:
    """HTTP 200 is not evidence the LLM lane works (corner#1181)."""
    assert rel.chat_reply_ok(reply)[0] is ok


async def test_validate_http_passes_when_prod_is_healthy(http, creds) -> None:
    http(HEALTHY)
    r = FakeReconcile()
    ok, detail = await rel.validate_http(r, FakeRun(), FakeAttempt(), {})
    assert ok, detail
    evidence = [e for e in r.store.events if e.payload.get("type") == "validate.http"]
    assert len(evidence) == 1
    checks = {c["check"]: c["ok"] for c in evidence[0].payload["checks"]}
    assert checks == {
        "client-health": True,
        "mcp-health": True,
        "mcp-health-full": True,
        "oidc-token": True,
        "chat": True,
    }


async def test_validate_http_fails_on_a_5xx_and_says_which_endpoint(http, creds) -> None:
    http({**HEALTHY, "/health/full": (503, {"status": "degraded"})})
    r = FakeReconcile()
    ok, detail = await rel.validate_http(r, FakeRun(), FakeAttempt(), {})
    assert ok is False
    assert "mcp-health-full" in detail and "503" in detail
    assert r.store.events[-1].payload["ok"] is False


async def test_validate_http_fails_when_chat_returns_the_generic_fallback(http, creds) -> None:
    http({**HEALTHY, "/chat": (200, {"message": "The AI backend is currently unreachable"})})
    ok, detail = await rel.validate_http(FakeReconcile(), FakeRun(), FakeAttempt(), {})
    assert ok is False
    assert "LLM lane down" in detail


async def test_validate_http_fails_when_a_dependency_check_is_red(http, creds) -> None:
    http({**HEALTHY, "/health/full": (200, {"status": "ok", "checks": {"postgres": "ok", "neo4j": "error"}})})
    ok, detail = await rel.validate_http(FakeReconcile(), FakeRun(), FakeAttempt(), {})
    assert ok is False
    assert "neo4j=error" in detail


async def test_validate_http_without_credentials_is_unconfigured_not_a_prod_failure(
    http, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(rel.CLIENT_ID_ENV, raising=False)
    monkeypatch.delenv(rel.CLIENT_SECRET_ENV, raising=False)
    http(HEALTHY)
    ok, detail = await rel.validate_http(FakeReconcile(), FakeRun(), FakeAttempt(), {})
    assert ok is False
    assert detail.startswith(rel.UNCONFIGURED)
    assert rel.CLIENT_ID_ENV in detail and rel.CLIENT_SECRET_ENV in detail


async def test_token_mint_retries_then_reports_without_leaking_the_secret(http, creds) -> None:
    calls: list[int] = []

    def flaky(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(502, text="bad gateway s3cret-in-body")

    http({"/token/": flaky})
    bearer, why = await rel.mint_token({**rel.DEFAULTS, "token_attempts": 3, "token_retry_s": 0})
    assert bearer is None
    assert len(calls) == 3
    assert "s3cret" not in why


# --------------------------------------------------------------- validate.ui


async def test_validate_ui_skips_loudly_when_the_uitest_workflow_is_absent() -> None:
    r = FakeReconcile(workflows={"release": object()})
    ok, detail = await rel.validate_ui(r, FakeRun(), FakeAttempt(), {})
    assert ok is True
    assert "skipped" in detail and "C4" in detail
    assert r.store.events[-1].payload["skipped"] is True


async def test_validate_ui_can_be_turned_off_by_params() -> None:
    r = FakeReconcile(workflows={"uitest": object()})
    ok, detail = await rel.validate_ui(r, FakeRun(), FakeAttempt(), {"uitest_queue": False})
    assert ok is True
    assert "skipped by params" in detail


# ---------------------------------------------------------- validate.telemetry


async def test_validate_telemetry_without_loki_is_skipped_never_a_pass() -> None:
    r = FakeReconcile()
    ok, detail = await rel.validate_telemetry(r, FakeRun(), FakeAttempt(), {})
    assert ok is True
    assert r.store.events[-1].payload["skipped"] is True
    assert "skipped" in detail


async def test_validate_telemetry_fails_when_prod_5xxed(http) -> None:
    http({"/loki/api/v1/query": (200, {"data": {"result": [{"value": [0, "7"]}]}})})
    r = FakeReconcile()
    ok, detail = await rel.validate_telemetry(r, FakeRun(), FakeAttempt(), {"loki_url": "http://loki.test:3100"})
    assert ok is False
    assert "7 5xx" in detail
    assert r.store.events[-1].payload["count"] == 7


async def test_validate_telemetry_passes_on_zero(http) -> None:
    http({"/loki/api/v1/query": (200, {"data": {"result": []}})})
    ok, detail = await rel.validate_telemetry(
        FakeReconcile(), FakeRun(), FakeAttempt(), {"loki_url": "http://loki.test:3100"}
    )
    assert ok is True
    assert "no 5xx" in detail


async def test_validate_telemetry_degrades_to_skipped_when_loki_is_unreachable(http) -> None:
    http({"/loki/api/v1/query": (500, {"error": "down"})})
    r = FakeReconcile()
    ok, detail = await rel.validate_telemetry(r, FakeRun(), FakeAttempt(), {"loki_url": "http://loki.test:3100"})
    assert ok is True  # not a red release
    assert r.store.events[-1].payload["skipped"] is True
    assert "unreachable" in detail


async def test_telemetry_query_excludes_health_routes() -> None:
    seen: dict[str, str] = {}

    def capture(request: httpx.Request) -> httpx.Response:
        seen["query"] = dict(request.url.params)["query"]
        return httpx.Response(200, json={"data": {"result": []}})

    r = FakeReconcile()
    import fleet.actions.release as module

    t = transport({"/loki/api/v1/query": capture})
    original = module._client
    module._client = lambda params, timeout=None: httpx.AsyncClient(transport=t, timeout=5)
    try:
        await rel.validate_telemetry(r, FakeRun(), FakeAttempt(), {"loki_url": "http://loki.test:3100"})
    finally:
        module._client = original
    assert '!= "/health"' in seen["query"]
    assert "[30m]" in seen["query"]


# ------------------------------------------------------------ release.rollback


def test_armed_mode_reads_config_only() -> None:
    assert rel.armed_mode(FakeReconcile(mode="validate-rollback"), FakeRun()) == "validate-rollback"
    assert rel.armed_mode(FakeReconcile(mode="validate"), FakeRun()) == "validate"
    # An unknown or absent mode must never resolve to the one that touches prod.
    assert rel.armed_mode(FakeReconcile(mode="yolo"), FakeRun()) == "validate"
    r = FakeReconcile()
    r.cfg = FakeCfg([])
    assert rel.armed_mode(r, FakeRun()) == "validate"


def test_a_disabled_automation_does_not_arm_a_rollback() -> None:
    r = FakeReconcile()
    r.cfg = FakeCfg([FakeAutomation(params={"mode": "validate-rollback"}, enabled=False)])
    assert rel.armed_mode(r, FakeRun()) == "validate"


async def test_rollback_refuses_and_dispatches_nothing_under_mode_validate() -> None:
    r = FakeReconcile(mode="validate")
    ok, detail = await rel.release_rollback(r, FakeRun(), FakeAttempt(), {})
    assert ok is False
    assert "NOT armed" in detail
    assert r.gitea.dispatches == []  # the whole point
    assert r.notifier.alerts, "a refused rollback still has to be audible"


async def test_rollback_dispatches_the_documented_payload_and_revalidates(http, creds) -> None:
    http(HEALTHY)
    r = FakeReconcile(mode="validate-rollback")

    real_get = r.gitea.get_workflow_run

    async def completing(repo: str, run_id: int) -> dict[str, Any]:
        r.gitea.set_workflow_run(run_id, status="completed", conclusion="success")
        return await real_get(repo, run_id)

    r.gitea.get_workflow_run = completing  # type: ignore[method-assign]

    ok, detail = await rel.release_rollback(
        r, FakeRun(), FakeAttempt(), {"rollback_poll_s": 0, "reason": "prod chat is down"}
    )
    assert ok is True, detail
    assert len(r.gitea.dispatches) == 1
    dispatch = r.gitea.dispatches[0]
    assert dispatch["repo"] == "cornerstone/corner"
    assert dispatch["workflow_id"] == "rollback.yml"
    assert dispatch["ref"] == "master"
    # Empty sha = rollback.yml reads /opt/corner/.last-good-sha, which only
    # prod can see. Every input value is a string: the API is map[string]string.
    assert dispatch["inputs"] == {"sha": "", "reason": "prod chat is down"}
    assert all(isinstance(v, str) for v in dispatch["inputs"].values())
    assert "re-validation PASSED" in detail


async def test_rollback_reports_failure_when_the_dispatched_run_fails(http, creds) -> None:
    http(HEALTHY)
    r = FakeReconcile(mode="validate-rollback")

    async def failing(repo: str, run_id: int) -> dict[str, Any]:
        return {"id": run_id, "status": "completed", "conclusion": "failure"}

    r.gitea.get_workflow_run = failing  # type: ignore[method-assign]
    ok, detail = await rel.release_rollback(r, FakeRun(), FakeAttempt(), {"rollback_poll_s": 0})
    assert ok is False
    assert "finished failure" in detail
    assert any("PROD MAY STILL BE BROKEN" in m for m, _ in r.notifier.alerts)


async def test_rollback_that_leaves_prod_broken_is_not_reported_as_a_success(http, creds) -> None:
    """The rollback ran; prod is still red. That is a failure, loudly."""
    http({**HEALTHY, "/chat": (200, {"message": "Something went wrong processing your query"})})
    r = FakeReconcile(mode="validate-rollback")

    async def completing(repo: str, run_id: int) -> dict[str, Any]:
        return {"id": run_id, "status": "completed", "conclusion": "success"}

    r.gitea.get_workflow_run = completing  # type: ignore[method-assign]
    ok, detail = await rel.release_rollback(r, FakeRun(), FakeAttempt(), {"rollback_poll_s": 0})
    assert ok is False
    assert "re-validation FAILED" in detail


async def test_rollback_reports_a_dispatch_error_rather_than_claiming_one(creds) -> None:
    r = FakeReconcile(mode="validate-rollback")
    r.gitea.fail("dispatch_workflow", RuntimeError("gitea 502"))
    ok, detail = await rel.release_rollback(r, FakeRun(), FakeAttempt(), {})
    assert ok is False
    assert "could not dispatch" in detail


# ---------------------------------------------------------------- the reports


async def test_report_closes_the_issue_and_tables_the_evidence() -> None:
    r = FakeReconcile()
    r.gitea.seed_issue(REPO, 42, "Release check", labels=["fleet:release"])
    await r.store.add_event("att-1", EventKind.EVIDENCE, {"type": "validate.http", "ok": True, "detail": "all good"})
    await r.store.add_event(
        "att-1", EventKind.EVIDENCE, {"type": "validate.ui", "ok": True, "detail": "skipped", "skipped": True}
    )
    ok, detail = await rel.release_report(r, FakeRun(), FakeAttempt(), {})
    assert ok is True
    body = r.gitea.comments_for(REPO, 42)[-1].body
    assert "Prod validated" in body
    assert "`validate.http`" in body and "`validate.ui`" in body
    assert "skipped" in body
    assert (await r.gitea.get_issue(REPO, 42)).state == "closed"
    assert "1 passed, 1 skipped" in detail


async def test_escalate_labels_critical_alerts_and_leaves_the_issue_open() -> None:
    r = FakeReconcile()
    r.gitea.seed_issue(REPO, 42, "Release check", labels=["fleet:release"])
    await r.store.add_event(
        "att-1", EventKind.EVIDENCE, {"type": "validate.http", "ok": False, "detail": "chat: HTTP 502"}
    )
    ok, detail = await rel.release_escalate(r, FakeRun(), FakeAttempt(), {})
    assert ok is False
    assert detail == "chat: HTTP 502"
    assert rel.CRITICAL_LABEL in r.gitea.labels_for(REPO, 42)
    assert (await r.gitea.get_issue(REPO, 42)).state == "open"
    assert any("validation FAILED" in m for m, _ in r.notifier.alerts)


async def test_escalate_propagates_an_unconfigured_cause_so_it_parks_needs_human() -> None:
    r = FakeReconcile()
    r.gitea.seed_issue(REPO, 42, "Release check")
    await r.store.add_event(
        "att-1",
        EventKind.EVIDENCE,
        {"type": "validate.http", "ok": False, "detail": f"{rel.UNCONFIGURED}set RELEASE_OIDC_CLIENT_ID"},
    )
    _, detail = await rel.release_escalate(r, FakeRun(), FakeAttempt(), {})
    assert detail.startswith(rel.UNCONFIGURED)


def test_result_table_escapes_pipes_and_newlines() -> None:
    table = rel.result_table([{"type": "validate.http", "ok": False, "detail": "a|b\nc"}])
    assert "a\\|b c" in table
    assert len(table.splitlines()) == 3


# ------------------------------------------------------------------ originator


async def test_originator_key_is_one_per_day_and_the_title_carries_the_sha() -> None:
    gitea = FakeGitea()
    gitea.seed_head_sha(REPO, "master", "abcdef1234567890")
    proposals = await _produce(gitea, params={"mode": "validate-rollback"})
    assert len(proposals) == 1
    p = proposals[0]
    assert p.key == "release:2026-09-05"
    assert p.title == "Release check 2026-09-05 — prod abcdef1"
    assert p.labels == ["fleet:release"]
    assert p.repo == REPO
    assert p.on_duplicate == "bump"
    assert "`abcdef1234567890`" in p.body
    assert "validate-rollback" in p.body


async def test_originator_files_anyway_when_gitea_cannot_say_what_is_deployed() -> None:
    gitea = FakeGitea()
    gitea.fail("head_sha", RuntimeError("gitea 500"))
    proposals = await _produce(gitea)
    assert proposals[0].title.endswith("prod unknown")
    assert proposals[0].key == "release:2026-09-05"


async def _produce(gitea: Any, params: dict[str, Any] | None = None) -> list[Any]:
    import logging
    from datetime import UTC, datetime

    from fleet.config import AutomationConfig, Config

    automation = AutomationConfig(
        name="release",
        originator="release",
        cron="30 2 * * *",
        repo=REPO,
        workflow="release",
        params=params or {},
    )
    ctx = OriginateContext(
        automation=automation,
        cfg=Config(),
        store=FakeStore(),
        gitea=gitea,
        now=datetime(2026, 9, 5, 2, 30, tzinfo=UTC),
        since=None,
        log=logging.getLogger("test"),
    )
    return await load_originator("release").produce(ctx)


# ------------------------------------------------------- the stage list itself


def test_workflow_declares_the_stages_in_the_documented_order() -> None:
    spec = load_workflow(WORKFLOW, make_cfg_stub())
    assert spec.name == "release"
    assert spec.trigger.labels == ["fleet:release"]
    assert [(s.id, s.when) for s in spec.stages] == [
        ("triage", None),
        ("validate.http", None),
        ("validate.ui", "all_ok"),
        ("validate.telemetry", "all_ok"),
        ("release.rollback", "previous_failed"),
        ("report", "all_ok"),
        ("escalate", "previous_failed"),
    ]
    assert spec.has_stage_when("previous_failed", after="validate.http") is True
    assert spec.has_stage_when("previous_failed", after="report") is True
    assert spec.has_stage_when("previous_failed", after="escalate") is False


def test_an_unknown_when_value_fails_the_workflow_load(tmp_path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text(json.dumps({"name": "bad", "stages": [{"id": "x", "run": "y", "when": "sometimes"}]}))
    with pytest.raises(Exception, match="when"):
        load_workflow(path, make_cfg_stub())


@pytest.fixture
async def release_world(store, tmp_path, monkeypatch: pytest.MonkeyPatch):
    """A real `Reconcile` driving the real `workflows/release.yaml`."""
    from pathlib import Path

    monkeypatch.setenv(rel.CLIENT_ID_ENV, "fleet-release")
    monkeypatch.setenv(rel.CLIENT_SECRET_ENV, "s3cret")
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Release check 2026-09-05", labels=["fleet:release"])
    loop = make_reconcile(store, cfg, gitea, tmp_path, workflows_dir=Path("workflows"))
    await seed_route(store, workflow="release", labels_seen=["fleet:release"])
    run, attempt = await make_attempt(store, state=State.RUNNING)
    await store.update_run_workflow(run.id, "release") if hasattr(store, "update_run_workflow") else None
    run.workflow = "release"
    return {"loop": loop, "run": run, "attempt": attempt, "gitea": gitea, "store": store, "cfg": cfg}


def _arm(world: dict[str, Any], mode: str) -> None:
    from fleet.config import AutomationConfig

    world["cfg"].automations = [
        AutomationConfig(
            name="release",
            originator="release",
            cron="30 2 * * *",
            repo=REPO,
            workflow="release",
            params={"mode": mode},
        )
    ]


async def test_a_clean_night_runs_report_and_never_the_rollback(release_world, http) -> None:
    http(HEALTHY)
    loop, run, attempt = release_world["loop"], release_world["run"], release_world["attempt"]
    # This contract covers an explicitly selected HTTP/telemetry-only check.
    # The original fixture predated the installed uitest workflow.
    loop.workflows["release"].stage("validate.ui").params["uitest_queue"] = False
    await loop.advance(run, attempt, after="triage")

    kinds = [
        e.payload.get("type")
        for e in await release_world["store"].list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=50)
    ]
    assert "validate.http" in kinds
    assert "validate.ui" in kinds
    assert "validate.telemetry" in kinds
    assert "release.report" in kinds
    assert "release.rollback" not in kinds
    assert "release.escalate" not in kinds
    assert release_world["gitea"].dispatches == []
    assert (await release_world["gitea"].get_issue(REPO, 1)).state == "closed"


async def test_a_red_http_check_skips_the_expensive_stages_and_escalates(release_world, http) -> None:
    http({**HEALTHY, "/health": (503, {"status": "down"})})
    _arm(release_world, "validate")  # NOT armed for rollback
    loop, run, attempt = release_world["loop"], release_world["run"], release_world["attempt"]
    await loop.advance(run, attempt, after="triage")

    events = await release_world["store"].list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=50)
    kinds = [e.payload.get("type") for e in events]
    # The UI suite and the Loki query cost time and a pod; a prod whose /health
    # is already red does not get either.
    assert "validate.ui" not in kinds
    assert "validate.telemetry" not in kinds
    # The rollback stage ran and refused, because nobody armed it.
    assert "release.rollback" in kinds
    assert release_world["gitea"].dispatches == []
    assert "release.escalate" in kinds
    assert "release.report" not in kinds

    issue = await release_world["gitea"].get_issue(REPO, 1)
    assert issue.state == "open"
    assert rel.CRITICAL_LABEL in release_world["gitea"].labels_for(REPO, 1)
    parked = [
        e for e in await release_world["store"].list_events(attempt_id=attempt.id, limit=100) if e.kind == PARKED_EVENT
    ]
    assert parked and parked[0].payload["label"] == HELD_LABEL


async def test_an_armed_red_night_dispatches_the_rollback(release_world, http) -> None:
    http({**HEALTHY, "/health": (503, {"status": "down"})})
    _arm(release_world, "validate-rollback")
    gitea = release_world["gitea"]

    async def completing(repo: str, run_id: int) -> dict[str, Any]:
        return {"id": run_id, "status": "completed", "conclusion": "success"}

    gitea.get_workflow_run = completing  # type: ignore[method-assign]
    loop, run, attempt = release_world["loop"], release_world["run"], release_world["attempt"]
    await loop.advance(run, attempt, after="triage")

    assert len(gitea.dispatches) == 1
    assert gitea.dispatches[0]["workflow_id"] == "rollback.yml"
    # The rollback ran but prod is still red (the transport never heals), so
    # the issue stays open no matter what the rollback job said.
    assert (await gitea.get_issue(REPO, 1)).state == "open"


async def test_missing_credentials_park_the_run_needs_human(release_world, http, monkeypatch) -> None:
    monkeypatch.delenv(rel.CLIENT_ID_ENV, raising=False)
    monkeypatch.delenv(rel.CLIENT_SECRET_ENV, raising=False)
    http(HEALTHY)
    loop, run, attempt = release_world["loop"], release_world["run"], release_world["attempt"]
    await loop.advance(run, attempt, after="triage")

    parked = [
        e for e in await release_world["store"].list_events(attempt_id=attempt.id, limit=100) if e.kind == PARKED_EVENT
    ]
    assert parked, "an unconfigured release check must park, not pass"
    assert parked[0].payload["label"] == NEEDS_HUMAN_LABEL
    assert rel.UNCONFIGURED.strip(": ") in parked[0].payload["reason"]


async def test_release_never_rolls_back_for_missing_ui_handoff(release_world, http):
    http(HEALTHY)
    _arm(release_world, "validate-rollback")
    loop, run, attempt = release_world["loop"], release_world["run"], release_world["attempt"]
    await loop.advance(run, attempt, after="triage")
    current = await release_world["store"].get_attempt(attempt.id)
    assert current.state == State.PARKED
    assert "awaited UI-audit handoff" in current.reason
    assert release_world["gitea"].dispatches == []
    assert (await release_world["gitea"].get_issue(REPO, 1)).state == "open"


async def test_release_never_rolls_back_for_missing_probe_credentials(release_world, http, monkeypatch):
    http(HEALTHY)
    _arm(release_world, "validate-rollback")
    monkeypatch.delenv(rel.CLIENT_SECRET_ENV, raising=False)
    loop, run, attempt = release_world["loop"], release_world["run"], release_world["attempt"]
    await loop.advance(run, attempt, after="triage")
    current = await release_world["store"].get_attempt(attempt.id)
    assert current.state == State.PARKED
    assert "unconfigured" in current.reason
    assert release_world["gitea"].dispatches == []
