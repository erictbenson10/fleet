"""Automations core: schedule, originate, dedup, report deliverables (docs/AUTOMATIONS.md §1-§3).

Everything runs against a real Postgres and `FakeGitea`; the originators here
are test doubles registered in the real registry, because the interface other
work packages code against is exactly what has to be exercised.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import yaml
from wp2_support import REPO, make_config, make_origin, make_reconcile

from fleet.config import AutomationConfig, Config
from fleet.gitea import FakeGitea, GiteaError
from fleet.mcp_tools.context import ToolError
from fleet.mcp_tools.ledger_ops import QUERY_NAMES, ledger_query
from fleet.model import EventKind
from fleet.originators import REGISTRY, OriginateContext, Originator, Proposal, load_originator, register
from fleet.reconcile import AUTOMATION_ENABLED_KEY, ORIGIN_MARKER
from fleet.schedule import due_now, next_fire

DENVER = ZoneInfo("America/Denver")


# ------------------------------------------------------------------ test doubles


class _Recorder:
    """An originator whose proposals a test hands it. Registered on demand."""

    name = "recorder"

    def __init__(self, proposals: list[Proposal] | None = None, raises: BaseException | None = None) -> None:
        self.proposals = proposals or []
        self.raises = raises
        self.calls: list[OriginateContext] = []

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        self.calls.append(ctx)
        if self.raises is not None:
            raise self.raises
        return list(self.proposals)


def install(monkeypatch: pytest.MonkeyPatch, name: str, originator: Any) -> None:
    """Register `originator` under `name` for the duration of one test."""

    class _Wrapper:
        def __init__(self) -> None:
            pass

        async def produce(self, ctx: OriginateContext) -> list[Proposal]:
            return await originator.produce(ctx)

    _Wrapper.name = name
    monkeypatch.setitem(REGISTRY, name, _Wrapper)


def automations_config(tmp_path, pg_url: str = "", **automation: Any) -> Config:
    entry = {"name": "auto", "originator": "recorder", "repo": REPO, **automation}
    return make_config(tmp_path, pg_url, automations=[entry], timezone="America/Denver")


def proposal(**kw: Any) -> Proposal:
    base: dict[str, Any] = {"title": "something broke", "body": "the body", "labels": ["bug"], "key": "k1"}
    base.update(kw)
    return Proposal(**base)


# ------------------------------------------------------------------------ §2.4


def test_the_registry_is_the_interface_other_packages_code_against() -> None:
    """`@register` puts a class in `REGISTRY`; `load_originator` returns an instance."""

    @register("test_registry_probe")
    class Probe:
        async def produce(self, ctx: OriginateContext) -> list[Proposal]:
            return []

    try:
        assert REGISTRY["test_registry_probe"] is Probe
        assert Probe.name == "test_registry_probe"
        instance = load_originator("test_registry_probe")
        assert isinstance(instance, Probe)
        assert isinstance(instance, Originator)
    finally:
        REGISTRY.pop("test_registry_probe", None)


def test_registering_two_classes_under_one_name_is_refused() -> None:
    @register("test_registry_clash")
    class First:
        async def produce(self, ctx: OriginateContext) -> list[Proposal]:
            return []

    try:
        with pytest.raises(ValueError, match="already registered"):

            @register("test_registry_clash")
            class Second:
                async def produce(self, ctx: OriginateContext) -> list[Proposal]:
                    return []

    finally:
        REGISTRY.pop("test_registry_clash", None)


def test_load_originator_names_the_module_it_could_not_import() -> None:
    with pytest.raises(LookupError, match="no originator named 'nope_not_a_module'"):
        load_originator("nope_not_a_module")


# ------------------------------------------------------------------------ §2.1


def test_an_automation_needs_exactly_one_of_cron_and_poll_s() -> None:
    with pytest.raises(ValueError, match="exactly one of cron / poll_s"):
        AutomationConfig(name="a", originator="x", repo=REPO)
    with pytest.raises(ValueError, match="exactly one of cron / poll_s"):
        AutomationConfig(name="a", originator="x", repo=REPO, cron="0 7 * * *", poll_s=60)
    assert AutomationConfig(name="a", originator="x", repo=REPO, cron="0 7 * * *").kind == "cron"
    assert AutomationConfig(name="a", originator="x", repos=[REPO], poll_s=60).kind == "poll"


def test_an_unknown_timezone_fails_the_config_load() -> None:
    with pytest.raises(ValueError, match="not a zone this host knows"):
        Config.model_validate({"timezone": "Mars/Olympus"})


# ------------------------------------------------------------------------ §2.5


def test_cron_is_evaluated_in_the_configured_zone_across_a_dst_boundary() -> None:
    """`0 7 * * *` is seven in the morning in Denver on both sides of a transition.

    Compared as **UTC instants**, because two aware datetimes sharing one
    `tzinfo` object subtract naively in Python and would hide exactly the bug
    this test is for. Real elapsed time between consecutive 07:00 firings is 23
    hours across the March transition and 25 across November's; a crontab
    evaluated in UTC would say 24 both times and then fire an hour off for half
    the year.
    """

    def at(y: int, m: int, d: int) -> datetime:
        return next_fire("0 7 * * *", datetime(y, m, d, 6, 0, tzinfo=DENVER), DENVER).astimezone(UTC)

    spring_before, spring_after = at(2026, 3, 7), at(2026, 3, 8)
    assert spring_after - spring_before == timedelta(hours=23)

    autumn_before, autumn_after = at(2026, 10, 31), at(2026, 11, 1)
    assert autumn_after - autumn_before == timedelta(hours=25)

    # And the wall clock never moves: 07:00 in Denver, every one of them.
    for moment in (spring_before, spring_after, autumn_before, autumn_after):
        assert moment.astimezone(DENVER).hour == 7


def test_a_cron_automation_does_not_fire_on_boot() -> None:
    now = datetime(2026, 3, 7, 8, 0, tzinfo=DENVER)
    fire, upcoming = due_now(
        now=now, cron="0 7 * * *", poll_s=None, last_fired_at=None, next_fire_at=None, tz=DENVER
    )
    assert fire is False
    assert upcoming == datetime(2026, 3, 8, 7, 0, tzinfo=DENVER)


def test_fire_on_start_opts_back_in() -> None:
    now = datetime(2026, 3, 7, 8, 0, tzinfo=DENVER)
    fire, _ = due_now(
        now=now,
        cron="0 7 * * *",
        poll_s=None,
        last_fired_at=None,
        next_fire_at=None,
        tz=DENVER,
        fire_on_start=True,
    )
    assert fire is True


def test_a_missed_cron_window_fires_once_not_once_per_missed_occurrence() -> None:
    """A daemon down for a day files one recap, not twenty-four."""
    now = datetime(2026, 3, 10, 12, 0, tzinfo=DENVER)
    fire, upcoming = due_now(
        now=now,
        cron="0 7 * * *",
        poll_s=None,
        last_fired_at=datetime(2026, 3, 7, 7, 0, tzinfo=DENVER),
        next_fire_at=datetime(2026, 3, 8, 7, 0, tzinfo=DENVER),
        tz=DENVER,
    )
    assert fire is True
    assert upcoming == datetime(2026, 3, 11, 7, 0, tzinfo=DENVER)


def test_poll_fires_immediately_then_every_poll_s() -> None:
    now = datetime(2026, 3, 7, 8, 0, tzinfo=DENVER)
    fire, _ = due_now(now=now, cron=None, poll_s=120, last_fired_at=None, next_fire_at=None, tz=DENVER)
    assert fire is True
    fire, upcoming = due_now(
        now=now, cron=None, poll_s=120, last_fired_at=now - timedelta(seconds=60), next_fire_at=None, tz=DENVER
    )
    assert fire is False
    assert upcoming == now + timedelta(seconds=60)
    fire, _ = due_now(
        now=now, cron=None, poll_s=120, last_fired_at=now - timedelta(seconds=121), next_fire_at=None, tz=DENVER
    )
    assert fire is True


# ------------------------------------------------------- the loop step, end to end


async def test_a_poll_automation_files_its_proposals_and_records_the_origin(
    store, tmp_path, monkeypatch
) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([proposal(title="CI: build failed", key="fp-1")]))
    cfg = automations_config(tmp_path, poll_s=60)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    fired = await loop.originate()

    assert fired == 1
    issues = await gitea.list_issues(REPO)
    assert [i.title for i in issues] == ["CI: build failed"]
    assert "bug" in issues[0].labels
    assert ORIGIN_MARKER.format(originator="recorder", key="fp-1") in issues[0].body
    origin = await store.get_origin("recorder", "fp-1")
    assert (origin.repo, origin.issue, origin.seen_count) == (REPO, issues[0].number, 1)
    schedule = await store.get_schedule("auto")
    assert schedule.fired_count == 1
    assert schedule.last_status == "ok"
    assert schedule.last_fired_at is not None


async def test_a_second_firing_dedups_and_bumps_instead_of_filing_again(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([proposal(key="fp-1")]))
    cfg = automations_config(tmp_path, poll_s=1)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    await loop.fire_automation("auto")
    await loop.fire_automation("auto")

    assert len(await gitea.list_issues(REPO)) == 1
    assert (await store.get_origin("recorder", "fp-1")).seen_count == 2


async def test_on_duplicate_comment_posts_once_per_firing(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(
        monkeypatch,
        "recorder",
        _Recorder([proposal(key="fp-1", on_duplicate="comment", comment="failed again: <url>")]),
    )
    cfg = automations_config(tmp_path, poll_s=1)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    first = await loop.fire_automation("auto")
    number = first["issues"][0]["issue"]
    assert gitea.comments_for(REPO, number) == []

    await loop.fire_automation("auto")
    comments = gitea.comments_for(REPO, number)
    assert len(comments) == 1
    assert "failed again" in comments[0].body

    await loop.fire_automation("auto")
    assert len(gitea.comments_for(REPO, number)) == 2


async def test_on_duplicate_ignore_says_nothing_at_all(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([proposal(key="fp-1", on_duplicate="ignore", comment="hi")]))
    cfg = automations_config(tmp_path, poll_s=1)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    first = await loop.fire_automation("auto")
    number = first["issues"][0]["issue"]
    result = await loop.fire_automation("auto")

    assert result["deduped"] == 1
    assert gitea.comments_for(REPO, number) == []
    assert (await store.get_origin("recorder", "fp-1")).seen_count == 1


async def test_a_firing_is_capped_at_max_proposals(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([proposal(title=f"t{i}", key=f"k{i}") for i in range(50)]))
    cfg = automations_config(tmp_path, poll_s=1)
    cfg = cfg.model_copy(update={"originate": cfg.originate.model_copy(update={"max_proposals": 3})})
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    result = await loop.fire_automation("auto")

    assert result["proposed"] == 50
    assert result["filed"] == 3
    assert len(await gitea.list_issues(REPO)) == 3
    assert any("capped at 3 of 50" in e for e in result["errors"])


async def test_one_originator_raising_does_not_stop_the_others_or_the_tick(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "boom", _Recorder(raises=RuntimeError("loki is down")))
    install(monkeypatch, "recorder", _Recorder([proposal(title="filed anyway", key="ok-1")]))
    cfg = make_config(
        tmp_path,
        timezone="America/Denver",
        automations=[
            {"name": "bad", "originator": "boom", "repo": REPO, "poll_s": 1},
            {"name": "good", "originator": "recorder", "repo": REPO, "poll_s": 1},
        ],
    )
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    report = await loop.tick()

    assert report.originated == 2
    assert [i.title for i in await gitea.list_issues(REPO)] == ["filed anyway"]
    bad = await store.get_schedule("bad")
    assert bad.last_status == "error"
    assert "loki is down" in bad.last_detail
    assert (await store.get_schedule("good")).last_status == "ok"


async def test_a_disabled_automation_never_fires(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    recorder = _Recorder([proposal()])
    install(monkeypatch, "recorder", recorder)
    cfg = automations_config(tmp_path, poll_s=1, enabled=False)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    assert await loop.originate() == 0
    assert recorder.calls == []


async def test_the_kv_override_disables_an_enabled_automation(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([proposal()]))
    cfg = automations_config(tmp_path, poll_s=1)
    gitea = FakeGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    await store.kv_set(AUTOMATION_ENABLED_KEY.format(name="auto"), False)
    assert await loop.originate() == 0
    assert await gitea.list_issues(REPO) == []

    await store.kv_set(AUTOMATION_ENABLED_KEY.format(name="auto"), True)
    assert await loop.originate() == 1


async def test_the_originator_is_handed_since_and_params(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    recorder = _Recorder([])
    install(monkeypatch, "recorder", recorder)
    cfg = automations_config(tmp_path, poll_s=1, params={"window": "2h"}, workflow="recap")
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    await loop.fire_automation("auto")
    await loop.fire_automation("auto")

    assert recorder.calls[0].since is None
    assert recorder.calls[1].since is not None
    assert recorder.calls[0].params == {"window": "2h"}
    assert recorder.calls[0].repo == REPO
    assert recorder.calls[0].now.tzinfo is not None


async def test_originate_emits_both_events(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([proposal()]))
    cfg = automations_config(tmp_path, poll_s=1)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    await loop.originate()

    kinds = {e.kind for e in await store.list_events(limit=50)}
    assert EventKind.ORIGINATE in kinds
    assert EventKind.SCHEDULE in kinds


async def test_an_issue_whose_labels_cannot_be_created_is_still_filed(store, tmp_path, monkeypatch) -> None:
    """Losing the issue is worse than losing the labels; the log says which happened."""
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([proposal(labels=["bug", "ci-failure"])]))
    cfg = automations_config(tmp_path, poll_s=1)

    class _PickyGitea(FakeGitea):
        async def create_issue(self, repo, *, title, body, labels=()):  # noqa: ANN001, ANN003
            if labels:
                raise GiteaError(404, f"unknown label(s) in {repo}")
            return await super().create_issue(repo, title=title, body=body, labels=[])

    gitea = _PickyGitea()
    loop = make_reconcile(store, cfg, gitea, tmp_path)

    result = await loop.fire_automation("auto")

    assert result["filed"] == 1
    assert (await gitea.list_issues(REPO))[0].labels == []


# ------------------------------------------------------- trigger labels (§2.1)


def test_an_automation_maps_its_fleet_label_without_labels_trigger(store, tmp_path) -> None:
    cfg = make_config(
        tmp_path,
        timezone="America/Denver",
        labels={"trigger": ["bug"], "skip": [], "risk": []},
        automations=[{"name": "recap", "originator": "recap", "repo": REPO, "cron": "0 7 * * *", "workflow": "recap"}],
    )
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    triggers = loop.trigger_labels()

    assert triggers["fleet:recap"] == "recap"
    assert triggers["bug"] == "bugfix"


def test_a_disabled_automation_claims_no_trigger_label(store, tmp_path) -> None:
    cfg = make_config(
        tmp_path,
        timezone="America/Denver",
        automations=[
            {
                "name": "recap",
                "originator": "recap",
                "repo": REPO,
                "cron": "0 7 * * *",
                "workflow": "recap",
                "enabled": False,
            }
        ],
    )
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    assert "fleet:recap" not in loop.trigger_labels()


def test_a_report_workflow_declaring_its_automation_label_is_not_warned_off(store, tmp_path) -> None:
    """A `recap.yaml` whose trigger is `fleet:recap` must load, not be skipped."""
    wf_dir = tmp_path / "workflows"
    wf_dir.mkdir()
    (wf_dir / "recap.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "recap",
                "trigger": {"labels": ["fleet:recap"]},
                "change_class": "report",
                "stages": [{"id": "triage"}, {"id": "fix", "deliverable": "report"}, {"id": "close", "by": "author"}],
            }
        ),
        encoding="utf-8",
    )
    cfg = make_config(
        tmp_path,
        timezone="America/Denver",
        automations=[{"name": "recap", "originator": "recap", "repo": REPO, "cron": "0 7 * * *", "workflow": "recap"}],
    )
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(wf_dir))

    assert loop.trigger_labels()["fleet:recap"] == "recap"
    assert loop._warned_workflows == set()
    assert loop.pinned_change_class("recap") == "report"
    assert loop.deliverable_for("recap") == "report"


# --------------------------------------------------------------- ledger.query


class _Ctx:
    """The two attributes `ledger.query` uses, without an MCP server."""

    def __init__(self, store: Any) -> None:
        self.store = store

    def note(self, **kw: Any) -> None:
        self.noted = kw


async def test_ledger_query_rejects_an_unknown_name(store) -> None:
    with pytest.raises(ToolError, match="unknown query"):
        await ledger_query(_Ctx(store), {"name": "drop table"})
    with pytest.raises(ToolError, match="unknown query"):
        await ledger_query(_Ctx(store), {"name": "runs_window; SELECT 1"})


async def test_every_named_query_runs(store) -> None:
    for name in QUERY_NAMES:
        result = await ledger_query(_Ctx(store), {"name": name, "since_hours": 24})
        assert result["ok"] is True
        assert result["query"] == name


async def test_ledger_query_clamps_the_window(store) -> None:
    result = await ledger_query(_Ctx(store), {"name": "events_counts", "since_hours": 10_000})
    assert result["since_hours"] == 720
    with pytest.raises(ToolError):
        await ledger_query(_Ctx(store), {"name": "events_counts", "since_hours": 0})


async def test_ledger_query_sees_real_rows(store) -> None:
    run = await store.create_run(REPO, 1, "bugfix", title="a run")
    await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    rows = (await ledger_query(_Ctx(store), {"name": "runs_window"}))["rows"]
    assert [r["run"] for r in rows] == [run.id]
    assert isinstance(rows[0]["created_at"], str)


# ----------------------------------------------------------------- the panel


async def test_automations_rows_survive_a_round_trip_through_kv(store, tmp_path, monkeypatch) -> None:
    make_origin(tmp_path)
    install(monkeypatch, "recorder", _Recorder([]))
    cfg = automations_config(tmp_path, poll_s=60, workflow="recap")
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    await loop.originate()

    stats = await store.stats_for_watch(minutes=5, events=1)
    rows = stats["automations"]
    assert [r["name"] for r in rows] == ["auto"]
    assert rows[0]["kind"] == "poll"
    assert rows[0]["workflow"] == "recap"
    assert rows[0]["enabled"] is True


async def test_concurrent_originators_file_one_issue(store, tmp_path):
    import asyncio
    make_origin(tmp_path)
    cfg = automations_config(tmp_path, poll_s=60)
    gitea = FakeGitea()
    first = make_reconcile(store, cfg, gitea, tmp_path)
    second = make_reconcile(store, cfg, gitea, tmp_path)
    item = proposal(key="concurrent", labels=["bug"])
    await asyncio.gather(first._file_one(cfg.automations[0], "recorder", item),
                         second._file_one(cfg.automations[0], "recorder", item))
    assert len(await gitea.list_issues(REPO)) == 1
    assert await store.get_origin("recorder", "concurrent") is not None


async def test_ambiguous_issue_create_recovers_marker_without_reposting(store, tmp_path):
    make_origin(tmp_path)
    cfg = automations_config(tmp_path, poll_s=60)
    class LostResponse(FakeGitea):
        create_attempts = 0
        async def create_issue(self, *args, **kwargs):
            self.create_attempts += 1
            await super().create_issue(*args, **kwargs)
            raise TimeoutError("response lost after write")
    gitea = LostResponse()
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    item = proposal(key="lost-response", labels=["bug"])
    with pytest.raises(TimeoutError):
        await loop._file_one(cfg.automations[0], "recorder", item)
    assert gitea.create_attempts == 1  # no blind unlabelled retry
    assert await loop._file_one(cfg.automations[0], "recorder", item) is None
    assert gitea.create_attempts == 1
    assert await store.get_origin("recorder", item.key) is not None
