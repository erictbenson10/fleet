"""`fleet automations` and `/api/automations` (docs/AUTOMATIONS.md §2.6).

The CLI reads the table through the client, so both backends are exercised: the
HTTP one against the real aiohttp app, the direct-Postgres one against the
ephemeral cluster.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest
from aiohttp.test_utils import TestClient, TestServer
from click.testing import CliRunner
from wp2_support import REPO, make_config

from fleet.api import build_app
from fleet.cli import cli
from fleet.cli.automations import rows_to_table, strip_line
from fleet.model import EventKind
from fleet.originators import REGISTRY, OriginateContext, Proposal
from fleet.reconcile import AUTOMATION_ENABLED_KEY
from fleet.store import Schedule

TOKEN = "test-admin-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}

AUTOMATIONS = [
    {"name": "ci-failure", "originator": "recorder", "repos": [REPO], "poll_s": 120},
    {"name": "recap", "originator": "recorder", "repo": REPO, "cron": "0 7 * * *", "workflow": "recap"},
]


class _Fires:
    """A stand-in reconcile: enough surface for the automations endpoints."""

    def __init__(self, cfg: Any) -> None:
        self.cfg = cfg
        self._automation_overrides: dict[str, bool] = {}
        self.fired: list[tuple[str, str]] = []

    def automation_enabled(self, automation: Any) -> bool:
        return self._automation_overrides.get(automation.name, automation.enabled)

    async def refresh_automation_overrides(self) -> dict[str, bool]:
        return self._automation_overrides

    async def fire_automation(self, automation: Any, *, by: str = "clock", **_: Any) -> dict[str, Any]:
        name = automation if isinstance(automation, str) else automation.name
        self.fired.append((name, by))
        return {"ok": True, "automation": name, "by": by, "proposed": 2, "filed": 1, "deduped": 1, "issues": []}


@pytest.fixture
async def api(store, tmp_path):
    cfg = make_config(tmp_path, timezone="America/Denver", automations=AUTOMATIONS)
    loop = _Fires(cfg)
    app = build_app(store, cfg, token=TOKEN, reconcile=loop)
    async with TestClient(TestServer(app)) as c:
        c.fleet = loop  # type: ignore[attr-defined]
        yield c


# --------------------------------------------------------------------- the API


async def test_get_automations_lists_every_configured_one_even_before_it_fires(api) -> None:
    body = await (await api.get("/api/automations")).json()
    rows = body["automations"]
    assert [r["name"] for r in rows] == ["ci-failure", "recap"]
    assert rows[0]["kind"] == "poll" and rows[0]["schedule"] == "every 120s"
    assert rows[1]["kind"] == "cron" and rows[1]["schedule"] == "0 7 * * *"
    assert rows[1]["workflow"] == "recap"
    assert all(r["fired_count"] == 0 and r["next_fire_at"] is None for r in rows)


async def test_get_automations_joins_the_clock_rows(api, store) -> None:
    await store.record_firing(
        "recap",
        fired_at=datetime.now(UTC),
        next_fire_at=None,
        status="ok",
        detail="proposed 1, filed 1, deduped 0",
    )
    rows = (await (await api.get("/api/automations")).json())["automations"]
    recap = next(r for r in rows if r["name"] == "recap")
    assert recap["fired_count"] == 1
    assert recap["last_status"] == "ok"
    assert recap["last_fired_at"] is not None


async def test_running_an_automation_needs_the_token_and_records_who(api) -> None:
    assert (await api.post("/api/automations/recap/run", json={})).status == 401
    resp = await api.post("/api/automations/recap/run", json={"by": "operator"}, headers=AUTH)
    assert resp.status == 200
    body = await resp.json()
    assert body["filed"] == 1
    assert api.fleet.fired == [("recap", "operator")]


async def test_an_unknown_automation_is_a_404(api) -> None:
    resp = await api.post("/api/automations/nope/run", json={}, headers=AUTH)
    assert resp.status == 404
    resp = await api.post("/api/automations/nope/enabled", json={"enabled": False}, headers=AUTH)
    assert resp.status == 404


async def test_enabling_and_disabling_writes_the_kv_override(api, store) -> None:
    resp = await api.post("/api/automations/recap/enabled", json={"enabled": False, "by": "operator"}, headers=AUTH)
    assert resp.status == 200
    assert await store.kv_get(AUTOMATION_ENABLED_KEY.format(name="recap")) is False
    events = await store.list_events(kind=EventKind.POLICY, limit=5)
    assert events[0].payload == {"automation": "recap", "enabled": False, "by": "operator"}

    api.fleet._automation_overrides["recap"] = False
    rows = (await (await api.get("/api/automations")).json())["automations"]
    recap = next(r for r in rows if r["name"] == "recap")
    assert recap["enabled"] is False
    assert recap["configured_enabled"] is True


async def test_enabled_must_be_given(api) -> None:
    resp = await api.post("/api/automations/recap/enabled", json={}, headers=AUTH)
    assert resp.status == 400


# --------------------------------------------------------------------- the CLI


def test_the_table_shows_a_row_per_automation_and_dims_the_disabled() -> None:
    rows = [
        {"name": "recap", "kind": "cron", "schedule": "0 7 * * *", "enabled": True, "fired_count": 3,
         "last_status": "ok", "next_fire_at": None, "last_fired_at": None},
        {"name": "logsweep", "kind": "cron", "schedule": "15 */2 * * *", "enabled": False, "fired_count": 0,
         "last_status": None, "next_fire_at": None, "last_fired_at": None},
    ]
    lines = rows_to_table(rows)
    assert "name" in lines[0] and "next fire" in lines[0]
    assert "recap" in lines[1] and "{d}" not in lines[1]
    assert "logsweep" in lines[2] and lines[2].startswith(" {d}")


def test_the_empty_table_says_what_to_do() -> None:
    assert "no automations configured" in rows_to_table([])[0]


def test_the_watch_strip_is_one_line_soonest_first() -> None:
    rows = [
        {"name": "recap", "enabled": True, "next_fire_at": "2099-01-01T00:00:00+00:00", "last_status": "ok"},
        {"name": "ci-failure", "enabled": True, "next_fire_at": "2026-01-01T00:00:00+00:00", "last_status": "error"},
        {"name": "off", "enabled": False, "next_fire_at": None},
    ]
    line = strip_line(rows)
    assert line.startswith("automations: ")
    assert line.index("ci-failure") < line.index("recap")
    assert "ci-failure!" in line  # the `!` is the last firing having errored
    assert "off" not in line
    assert strip_line([]) == ""


def test_fleet_automations_prints_the_table(monkeypatch) -> None:
    rows = [
        {"name": "recap", "kind": "cron", "schedule": "0 7 * * *", "enabled": True, "fired_count": 3,
         "last_status": "ok", "next_fire_at": None, "last_fired_at": None}
    ]

    class _Client:
        def automations(self) -> list[dict[str, Any]]:
            return rows

        def close(self) -> None:
            pass

    monkeypatch.setattr("fleet.cli.make_client", lambda *a, **k: _Client())
    result = CliRunner().invoke(cli, ["--pg", "postgresql://x/y", "automations", "--json"])
    assert result.exit_code == 0, result.output
    assert '"recap"' in result.output


def test_fleet_automations_enable_and_disable_go_through_the_client(monkeypatch) -> None:
    calls: list[tuple[str, bool]] = []

    class _Client:
        def set_automation_enabled(self, name: str, enabled: bool, by: str) -> dict[str, Any]:
            calls.append((name, enabled))
            return {"ok": True}

        def close(self) -> None:
            pass

    monkeypatch.setattr("fleet.cli.make_client", lambda *a, **k: _Client())
    runner = CliRunner()
    assert runner.invoke(cli, ["automations", "disable", "recap"]).exit_code == 0
    assert runner.invoke(cli, ["automations", "enable", "recap"]).exit_code == 0
    assert calls == [("recap", False), ("recap", True)]


async def test_the_pg_backend_builds_the_same_rows(store, pg_url, tmp_path, monkeypatch) -> None:
    """`fleet --pg ... automations` reads config.yaml itself; the daemon has no say."""
    from fleet.cli.client import PgClient

    cfg = make_config(tmp_path, timezone="America/Denver", automations=AUTOMATIONS)
    monkeypatch.setattr("fleet.config.load", lambda *a, **k: cfg)
    await store.record_firing("recap", fired_at=datetime.now(UTC), next_fire_at=None, status="ok", detail="")
    await store.kv_set(AUTOMATION_ENABLED_KEY.format(name="ci-failure"), False)

    with PgClient(pg_url) as client:
        rows = client.automations()

    assert [r["name"] for r in rows] == ["ci-failure", "recap"]
    assert next(r for r in rows if r["name"] == "ci-failure")["enabled"] is False
    assert next(r for r in rows if r["name"] == "recap")["fired_count"] == 1


def test_the_pg_backend_refuses_to_fire(tmp_path) -> None:
    from fleet.cli.client import FleetError, PgClient

    client = PgClient("postgresql://unused/unused")
    with pytest.raises(FleetError, match="needs the daemon"):
        client.run_automation("recap", "operator")


def test_the_registry_types_are_importable_by_other_packages() -> None:
    """The C-packages import exactly these names; keep them exported."""
    assert issubclass(Proposal, object) and OriginateContext is not None
    assert isinstance(REGISTRY, dict)
    assert Schedule(name="x").fired_count == 0
