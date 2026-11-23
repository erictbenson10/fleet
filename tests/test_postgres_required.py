"""A broken test database must make CI red, never silently skip the suite."""

import subprocess
from types import SimpleNamespace

import conftest
import pytest

from fleet.config import Config, pg_url


def test_daemon_database_resolution_cannot_inherit_operator_url(monkeypatch):
    monkeypatch.setenv("FLEET_PG_URL", "postgresql://operator@localhost/live")
    conftest.isolate_runtime_database.__wrapped__(monkeypatch)
    cfg = Config(pg_url="postgresql://postgres@127.0.0.1:15432/fleet_test")
    assert pg_url(cfg) == cfg.pg_url
    # Tests that explicitly exercise overrides retain that ability.
    monkeypatch.setenv("FLEET_PG_URL", "postgresql://postgres@127.0.0.1:15433/fleet_test")
    assert pg_url(cfg) == "postgresql://postgres@127.0.0.1:15433/fleet_test"


@pytest.fixture
def isolated_pg(monkeypatch, tmp_path):
    monkeypatch.setattr(conftest, "external_url", lambda: None)
    monkeypatch.setattr(conftest, "_find_pg_bin", lambda: tmp_path / "bin")
    monkeypatch.setattr(conftest.tempfile, "mkdtemp", lambda **kwargs: str(tmp_path))
    monkeypatch.setattr(conftest, "_free_port", lambda: 15432)
    return tmp_path


def fixture_url(required):
    config = SimpleNamespace(getoption=lambda name: required)
    return conftest.pg_url.__wrapped__(config)


@pytest.mark.parametrize("required", [False, True])
def test_missing_postgres_fails_when_required(isolated_pg, monkeypatch, required):
    monkeypatch.setattr(conftest, "_find_pg_bin", lambda: None)
    outcome = pytest.fail.Exception if required else pytest.skip.Exception
    with pytest.raises(outcome, match="no Postgres binaries found"):
        next(fixture_url(required))


@pytest.mark.parametrize("stage", ["initdb", "start", "createdb"])
@pytest.mark.parametrize("required", [False, True])
def test_startup_failure_fails_when_required_and_cleans_up(isolated_pg, monkeypatch, stage, required):
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        if args[0].endswith(stage) or args[-1] == stage:
            raise subprocess.CalledProcessError(1, args, stderr=b"database startup failed")

    monkeypatch.setattr(conftest.subprocess, "run", run)
    outcome = pytest.fail.Exception if required else pytest.skip.Exception
    with pytest.raises(outcome, match="database startup failed"):
        next(fixture_url(required))
    assert not isolated_pg.exists()
    assert any(args[-1] == "stop" for args in calls) is (stage == "createdb")


def test_invalid_binary_path_fails_clearly(isolated_pg, monkeypatch):
    def run(*args, **kwargs):
        raise FileNotFoundError("initdb missing")

    monkeypatch.setattr(conftest.subprocess, "run", run)
    with pytest.raises(pytest.fail.Exception, match="initdb missing"):
        next(fixture_url(True))
    assert not isolated_pg.exists()


def test_required_postgres_yields_url_and_stops_cluster(isolated_pg, monkeypatch):
    calls = []
    monkeypatch.setattr(conftest.subprocess, "run", lambda args, **kwargs: calls.append(args))
    fixture = fixture_url(True)
    assert next(fixture) == "postgresql://postgres@127.0.0.1:15432/fleet"
    fixture.close()
    assert calls[-1][-1] == "stop"
    assert not isolated_pg.exists()
