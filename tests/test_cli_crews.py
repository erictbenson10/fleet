"""Crew domain failures are actionable CLI errors rather than tracebacks."""
from unittest.mock import AsyncMock

import pytest
from click.testing import CliRunner

from fleet.cli import cli
from fleet.crew import CrewError
from fleet.store import RunConflict, Store


@pytest.mark.parametrize("error", [CrewError("task backend is active"), RunConflict("a run is already open")])
def test_crew_cli_prints_domain_error_without_traceback(monkeypatch, error):
    monkeypatch.setattr(Store, "connect", AsyncMock(side_effect=error))
    result = CliRunner().invoke(cli, ["--pg", "postgresql://unused/test", "crew", "retry", "run", "backend"])
    assert result.exit_code == 1
    assert f"Error: {error}" in result.output
    assert "Traceback" not in result.output
