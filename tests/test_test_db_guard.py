"""The suite refuses to run against a database that is not disposable.

On 2026-09-04 a pytest run reached the production ledger through
`FLEET_TEST_PG_URL` and the `store` fixture truncated `fleet.models`; every
admission then failed "no healthy deployment" until the rows were re-inserted by
hand (cornerstone/fleet#74). These tests cover the guard that stands in front of
that fixture — and the rule that the daemon's own ledger variable is never read.
"""

from __future__ import annotations

import pytest
from conftest import ALLOW_DB_ENV, EXTERNAL_URL_ENV, external_url, refuse_reason

from fleet.db import database_name, redacted

PROD = "postgresql://fleet:secret@10.0.3.40:5432/fleet"


def test_the_production_ledger_is_refused():
    reason = refuse_reason(PROD)
    assert reason and "fleet" in reason
    # The refusal has to say what it refused and how to proceed on purpose.
    assert "TRUNCATE" in reason
    assert ALLOW_DB_ENV in reason


@pytest.mark.parametrize(
    "db",
    ["fleet_test", "test_fleet", "fleet-ci", "citest", "tmpdb", "fleet_TMP", "FleetTest"],
)
def test_a_disposable_looking_name_is_allowed(db: str):
    assert refuse_reason(f"postgresql://fleet@127.0.0.1:5432/{db}") is None


def test_allow_db_must_name_the_database_exactly():
    assert refuse_reason(PROD, allow_db="fleet") is None
    assert refuse_reason(PROD, allow_db=" fleet ") is None  # a pasted value keeps working
    # A prefix or a neighbour is not an authorisation.
    assert refuse_reason(PROD, allow_db="fle") is not None
    assert refuse_reason(PROD, allow_db="fleet_shadow") is not None
    assert refuse_reason(PROD, allow_db="") is not None


def test_a_url_with_no_database_is_refused():
    assert refuse_reason("postgresql://fleet@10.0.3.40:5432/") is not None


def test_only_the_test_url_variable_is_consulted():
    """Being on a fleet node, where the live ledger URL is exported, is not consent."""
    assert external_url({"FLEET_PG_URL": PROD}) is None
    assert external_url({EXTERNAL_URL_ENV: PROD}) == PROD
    assert external_url({EXTERNAL_URL_ENV: ""}) is None
    assert external_url({}) is None


def test_database_name_reads_the_path_not_the_query():
    assert database_name("postgresql://u:p@host:5432/fleet_test?sslmode=require") == "fleet_test"
    assert database_name("postgresql://u@host/fleet%20two") == "fleet two"
    assert database_name("") == ""


def test_redacted_identifies_the_cluster_without_the_password():
    assert redacted(PROD) == "10.0.3.40:5432/fleet"
    assert "secret" not in redacted(PROD)
