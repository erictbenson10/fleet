"""Test fixtures (spec §10).

Tests need a real Postgres because the store's invariants *are* Postgres
invariants (a partial unique index, `ON CONFLICT`, jsonb operators). Stubbing it
would test the stub. So unless `FLEET_TEST_PG_URL` points at a cluster, the
session `initdb`s a throwaway one on a free port and tears it down at the end.

**The suite is destructive.** The `store` fixture truncates every `fleet.*`
table before each test, so an externally supplied cluster is a loaded gun: on
2026-09-04 a pytest run reached the production ledger and replaced `fleet.models`
with one fixture row, after which every admission failed "no healthy deployment"
and the fleet sat idle with 63 queued (cornerstone/fleet#74). Two rules came out
of it, both enforced by `external_url` and `refuse_reason` below:

1. Only `FLEET_TEST_PG_URL` is ever consulted. The daemon's own ledger variable
   is deliberately *not* read here — being in the environment of the shell that
   runs pytest must not be enough to aim the suite at production.
2. Even that URL is refused unless its database name looks like a throwaway
   (`test` / `tmp` / `ci`) or is named exactly by `FLEET_TEST_ALLOW_DB`.
"""

from __future__ import annotations

import glob
import os
import re
import shutil
import socket
import subprocess
import tempfile
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest

from fleet.db import database_name
from fleet.db.migrate import migrate
from fleet.store import Store

#: Where a Homebrew or Debian Postgres keeps `initdb`/`pg_ctl`.
BIN_CANDIDATES = (
    "/opt/homebrew/opt/postgresql@16/bin",
    "/opt/homebrew/opt/postgresql@15/bin",
    "/usr/local/opt/postgresql@16/bin",
    "/usr/lib/postgresql/*/bin",
)

TABLES = (
    "fleet.schedules, fleet.origins, fleet.meetings, fleet.events, "
    "fleet.attempts, fleet.runs, fleet.routes, fleet.models, fleet.kv"
)

#: The *only* environment variable that may point the suite at an existing cluster.
EXTERNAL_URL_ENV = "FLEET_TEST_PG_URL"
#: Escape hatch: a throwaway database whose name does not match `TEST_DB_RE`.
ALLOW_DB_ENV = "FLEET_TEST_ALLOW_DB"
#: A database name has to look disposable before the fixtures will truncate it.
TEST_DB_RE = re.compile(r"test|tmp|ci", re.IGNORECASE)


def pytest_addoption(parser):
    parser.addoption(
        "--require-postgres", action="store_true",
        help="Fail instead of skipping database tests when Postgres is unavailable (required in CI).",
    )


@pytest.fixture(autouse=True)
def isolate_runtime_database(monkeypatch):
    # Daemon/config tests call production URL resolution, which honours this
    # variable even when given a fixture config. Never inherit an operator's DB.
    # Tests of the override can still set it explicitly with monkeypatch.
    monkeypatch.delenv("FLEET_PG_URL", raising=False)


def external_url(env: Mapping[str, str] | None = None) -> str | None:
    """The externally supplied cluster URL, or `None` to start a throwaway one.

    Reads `FLEET_TEST_PG_URL` and nothing else — in particular never the
    daemon's live-ledger variable, which is exported on every fleet node.
    """
    environ = os.environ if env is None else env
    return environ.get(EXTERNAL_URL_ENV) or None


def refuse_reason(pg_url: str, allow_db: str | None = None) -> str | None:
    """Why the suite must not run against `pg_url`; `None` when it is safe.

    Safe means: the database name contains `test`, `tmp` or `ci`, or
    `FLEET_TEST_ALLOW_DB` names it **exactly** (a prefix is not enough — `fleet`
    and `fleet_shadow` are different databases).
    """
    db = database_name(pg_url)
    if not db:
        return f"{EXTERNAL_URL_ENV} names no database: {pg_url!r}"
    if allow_db is not None and db == allow_db.strip():
        return None
    if TEST_DB_RE.search(db):
        return None
    return (
        f"refusing to run the test suite against database {db!r}: the fixtures TRUNCATE "
        f"{TABLES}, and this name matches none of test/tmp/ci. "
        f"If {db!r} really is disposable, set {ALLOW_DB_ENV}={db}; "
        f"otherwise unset {EXTERNAL_URL_ENV} and the session will start its own Postgres."
    )


def _pgserver_bin() -> Path | None:
    """Binaries bundled by the `pgserver` wheel (pip-installable Postgres; used in CI where apt is unreachable)."""
    try:
        import pgserver  # type: ignore
    except Exception:
        return None
    b = Path(pgserver.__file__).parent / "pginstall" / "bin"
    return b if (b / "initdb").exists() else None


def _find_pg_bin() -> Path | None:
    override = os.environ.get("FLEET_TEST_PG_BIN")
    if override:
        return Path(override)
    for pattern in BIN_CANDIDATES:
        for candidate in sorted(glob.glob(pattern), reverse=True):
            if Path(candidate, "initdb").exists() and Path(candidate, "pg_ctl").exists():
                return Path(candidate)
    initdb = shutil.which("initdb")
    if initdb and Path(initdb).parent.joinpath("pg_ctl").exists():
        return Path(initdb).parent
    return _pgserver_bin()


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="session")
def pg_url(pytestconfig) -> Iterator[str]:
    """A Postgres URL for the whole test session."""
    unavailable = pytest.fail if pytestconfig.getoption("--require-postgres") else pytest.skip
    external = external_url()
    if external:
        reason = refuse_reason(external, os.environ.get(ALLOW_DB_ENV))
        if reason:
            # `exit`, not `skip`: a suite aimed at the wrong cluster is not a
            # missing capability, and the next fixture would truncate it.
            pytest.exit(reason, returncode=3)
        yield external
        return

    bindir = _find_pg_bin()
    if bindir is None:
        unavailable(
            "no Postgres binaries found (looked in "
            + ", ".join(BIN_CANDIDATES)
            + " and $PATH); set FLEET_TEST_PG_URL to use an existing cluster"
        )

    # A short base path keeps the unix socket well inside the 103-byte sun_path limit.
    root = Path(tempfile.mkdtemp(prefix="fleetpg-", dir="/tmp"))
    data = root / "data"
    port = _free_port()
    env = {**os.environ, "PGPORT": str(port), "PGHOST": "127.0.0.1", "PGUSER": "postgres"}
    started = False
    try:
        subprocess.run(
            [str(bindir / "initdb"), "-D", str(data), "-U", "postgres", "--auth=trust", "--no-sync", "-E", "UTF8"],
            check=True,
            capture_output=True,
        )
        subprocess.run(
            [
                str(bindir / "pg_ctl"),
                "-D",
                str(data),
                "-l",
                str(root / "pg.log"),
                "-o",
                f"-p {port} -k {root} -c listen_addresses=127.0.0.1 -c fsync=off -c full_page_writes=off",
                "-w",
                "start",
            ],
            check=True,
            capture_output=True,
            env=env,
        )
        started = True
        subprocess.run(
            [str(bindir / "createdb"), "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "fleet"],
            check=True,
            capture_output=True,
            env=env,
        )
        yield f"postgresql://postgres@127.0.0.1:{port}/fleet"
    except (subprocess.CalledProcessError, OSError) as exc:
        log = (root / "pg.log").read_text(errors="replace") if (root / "pg.log").exists() else ""
        stderr = getattr(exc, "stderr", None) or b""
        unavailable(f"could not start Postgres: {exc}\n{stderr.decode(errors='replace')[:800]}\n{log[:800]}")
    finally:
        if started:
            subprocess.run(
                [str(bindir / "pg_ctl"), "-D", str(data), "-m", "immediate", "-w", "stop"],
                capture_output=True,
                env=env,
            )
        shutil.rmtree(root, ignore_errors=True)


@pytest.fixture
async def store(pg_url: str):
    """A migrated, empty `Store`. Truncation between tests keeps them independent."""
    await migrate(pg_url)
    s = await Store.connect(pg_url, node="test-node")
    async with s.pool.acquire() as conn:
        await conn.execute(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE")
        # The content-dedup claim table lands with the meetings fix. A base
        # checkout running these same tests must fail on behavior, not DDL, so
        # truncate it only when the schema under test has it.
        if await conn.fetchval("SELECT to_regclass('fleet.meeting_content') IS NOT NULL"):
            await conn.execute("TRUNCATE fleet.meeting_content RESTART IDENTITY CASCADE")
    try:
        yield s
    finally:
        await s.close()
