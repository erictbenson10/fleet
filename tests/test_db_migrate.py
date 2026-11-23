"""`fleet db migrate` refuses a database that cannot hold what fleet writes.

The first shadow-run CT was created with a plain `createdb`, which inherited a
`SQL_ASCII` template1. The schema applied cleanly; the ledger then died with
`UntranslatableCharacterError` the first time a pod's output carried a non-ASCII
byte, hours later and nowhere near the cause. Encoding is checked up front now.
"""

from __future__ import annotations

from typing import Any

import asyncpg
import pytest

from fleet.db.migrate import EncodingError, check_server_encoding, migrate


class FakeConn:
    """The two calls `migrate` makes, recorded."""

    def __init__(self, encoding: str) -> None:
        self.encoding = encoding
        self.executed: list[str] = []
        self.closed = False

    async def fetchval(self, query: str) -> Any:
        assert "server_encoding" in query
        return self.encoding

    async def execute(self, sql: str) -> None:
        self.executed.append(sql)

    async def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize("encoding", ["UTF8", "utf8", "UTF-8"])
async def test_utf8_passes(encoding: str) -> None:
    assert await check_server_encoding(FakeConn(encoding)) == encoding


@pytest.mark.parametrize("encoding", ["SQL_ASCII", "LATIN1", "WIN1252", ""])
async def test_a_non_utf8_database_is_refused(encoding: str) -> None:
    with pytest.raises(EncodingError) as exc:
        await check_server_encoding(FakeConn(encoding))
    # The message has to carry the fix, not just the verdict.
    assert "UTF8" in str(exc.value)
    assert "CREATE DATABASE" in str(exc.value)


async def test_migrate_refuses_before_it_applies_anything(monkeypatch) -> None:
    conn = FakeConn("SQL_ASCII")

    async def fake_connect(_url: str) -> FakeConn:
        return conn

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    with pytest.raises(EncodingError):
        await migrate("postgresql://fleet@localhost/fleet")
    assert conn.executed == [], "no DDL may reach a database that cannot store fleet's rows"
    assert conn.closed, "the connection is closed even on the refusal"


async def test_migrate_accepts_the_real_utf8_cluster(pg_url: str) -> None:
    """The other half of the check: a UTF8 database still migrates, and can hold
    the emoji a model actually writes."""
    await migrate(pg_url)
    conn = await asyncpg.connect(pg_url)
    try:
        assert await check_server_encoding(conn) == "UTF8"
        assert await conn.fetchval("SELECT $1::text", "build-log ✓ tests ✓ push ✓") == "build-log ✓ tests ✓ push ✓"
    finally:
        await conn.close()
