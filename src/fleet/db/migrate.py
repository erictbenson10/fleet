"""Apply `schema.sql`. Idempotent: every statement is CREATE ... IF NOT EXISTS.

    python -m fleet.db.migrate postgresql://fleet@localhost:5432/fleet
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from typing import Any

import asyncpg

from fleet.db import SCHEMA_PATH, redacted

log = logging.getLogger("fleet.db.migrate")

#: The only server encoding fleet supports. Everything the ledger stores is text
#: an agent wrote — issue bodies, commit messages, a model's final message — and
#: models write emoji and box drawing characters constantly.
REQUIRED_ENCODING = "UTF8"


class EncodingError(RuntimeError):
    """The target database is not UTF8, so it cannot hold what fleet writes.

    A `SQL_ASCII` database accepts the connection, accepts the schema, and then
    throws `UntranslatableCharacterError` the first time a pod's output contains
    a non-ASCII byte — which killed the reconcile loop's `_drive` on the first
    shadow run's CT. The failure surfaced hours later and nowhere near its
    cause, so `fleet db migrate` refuses the database up front instead.
    """


def schema_sql() -> str:
    return SCHEMA_PATH.read_text(encoding="utf-8")


def _normalized(encoding: str) -> str:
    return str(encoding or "").strip().upper().replace("-", "").replace("_", "")


async def check_server_encoding(conn: Any) -> str:
    """Return the server encoding, or raise `EncodingError` when it is not UTF8."""
    encoding = str(await conn.fetchval("SHOW server_encoding") or "")
    if _normalized(encoding) != REQUIRED_ENCODING:
        raise EncodingError(
            f"database server_encoding is {encoding or 'unknown'}, not {REQUIRED_ENCODING}. "
            "fleet stores agent output verbatim and a non-UTF8 database rejects it at write time "
            "(UntranslatableCharacterError). Recreate it:\n"
            "  sudo -u postgres psql -c \"CREATE DATABASE fleet OWNER fleet ENCODING 'UTF8' "
            "LC_COLLATE 'C.UTF-8' LC_CTYPE 'C.UTF-8' TEMPLATE template0\""
        )
    return encoding


async def migrate(pg_url: str) -> None:
    """Apply the schema to `pg_url`. Safe to run any number of times."""
    # Name the target before touching it: `migrate` is the first thing a new
    # deployment runs, and the one thing worth knowing is *which* database it
    # just wrote a schema into (cornerstone/fleet#74).
    log.info("applying fleet schema to %s", redacted(pg_url))
    conn = await asyncpg.connect(pg_url)
    try:
        await check_server_encoding(conn)
        await conn.execute(schema_sql())
    finally:
        await conn.close()


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    pg_url = args[0] if args else os.environ.get("FLEET_PG_URL", "")
    if not pg_url:
        print("usage: python -m fleet.db.migrate <pg_url>   (or set FLEET_PG_URL)", file=sys.stderr)
        return 2
    try:
        asyncio.run(migrate(pg_url))
    except EncodingError as exc:
        print(f"refusing to migrate: {exc}", file=sys.stderr)
        return 1
    print(f"fleet schema applied to {redacted(pg_url)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
