"""Schema and migration helpers. All runtime SQL lives in `fleet.store`."""

from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

SCHEMA_PATH = Path(__file__).with_name("schema.sql")

#: The marker a NUL byte becomes in a ledger value: the four ASCII characters
#: backslash-x-0-0. A NUL cannot reach Postgres at all — `text` rejects the
#: raw byte and `jsonb` rejects the `\u0000` escape `json.dumps` produces for
#: it — so the store replaces each one at its write boundary instead of
#: dropping it silently, and the loss stays visible to whoever reads the row.
NUL_MARKER = "\\x00"


def clean_nul(value: Any) -> Any:
    """Replace every NUL byte in a value's strings (and dict keys) with :data:`NUL_MARKER`.

    Postgres cannot store a NUL: `text` raises "invalid byte sequence for
    encoding UTF8: 0x00", and `jsonb` raises "unsupported Unicode escape
    sequence" on the `\\u0000` escape `json.dumps` produces for it
    (cornerstone/fleet#375 — a NUL in harness data made the ledger write raise
    on every tick until the run parked as a harness error). The store layer
    sanitizes at its write boundary with this: the write lands, and a reader
    sees the marker where the NUL was. Values without NULs pass through
    unchanged.
    """
    if isinstance(value, str):
        return value.replace("\x00", NUL_MARKER) if "\x00" in value else value
    if isinstance(value, dict):
        return {clean_nul(key): clean_nul(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean_nul(item) for item in value]
    return value


def database_name(pg_url: str) -> str:
    """The database a libpq URL points at — `fleet` from `postgresql://u:p@h:5432/fleet?x=1`.

    Everything that opens a connection says which database it opened, because the
    one incident this repo has had with the ledger (fleet.models truncated by a
    test run, cornerstone/fleet#74) was invisible in the logs: every line said
    "connected", none said *to what*.
    """
    path = urlsplit(str(pg_url or "")).path
    return unquote(path.lstrip("/").split("/", 1)[0])


def redacted(pg_url: str) -> str:
    """`host:port/db` — enough to identify a cluster, with no credentials in it."""
    parts = urlsplit(str(pg_url or ""))
    host = parts.hostname or "?"
    port = f":{parts.port}" if parts.port else ""
    return f"{host}{port}/{database_name(pg_url) or '?'}"


__all__ = ["NUL_MARKER", "SCHEMA_PATH", "clean_nul", "database_name", "redacted"]
