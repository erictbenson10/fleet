"""fleetd clamps the HTTP loggers so a chatty dependency cannot fill the journal.

The bug these are here for (cornerstone/fleet#178): with `--log-level debug`,
`httpcore` logged every connection state transition (`httpcore.http11`,
~10 lines per Gitea GET, one GET per queued attempt per tick) and the journal
grew to 3.1 GB on a 60 GB root already gated at `node.disk_max`. `setup_logging`
must pin `httpx`/`httpcore` to WARNING regardless of the root level, so
`fleet.*` can run at debug without the HTTP stack talking; `FLEET_LOG_HTTP=1`
restores only the single `httpx` INFO request line.
"""

from __future__ import annotations

import json
import logging

import pytest

from fleet.daemon import setup_logging

#: The level the daemon must pin the HTTP loggers at, whatever the root says.
CLAMP = logging.WARNING


@pytest.fixture(autouse=True)
def _restore_log_levels():
    """`setup_logging` writes explicit levels onto long-lived logger objects;
    clear them afterwards so the tests cannot leak a clamp (or its absence)
    into each other."""
    yield
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.NOTSET)
    logging.getLogger().setLevel(logging.WARNING)


def test_http_loggers_are_clamped_to_warning_even_at_debug(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FLEET_LOG_HTTP", raising=False)
    setup_logging("DEBUG")
    root = logging.getLogger()
    assert root.level == logging.DEBUG
    # fleet.* stays at debug: the clamp is for the HTTP stack, not the daemon.
    assert logging.getLogger("fleet.daemon").getEffectiveLevel() == logging.DEBUG
    assert logging.getLogger("httpx").getEffectiveLevel() == CLAMP
    assert logging.getLogger("httpcore").getEffectiveLevel() == CLAMP
    assert logging.getLogger("httpcore.http11").getEffectiveLevel() == CLAMP


def test_http_loggers_are_clamped_even_below_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    """Root at INFO/WARNING used to pass `httpx` INFO request lines through
    unconditionally; the flag is now the only way to get them."""
    monkeypatch.delenv("FLEET_LOG_HTTP", raising=False)
    for level in ("INFO", "WARNING"):
        setup_logging(level)
        assert logging.getLogger("httpx").getEffectiveLevel() == CLAMP, level
        assert logging.getLogger("httpcore").getEffectiveLevel() == CLAMP, level


def test_fleet_log_http_restores_only_the_httpx_info_line(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLEET_LOG_HTTP", "1")
    setup_logging("DEBUG")
    assert logging.getLogger("httpx").getEffectiveLevel() == logging.INFO
    # the per-transition debug noise stays off even with the flag
    assert logging.getLogger("httpcore").getEffectiveLevel() == CLAMP
    assert logging.getLogger("httpcore.http11").getEffectiveLevel() == CLAMP


def _emitted_loggers(capsys: pytest.CaptureFixture[str]) -> set[str]:
    """The logger names in the JSON lines on stdout — exactly what systemd
    captures into the journal."""
    out = capsys.readouterr().out
    return {json.loads(line)["logger"] for line in out.splitlines() if line}


def test_http_noise_is_not_emitted_but_fleet_debug_is(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the journal actually receives: fleet.* debug yes, the http stack no."""
    monkeypatch.delenv("FLEET_LOG_HTTP", raising=False)
    setup_logging("DEBUG")
    logging.getLogger("fleet.daemon").debug("tick done")
    logging.getLogger("httpcore.http11").debug("send_request_headers.started")
    logging.getLogger("httpx").info("HTTP Request: GET http://gitea/api/v1/... 200 OK")
    assert _emitted_loggers(capsys) == {"fleet.daemon"}


def test_fleet_log_http_emits_exactly_the_httpx_info_line(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FLEET_LOG_HTTP", "1")
    setup_logging("DEBUG")
    logging.getLogger("httpcore.http11").debug("receive_response_body.complete")
    logging.getLogger("httpx").info("HTTP Request: GET http://gitea/api/v1/... 200 OK")
    assert _emitted_loggers(capsys) == {"httpx"}
