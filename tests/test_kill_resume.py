"""Kill/resume (acceptance §10.6) — the test the whole design exists for.

A real `fleetd` process, a real Postgres, a real git remote. It is killed with
`SIGKILL` while an attempt is running, so nothing gets to clean up: no signal
handler, no `finally`, no state flushed. What must be true afterwards is that
the ledger alone is enough — the same attempt `n`, on the same branch, resumes
under a new daemon once the lease expires, and no second attempt row appears.

**Failure mode this test had (cornerstone/fleet#73).** The daemon below is a
real process, and a real process inherits its ambient environment.
`fleet.config.load` lets `FLEET_PG_URL` override the config file's `pg_url`,
so on any machine that exports the fleet's live-ledger URL (a fleetd node, a
dev box running a local fleet) the subprocess admitted against *that*
database instead of the one this test's `store` fixture watches. No `test-ic`
row exists there, so every tick logged `no healthy deployment of test-ic;
leaving … queued` and the attempt never reached `running` here — while CI,
which exports nothing of the sort, stayed green. `spawn()` now scrubs every
ambient `FLEET_*` variable: the subprocess sees exactly one configuration —
this test's file, this test's ledger, this test's probe stub. The stub (a
stand-in vLLM on a local port that answers 200 **only for the served name**)
pins down the other half of the same class: with a short `probe_interval_s`,
the seeded cache goes stale inside the test, so admission is forced through
the real probe path, and a probe that sends the row name instead of the group
name gets a 404 — the live #36/#65 failure mode, loud instead of silent.
"""

from __future__ import annotations

import asyncio
import http.server
import json
import os
import signal
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import yaml
from wp2_support import REPO, make_config, make_origin, seed_model

from fleet.model import EventKind, State
from fleet.store import Store

LEASE_TTL_S = 3
BOOT_TIMEOUT_S = 30
RESUME_TIMEOUT_S = 45


def write_config(tmp_path: Path, pg_url: str) -> Path:
    cfg = make_config(
        tmp_path,
        pg_url,
        tick_s=1,
        drain_timeout_s=2,  # SIGTERM drains; keep the teardown short
        lease={"ttl_s": LEASE_TTL_S},
        # Short enough that the seeded `probe_ok` cache goes stale inside the
        # test, forcing admission through the real probe path — against the
        # local stub, not a cached boolean.
        model_plane={"probe_interval_s": 2},
        harness={"ic": "fake"},
        budgets={"per_run": {"tokens": 1_000_000, "wall_s": 300, "attempts": 3}},
    )
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(json.loads(cfg.model_dump_json())), encoding="utf-8")
    return path


def fleetd_command(config_path: Path) -> list[str]:
    """The installed `fleetd` console script when there is one, else the module."""
    script = Path(sys.executable).parent / "fleetd"
    if script.exists():
        return [str(script), "--config", str(config_path)]
    return [sys.executable, "-m", "fleet.daemon", "--config", str(config_path)]


class _ProbeStubHandler(http.server.BaseHTTPRequestHandler):
    """vLLM's behaviour reduced to one line: 200 only for the *served* name.

    A per-deployment row probing as itself is the live 404 #36 fixed; the stub
    makes that mode fail the test instead of dissolving into "no healthy
    deployment". Every `model` field received lands in `server.asked`, so the
    test can assert what actually went over the wire.
    """

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body: dict[str, Any] = json.loads(self.rfile.read(length).decode() or b"{}")
        name = str(body.get("model", ""))
        self.server.asked.append(name)  # type: ignore[attr-defined]
        if name == self.server.served_name:  # type: ignore[attr-defined]
            status, payload = 200, {"id": "probe-1", "choices": [{"message": {"role": "assistant", "content": "ok"}}]}
        else:
            status, payload = 404, {"error": f"model {name} does not exist"}
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args: Any) -> None:
        pass


def start_probe_stub(served_name: str) -> tuple[http.server.ThreadingHTTPServer, list[str]]:
    """A local stand-in vLLM on an ephemeral port; returns (server, asked)."""
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ProbeStubHandler)
    server.served_name = served_name  # type: ignore[attr-defined]
    server.asked = []  # type: ignore[attr-defined]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, server.asked  # type: ignore[attr-defined]


def spawn(config_path: Path, tmp_path: Path, log: Path) -> subprocess.Popen:
    # The daemon's config precedence (`FLEET_PG_URL` wins over the file — see
    # `fleet.config.load`) means any ambient fleet environment, live-ledger
    # URL included, would silently re-point the subprocess at another
    # database. Scrub every ambient `FLEET_*` variable: this daemon is
    # configured by the test's config file and the variables set here, and by
    # nothing the machine happens to export. (#73)
    env = {key: value for key, value in os.environ.items() if not key.startswith("FLEET_")}
    env.update(
        {
            "FLEET_ORIGIN_BASE": str(tmp_path / "origins"),
            "FLEET_FAKE_SCRIPT": json.dumps([["sleep", 30.0], ["exit", "done", "slept"]]),
            "FLEET_FAKE_GITEA": json.dumps(
                [{"repo": REPO, "number": 1, "title": "Dead package report button", "labels": ["bug"]}]
            ),
            "FLEET_RETRY_BACKOFF_S": "0",
            "FLEET_LOG_LEVEL": "INFO",
        }
    )
    env.pop("GITEA_TOKEN", None)
    handle = log.open("ab")
    return subprocess.Popen(fleetd_command(config_path), env=env, stdout=handle, stderr=handle, cwd=tmp_path)


async def wait_for(store: Store, predicate, timeout_s: float, what: str, log: Path):
    """Poll the ledger until `predicate(attempts)` returns a value, or fail loudly."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    last: list = []
    while asyncio.get_running_loop().time() < deadline:
        last = await store.list_attempts()
        found = predicate(last)
        if found:
            return found
        await asyncio.sleep(0.2)
    raise AssertionError(
        f"timed out waiting for {what}; attempts={[(a.id, a.state, a.lease_expires) for a in last]}\n"
        f"--- fleetd log ---\n{log.read_text(errors='replace')[-4000:]}"
    )


async def test_sigkill_mid_run_resumes_the_same_attempt(store: Store, pg_url: str, tmp_path: Path) -> None:
    make_origin(tmp_path)
    # One deployment of the `test-ic` group, shaped like the production rows:
    # the row name (`test-ic@a`) is the fleet-side key — pins, seats, KV — and
    # `group_name` is what the serving process answers to. The stub only
    # answers for the served name, so a probe that leaks the row name gets the
    # same 404 vLLM returns.
    served = "test-ic"
    stub, asked = start_probe_stub(served)
    endpoint = f"http://127.0.0.1:{stub.server_address[1]}/v1"
    try:
        await seed_model(store, "test-ic@a", group_name=served, endpoint=endpoint)
        config_path = write_config(tmp_path, pg_url)
        log = tmp_path / "fleetd.log"

        first = spawn(config_path, tmp_path, log)
        try:
            running = await wait_for(
                store,
                lambda attempts: [a for a in attempts if a.state is State.RUNNING and a.lease_expires],
                BOOT_TIMEOUT_S,
                "an attempt to start running",
                log,
            )
            attempt = running[0]
            assert attempt.n == 1
            branch = attempt.branch
            assert branch

            # The hard path: no handlers, no flush, no cleanup.
            first.send_signal(signal.SIGKILL)
            first.wait(timeout=20)
        finally:
            if first.poll() is None:  # pragma: no cover - only on an unexpected failure
                first.kill()

        # The ledger still says `running`, with a lease nobody is renewing any more.
        after_kill = await store.get_attempt(attempt.id)
        assert after_kill.state is State.RUNNING
        assert after_kill.lease_expires is not None
        assert len(await store.list_attempts()) == 1

        second = spawn(config_path, tmp_path, log)
        try:
            await wait_for(
                store,
                lambda attempts: [
                    a
                    for a in attempts
                    if a.id == attempt.id
                    and a.state is State.RUNNING
                    and a.lease_expires
                    and a.lease_expires > after_kill.lease_expires
                ],
                RESUME_TIMEOUT_S,
                "the same attempt to be re-leased by the new daemon",
                log,
            )
            resumed = await store.get_attempt(attempt.id)
            assert resumed.n == 1, "an expired lease must never consume an attempt"
            assert resumed.branch == branch, "the branch is reused, not recreated"
            assert len(await store.list_attempts()) == 1, "no second attempt row"

            # The ledger explains what happened: the lease expired, then it was re-acquired.
            events = await store.list_events(attempt_id=attempt.id, kind=EventKind.LEASE, limit=50)
            assert any(e.payload.get("reason") == "expired" for e in events)
            assert len([e for e in events if e.payload.get("action") == "acquire"]) >= 2

            # The cache seeded above was stale before the re-admission, so the
            # second daemon must have probed for real — and what went over the
            # wire is the served name, never the row name (the #36 mode).
            assert asked, "the probe stub was never reached; admission ran on a stale cache"
            assert all(name == served for name in asked), f"probe sent a non-served name: {asked}"
        finally:
            second.send_signal(signal.SIGTERM)
            try:
                second.wait(timeout=30)
            except subprocess.TimeoutExpired:  # pragma: no cover
                second.kill()
                second.wait(timeout=10)
    finally:
        stub.shutdown()
        stub.server_close()
