"""The pod-side browser bootstrap of `browser.*` (fleet#343).

Chromium in `--headless=new` serves the DevTools Protocol on `127.0.0.1` only,
no matter what `--remote-debugging-address` says, so the host-side fleet-mcp
cannot reach the pod's bridge IP directly — the reported nightly spent 45 s on
a `/json/version` timeout and then stacked launches onto the locked profile.
`browser_ops` therefore runs a small standard-library relay inside the pod, on
the pod's bridge IP, forwarding to loopback while rewriting the request `Host`
and the `webSocketDebuggerUrl` values. These tests exercise:

* the shipped relay **as a real process**: a loopback-only CDP endpoint is
  unreachable on the second local address before it starts (the bug as
  reported) and reachable after it, with the Host header and the debugger URLs
  rewritten and a byte-exact websocket round trip through it;
* the idempotent lifecycle through the real command lines (`ensure_pod_cdp`,
  which runs them with the same `run_cmd` the production path uses): repeated
  open reuses the running browser, close/reopen recovers a SIGKILL'd one and
  its stale `SingletonLock`, a live-but-silent launch is killed rather than
  stacked on, a failed launch reports its real cause from the launch log and
  leaves bounded cleanup, and the relay command is idempotent;
* the policy surface: nothing in any command publishes a port, widens a
  network or carries a credential, the relay source is stdlib-only and is the
  exact payload the pod command ships, and the no-pod refusal is unchanged.

The "pod" in these tests is the test host's own network namespace: the fake
Chromium binds loopback-only on a free port and the relay binds the host's
primary address on that same port, which is the host-to-pod geometry with the
namespace boundary stood in for by the address difference. No pod, no app.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from fleet.mcp_tools import ToolContext, ToolError
from fleet.mcp_tools import browser_ops as ops
from fleet.mcp_tools.context import CmdResult

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

#: A fake Chromium: binds loopback-only, mimics the profile `SingletonLock`
#: (a live holder refuses the start, a stale one is taken over, exactly like
#: real Chrome), appends one line per launch, and serves `/json/version`,
#: `/json` plus a real (single-frame) websocket endpoint.
FAKE_CHROME = r"""#!/usr/bin/env python3
import base64
import hashlib
import json
import os
import socket
import struct
import sys

args = sys.argv[1:]


def flag(name):
    for i, a in enumerate(args):
        if a == name:
            return args[i + 1]
        if a.startswith(name + "="):
            return a.split("=", 1)[1]
    raise SystemExit(f"fake chrome: missing {name}")


port = int(flag("--remote-debugging-port"))
profile = flag("--user-data-dir")
os.makedirs(profile, exist_ok=True)

lock = os.path.join(profile, "SingletonLock")
lockpid = os.path.join(profile, ".singleton-pid")
if os.path.exists(lock):
    try:
        old = int(open(lockpid).read().strip())
        os.kill(old, 0)
        sys.stderr.write(
            "Failed to create a ProcessSingleton for your profile directory "
            f"'{profile}'. Another browser process is already running "
            "(fake chrome). Not launching.\n"
        )
        sys.exit(1)
    except (OSError, ValueError):
        pass
    for p in (lock, lockpid):
        if os.path.exists(p):
            os.unlink(p)

with open(lockpid, "w") as fh:
    fh.write(str(os.getpid()))
open(lock, "w").write(str(os.getpid()))
with open(profile + ".launches", "a") as fh:
    fh.write(f"launched pid={os.getpid()} port={port}\n")

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
VERSION = {
    "Browser": "FakeChrome/1.0",
    "Protocol-Version": "1.1",
    "webSocketDebuggerUrl": f"ws://127.0.0.1:{port}/devtools/browser/fake",
}


def accept_key(key: bytes) -> bytes:
    return base64.b64encode(hashlib.sha1(key + GUID.encode()).digest())


def send_frame(sock, payload: bytes) -> None:
    n = len(payload)
    if n < 126:
        header = bytes([0x81, n])
    elif n < 65536:
        header = bytes([0x81, 126]) + struct.pack(">H", n)
    else:
        header = bytes([0x81, 127]) + struct.pack(">Q", n)
    sock.sendall(header + payload)


def read_frame(sock):
    head = sock.recv(2)
    if len(head) < 2:
        return None
    length = head[1] & 0x7F
    if length == 126:
        length = struct.unpack(">H", sock.recv(2))[0]
    elif length == 127:
        length = struct.unpack(">Q", sock.recv(8))[0]
    mask = sock.recv(4)
    data = b""
    while len(data) < length:
        chunk = sock.recv(length - len(data))
        if not chunk:
            return None
        data += chunk
    if mask:
        data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
    return data


server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("127.0.0.1", port))  # loopback only, like real --headless=new Chrome
server.listen(8)

while True:
    conn, _ = server.accept()
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(65536)
        if not chunk:
            break
        buf += chunk
    if not buf:
        conn.close()
        continue
    head, _, _rest = buf.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    request = lines[0].decode()
    headers = {}
    for l in lines[1:]:
        if b":" in l:
            k, v = l.split(b":", 1)
            headers[k.decode().strip().lower()] = v.strip().decode()
    if headers.get("upgrade", "").lower() == "websocket":
        with open(os.path.join(profile, "seen-host"), "w") as fh:
            fh.write(headers.get("host", ""))
        conn.sendall(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
            b"Connection: Upgrade\r\n"
            b"Sec-WebSocket-Accept: " + accept_key(headers["sec-websocket-key"].encode()) + b"\r\n\r\n"
        )
        frame = read_frame(conn)
        while frame is not None:
            try:
                message = json.loads(frame.decode())
            except ValueError:
                message = None
            if message is not None and "id" in message:
                send_frame(
                    conn,
                    json.dumps({"id": message["id"], "result": {"ok": True, "echo": message}}).encode(),
                )
            frame = read_frame(conn)
        conn.close()
    else:
        path = request.split(" ", 2)[1]
        if path == "/json/version":
            body = json.dumps(VERSION).encode()
        elif path in ("/json", "/json/list"):
            body = json.dumps(
                [
                    {
                        "id": "page1",
                        "type": "page",
                        "url": "about:blank",
                        "webSocketDebuggerUrl": f"ws://127.0.0.1:{port}/devtools/page/page1",
                    }
                ]
            ).encode()
        else:
            body = b"{}"
        conn.sendall(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=UTF-8\r\n"
            b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
        )
        conn.close()
"""

#: A launch that holds the profile (and its `SingletonLock`) but never serves
#: CDP — the stuck browser a failed start leaves behind.
FAKE_STUCK_CHROME = r"""#!/usr/bin/env python3
import os
import sys
import time

def flag(name):
    for i, a in enumerate(sys.argv):
        if a == name:
            return sys.argv[i + 1]
        if a.startswith(name + "="):
            return a.split("=", 1)[1]
    raise SystemExit(f"fake stuck chrome: missing {name}")

profile = flag("--user-data-dir")
os.makedirs(profile, exist_ok=True)
open(os.path.join(profile, "SingletonLock"), "w").write(str(os.getpid()))
open(os.path.join(profile, ".singleton-pid"), "w").write(str(os.getpid()))
print("stuck", flush=True)
while True:
    time.sleep(3600)
"""

#: A launch that dies at boot, leaving a real cause in the launch log.
FAKE_FAIL_CHROME = r"""#!/usr/bin/env python3
import sys

sys.stderr.write("fake chrome: simulated boot failure: /dev/shm exhausted (test)\n")
sys.exit(1)
"""


class _Store:
    """The one store method the tool surface may touch: `add_event`."""

    def __init__(self) -> None:
        self.events: list[tuple[str, Any, dict[str, Any]]] = []

    async def add_event(self, attempt_id: str, kind: Any, payload: dict[str, Any]) -> None:
        self.events.append((attempt_id, kind, payload))


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _bridge_ip() -> str | None:
    """Find an assignable second local IPv4 address without sending packets."""
    candidates = subprocess.run(["hostname", "-i"], capture_output=True, text=True).stdout.split()
    # UDP connect selects a route locally; no data is sent to this documentation IP.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as route:
        try:
            route.connect(("192.0.2.1", 9))
            candidates.append(route.getsockname()[0])
        except OSError:
            pass
    for address in candidates:
        if address in {"0.0.0.0", "127.0.0.1", "255.255.255.255"}:
            continue
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                probe.bind((address, 0))
            return address
        except OSError:
            continue
    return None


def _second_local_ip() -> str | None:
    """A local address that is *not* 127.0.0.1, for the relay to bind.

    The pod's bridge IP in production; the host's primary address on a laptop;
    `127.0.0.2` on Linux when nothing else exists (the whole 127/8 is local).
    """
    ip = _bridge_ip()
    if ip:
        return ip
    try:
        s = socket.socket()
        s.bind(("127.0.0.2", 0))
        s.close()
        return "127.0.0.2"
    except OSError:
        return None


def _write_executable(path: Path, source: str) -> Path:
    path.write_text(source, encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _start_relay(port: int, listen_ip: str) -> subprocess.Popen:
    """Run the *shipped* relay source as a real process on `listen_ip:port`."""
    proc = subprocess.Popen(
        [sys.executable, "-c", ops.CDP_RELAY_SOURCE, str(port), listen_ip],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    line = proc.stdout.readline()
    assert proc.poll() is None and f"cdp-relay: {listen_ip}:{port}" in line, f"relay died: {line}"
    return proc


def _http_get_json(url: str, *, timeout: float = 3.0) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode())


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise AssertionError("connection closed mid-frame")
        data += chunk
    return data


def _ws_round_trip(host: str, port: int, payload: bytes, *, idle_s: float = 0) -> dict:
    """One websocket session through the relay: handshake plus a CDP echo."""
    key = base64.b64encode(os.urandom(16)).decode()
    with socket.create_connection((host, port), timeout=5) as sock:
        request = (
            f"GET /devtools/browser/fake HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "\r\n"
        ).encode()
        sock.sendall(request)
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise AssertionError("relay closed during the websocket handshake")
            buf += chunk
        head, _, _leftover = buf.partition(b"\r\n\r\n")
        status = head.decode().splitlines()[0]
        assert " 101 " in status, status
        expected = base64.b64encode(hashlib.sha1((key + _WS_GUID).encode()).digest()).decode()
        assert expected in head.decode(), "Sec-WebSocket-Accept mismatch after the relay"
        time.sleep(idle_s)
        # Clients must mask (RFC 6455 §5.3); the relay must pass the frame through.
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        sock.sendall(bytes([0x81, 0x80 | len(payload)]) + mask + masked)
        head2 = _recv_exact(sock, 2)
        length = head2[1] & 0x7F
        if length == 126:
            length = struct.unpack(">H", _recv_exact(sock, 2))[0]
        elif length == 127:
            length = struct.unpack(">Q", _recv_exact(sock, 8))[0]
        return json.loads(_recv_exact(sock, length))


def _launch_count(profile: Path) -> int:
    file = profile.parent / (profile.name + ".launches")
    if not file.exists():
        return 0
    return file.read_text(encoding="utf-8").count("launched")


@pytest.fixture
def pod_ctx(tmp_path: Path) -> Any:
    """A `ToolContext` without a container: `run_cmd` runs the real pod
    commands with the host's bash, on a free port and under `tmp_path`."""
    port = _free_port()
    ip = _bridge_ip()
    profile = tmp_path / "profile"
    _write_executable(tmp_path / "fake_chrome.py", FAKE_CHROME)
    stuck = _write_executable(tmp_path / "fake_stuck_chrome.py", FAKE_STUCK_CHROME)
    fail = _write_executable(tmp_path / "fake_fail_chrome.py", FAKE_FAIL_CHROME)
    ctx = SimpleNamespace(
        ctx=ToolContext(store=_Store(), attempt_id="boot.1", workdir=tmp_path),
        port=port,
        bridge_ip=ip,
        profile=profile,
        tmp=tmp_path,
        stuck=stuck,
        fail=fail,
    )
    return ctx


@pytest.fixture(autouse=True)
def _pod_constants(pod_ctx: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> Any:
    for name, value in {
        "CDP_PORT": pod_ctx.port,
        "CDP_READY_TIMEOUT_S": 6.0,
        "BROWSER_PROFILE": str(pod_ctx.profile),
        "BROWSER_LOG": str(pod_ctx.tmp / "browser.log"),
        "BROWSER_PID": str(pod_ctx.tmp / "browser.pid"),
        "RELAY_LOG": str(pod_ctx.tmp / "relay.log"),
        "RELAY_PID": str(pod_ctx.tmp / "relay.pid"),
        "POD_CHROME_GLOBS": (str(pod_ctx.tmp / "fake_chrome.py"),),
    }.items():
        monkeypatch.setattr(ops, name, value)
    try:
        yield
    finally:
        # Bounded teardown of everything the test may have started.
        for pidfile in (pod_ctx.tmp / "browser.pid", pod_ctx.tmp / "relay.pid"):
            try:
                os.kill(int(pidfile.read_text().strip()), signal.SIGKILL)
            except (OSError, ValueError):
                pass
        subprocess.run(
            ["pkill", "-9", "-f", f"user-data-dir={pod_ctx.profile}"],
            capture_output=True,
        )
        time.sleep(0.2)


# ---------------------------------------------------------------- the relay


def test_relay_reaches_a_loopback_only_cdp_endpoint_over_a_second_address() -> None:
    """The reported defect and its fix, in one geometry.

    Before: CDP answers on 127.0.0.1 and refuses on the bridge address. After:
    the relay makes the bridge address answer, with the debugger URLs rewritten
    to where the client can actually reach them.
    """
    ip = _second_local_ip()
    if ip is None:
        pytest.skip("no non-127.0.0.1 local address to stand in for the pod's bridge IP")
    port = _free_port()

    with tempfile.TemporaryDirectory() as raw:
        profile = Path(raw) / "profile"
        chrome_path = _write_executable(Path(raw) / "fake_chrome.py", FAKE_CHROME)
        chrome = subprocess.Popen(
            [str(chrome_path), f"--remote-debugging-port={port}", f"--user-data-dir={profile}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 10
            while not _port_open("127.0.0.1", port) and time.monotonic() < deadline:
                time.sleep(0.1)
            assert _port_open("127.0.0.1", port), "fake chrome did not start"

            # The bug as reported: loopback answers, the second address refuses.
            version = _http_get_json(f"http://127.0.0.1:{port}/json/version")
            assert version["webSocketDebuggerUrl"] == f"ws://127.0.0.1:{port}/devtools/browser/fake"
            assert not _port_open(ip, port), "expected the loopback-only endpoint to be unreachable"

            relay = _start_relay(port, ip)
            try:
                # Host-to-pod reachability through the supported transport.
                version = _http_get_json(f"http://{ip}:{port}/json/version")
                assert version["webSocketDebuggerUrl"] == f"ws://{ip}:{port}/devtools/browser/fake"
                targets = _http_get_json(f"http://{ip}:{port}/json")
                assert all(t["webSocketDebuggerUrl"].startswith(f"ws://{ip}:{port}/") for t in targets)
                # The websocket itself round-trips byte-exact through the relay,
                # and Chromium saw its own loopback Host, not the client's.
                reply = _ws_round_trip(ip, port, b'{"id": 7, "method": "Browser.getVersion"}')
                assert reply["id"] == 7
                assert reply["result"]["ok"] is True
                assert reply["result"]["echo"]["method"] == "Browser.getVersion"
                after_idle = _ws_round_trip(ip, port, b'{"id": 8, "method": "Browser.getVersion"}', idle_s=5.2)
                assert after_idle["id"] == 8
                assert (profile / "seen-host").read_text() == f"127.0.0.1:{port}"
            finally:
                relay.kill()
                relay.wait(timeout=5)
        finally:
            chrome.kill()
            chrome.wait(timeout=5)


def test_relay_keeps_loopback_urls_for_pod_local_clients() -> None:
    """A client that presents its loopback Host keeps loopback URLs.

    The rewrite target is the address the client dialed as, so a pod-local
    caller is not pointed at a bridge IP it did not ask for.
    """
    ip = _second_local_ip()
    if ip is None:
        pytest.skip("no non-127.0.0.1 local address to stand in for the pod's bridge IP")
    port = _free_port()

    with tempfile.TemporaryDirectory() as raw:
        profile = Path(raw) / "profile"
        chrome_path = _write_executable(Path(raw) / "fake_chrome.py", FAKE_CHROME)
        chrome = subprocess.Popen(
            [str(chrome_path), f"--remote-debugging-port={port}", f"--user-data-dir={profile}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 10
        while not _port_open("127.0.0.1", port) and time.monotonic() < deadline:
            time.sleep(0.1)
        assert _port_open("127.0.0.1", port), "fake chrome did not start"
        relay = _start_relay(port, ip)
        try:
            assert _port_open(ip, port)
            with socket.create_connection((ip, port), timeout=5) as sock:
                request = (f"GET /json/version HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n").encode()
                sock.sendall(request)
                buf = b""
                while b"\r\n\r\n" not in buf:
                    chunk = sock.recv(4096)
                    if not chunk:
                        raise AssertionError("relay closed the connection")
                    buf += chunk
                _head, sep, body = buf.partition(b"\r\n\r\n")
                assert sep
                assert _head.startswith(b"HTTP/1.1 200 ")
                if b"Content-Length" in _head:
                    length = int(re.search(rb"Content-Length: (\d+)", _head).group(1))
                    while len(body) < length:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        body += chunk
            assert json.loads(body.decode())["webSocketDebuggerUrl"] == (f"ws://127.0.0.1:{port}/devtools/browser/fake")
        finally:
            relay.kill()
            relay.wait(timeout=5)
            chrome.kill()
            chrome.wait(timeout=5)


def test_shipped_relay_command_carries_the_same_source_the_tests_run() -> None:
    cmd = ops.pod_relay_command(ops.CDP_PORT, address="192.0.2.2")
    match = re.search(r'b"([A-Za-z0-9+/=]+)"', cmd)
    assert match, "no base64 payload in the relay command"
    assert base64.b64decode(match.group(1)).decode() == ops.CDP_RELAY_SOURCE


@pytest.mark.parametrize("address", ["0.0.0.0", "255.255.255.255", "224.0.0.1", "$(false)"])
def test_relay_requires_a_single_literal_interface(address):
    with pytest.raises(ValueError):
        ops.pod_relay_command(address=address)


def test_relay_source_is_stdlib_only() -> None:
    allowed = {"contextlib", "socket", "sys", "threading"}
    imports = set(re.findall(r"^(?:import|from)\s+([a-zA-Z_][a-zA-Z0-9_]*)", ops.CDP_RELAY_SOURCE, flags=re.M))
    assert imports, "the relay source lost its imports"
    assert imports <= allowed, f"non-stdlib import in the pod relay: {imports - allowed}"


def test_commands_publish_nothing_widen_nothing_carry_no_secrets() -> None:
    # Explicit port: the default argument binds at def time, before the
    # fixture's monkeypatch.
    for cmd in (
        ops.pod_launch_command(ops.CDP_PORT),
        ops.pod_relay_command(ops.CDP_PORT, address="192.0.2.2"),
        ops.pod_recover_command(),
        ops.pod_teardown_command(),
    ):
        assert "docker" not in cmd, "the pod commands must not address docker"
        assert not re.search(r"(^|\s)-p\s*\d+:\d+", cmd), "no published ports"
        assert "--network" not in cmd, "no network changes"
        for secret in ("GITEA_TOKEN", "FLEET_PG_URL", "FLEET_ADMIN_TOKEN", "FLEET_MCP_TOKEN"):
            assert secret not in cmd

    launch = ops.pod_launch_command(ops.CDP_PORT)
    for flag in (
        "--headless=new",
        "--no-sandbox",
        "--disable-gpu",
        "--disable-dev-shm-usage",
        "--remote-allow-origins=*",
        f"--remote-debugging-port={ops.CDP_PORT}",
        f"--user-data-dir={ops.BROWSER_PROFILE}",
    ):
        assert flag in launch, f"chrome lost {flag}"
    # The import-time `CHROME_FLAGS` constant keeps the fixed flags (the port
    # and profile are the only two that vary per deployment).
    for flag in (
        "--headless=new",
        "--no-sandbox",
        "--disable-gpu",
        "--disable-dev-shm-usage",
        "--remote-allow-origins=*",
        "--remote-debugging-address=0.0.0.0",
    ):
        assert flag in ops.CHROME_FLAGS

    # The recovery kill is scoped to our own profile — never `pkill chrome`.
    recover = ops.pod_recover_command()
    assert f"user-data-dir=[/]{ops.BROWSER_PROFILE[1:]}" in recover
    assert "pkill chrome" not in recover and "pgrep chrome" not in recover


# --------------------------------------------------------------- the policy


async def test_no_pod_with_sandbox_require_is_refused(tmp_path: Path) -> None:
    """The read-only/workflow refusal is preserved: no pod, policy on -> no browser."""
    ctx = ToolContext(store=_Store(), attempt_id="boot.2", workdir=tmp_path, sandbox_required=True)
    with pytest.raises(ToolError, match="refused: sandbox.require"):
        await ops.session_for(ctx)


@pytest.mark.parametrize("connected,page_closed", [(False, False), (True, True)])
async def test_cached_dead_session_is_reconnected(monkeypatch, tmp_path, connected, page_closed):
    from unittest.mock import AsyncMock

    ctx = ToolContext(store=_Store(), attempt_id="dead-cache", workdir=tmp_path, sandbox_container="test-pod")
    stale = SimpleNamespace(
        browser=SimpleNamespace(is_connected=lambda: connected),
        page=SimpleNamespace(is_closed=lambda: page_closed),
        close=AsyncMock(),
    )
    fresh = SimpleNamespace(where="pod", endpoint="http://192.0.2.2:9222")
    ops._SESSIONS[ctx.attempt_id] = stale
    connect = AsyncMock(return_value=fresh)
    monkeypatch.setattr(ops, "_require_playwright", lambda: "test-driver")
    monkeypatch.setattr(ops, "ensure_pod_cdp", AsyncMock(return_value=fresh.endpoint))
    monkeypatch.setattr(ops, "_connect", connect)
    try:
        assert await ops.session_for(ctx) is fresh
        stale.close.assert_awaited_once()
        connect.assert_awaited_once_with(fresh.endpoint, "test-driver", where="pod")
        assert ops._SESSIONS[ctx.attempt_id] is fresh
    finally:
        ops._SESSIONS.pop(ctx.attempt_id, None)


# ------------------------------------------------------------- the lifecycle


async def test_repeated_open_reuses_the_running_browser(pod_ctx: SimpleNamespace) -> None:
    if pod_ctx.bridge_ip is None:
        pytest.skip("no pod-bridge-like address on this host")
    endpoint = f"http://{pod_ctx.bridge_ip}:{pod_ctx.port}"
    assert await ops.ensure_pod_cdp(pod_ctx.ctx, endpoint=endpoint) == endpoint
    assert _launch_count(pod_ctx.profile) == 1
    browser_pid = (pod_ctx.tmp / "browser.pid").read_text().strip()
    relay_pid = (pod_ctx.tmp / "relay.pid").read_text().strip()

    # A second open must not launch a second browser onto the live profile.
    assert await ops.ensure_pod_cdp(pod_ctx.ctx, endpoint=endpoint) == endpoint
    assert _launch_count(pod_ctx.profile) == 1
    assert (pod_ctx.tmp / "browser.pid").read_text().strip() == browser_pid
    assert (pod_ctx.tmp / "relay.pid").read_text().strip() == relay_pid
    assert _port_open(pod_ctx.bridge_ip, pod_ctx.port)


async def test_close_reopen_recovers_a_killed_browser(pod_ctx: SimpleNamespace) -> None:
    """SIGKILL leaves the `SingletonLock` behind; the reopen must clean it.

    A naive relaunch would stack a second process that refuses to start on the
    locked profile, and CDP would stay dead.
    """
    if pod_ctx.bridge_ip is None:
        pytest.skip("no pod-bridge-like address on this host")
    endpoint = f"http://{pod_ctx.bridge_ip}:{pod_ctx.port}"
    await ops.ensure_pod_cdp(pod_ctx.ctx, endpoint=endpoint)
    browser_pid = int((pod_ctx.tmp / "browser.pid").read_text().strip())
    os.kill(browser_pid, signal.SIGKILL)
    deadline = time.monotonic() + 5
    while _port_open("127.0.0.1", pod_ctx.port) and time.monotonic() < deadline:
        await asyncio.sleep(0.1)
    assert not _port_open("127.0.0.1", pod_ctx.port), "killed browser still serving"

    await ops.ensure_pod_cdp(pod_ctx.ctx, endpoint=endpoint)
    assert _launch_count(pod_ctx.profile) == 2
    assert (pod_ctx.tmp / "browser.pid").read_text().strip() != str(browser_pid)
    assert _port_open(pod_ctx.bridge_ip, pod_ctx.port)


async def test_a_stuck_browser_is_recovered_rather_than_stacked(pod_ctx: SimpleNamespace) -> None:
    """A live launch that serves no CDP owns the profile; recover it, don't stack.

    This is the exact nightly failure: the original Chrome is alive, a new
    launch dies on `SingletonLock`, and the endpoint never answers.
    """
    if pod_ctx.bridge_ip is None:
        pytest.skip("no pod-bridge-like address on this host")
    endpoint = f"http://{pod_ctx.bridge_ip}:{pod_ctx.port}"
    stuck = subprocess.Popen(
        [str(pod_ctx.stuck), f"--user-data-dir={pod_ctx.profile}", f"--remote-debugging-port={pod_ctx.port}"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5
        while not (pod_ctx.profile / "SingletonLock").exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        assert (pod_ctx.profile / "SingletonLock").exists(), "stuck chrome never locked the profile"
        assert not _port_open("127.0.0.1", pod_ctx.port)

        await ops.ensure_pod_cdp(pod_ctx.ctx, endpoint=endpoint)
        assert _launch_count(pod_ctx.profile) == 1, "a stacked launch was attempted"
        stuck.wait(timeout=10)
        assert stuck.returncode is not None, "the stuck browser was never killed"
        assert _port_open(pod_ctx.bridge_ip, pod_ctx.port)
    finally:
        if stuck.poll() is None:
            stuck.kill()
            stuck.wait(timeout=5)


async def test_failed_bootstrap_reports_the_real_cause_and_cleans_up(pod_ctx: SimpleNamespace) -> None:
    monkeypatched_globs = (str(pod_ctx.fail),)
    original = ops.POD_CHROME_GLOBS
    ops.POD_CHROME_GLOBS = monkeypatched_globs
    try:
        if pod_ctx.bridge_ip is None:
            pytest.skip("no pod-bridge-like address on this host")
        endpoint = f"http://{pod_ctx.bridge_ip}:{pod_ctx.port}"
        with pytest.raises(ToolError, match="simulated boot failure"):
            await ops.ensure_pod_cdp(pod_ctx.ctx, endpoint=endpoint)
        # Bounded cleanup: no profile, no launch recorded, relay torn down.
        assert not pod_ctx.profile.exists(), "the profile was left behind"
        assert _launch_count(pod_ctx.profile) == 0
        assert not _port_open("127.0.0.1", pod_ctx.port)
        assert not _port_open(pod_ctx.bridge_ip, pod_ctx.port)
    finally:
        ops.POD_CHROME_GLOBS = original


async def test_missing_chromium_is_reported_and_cleaned_up(pod_ctx: SimpleNamespace) -> None:
    if pod_ctx.bridge_ip is None:
        pytest.skip("no pod-bridge-like address on this host")
    endpoint = f"http://{pod_ctx.bridge_ip}:{pod_ctx.port}"
    original = ops.POD_CHROME_GLOBS
    ops.POD_CHROME_GLOBS = (str(pod_ctx.tmp / "no-such-browser"),)
    try:
        with pytest.raises(ToolError, match="no chromium under /usr/local/ms-playwright"):
            await ops.ensure_pod_cdp(pod_ctx.ctx, endpoint=endpoint)
        # The relay this bootstrap started is torn down again.
        assert not _port_open(pod_ctx.bridge_ip, pod_ctx.port)
    finally:
        ops.POD_CHROME_GLOBS = original


async def test_relay_command_is_idempotent(pod_ctx: SimpleNamespace) -> None:
    if pod_ctx.bridge_ip is None:
        pytest.skip("no pod-bridge-like address on this host")
    first = await pod_ctx.ctx.run_cmd(ops.pod_relay_command(pod_ctx.port, address=pod_ctx.bridge_ip))
    assert first.ok, first.text
    assert "serving" in first.out
    pid1 = (pod_ctx.tmp / "relay.pid").read_text().strip()

    second = await pod_ctx.ctx.run_cmd(ops.pod_relay_command(pod_ctx.port, address=pod_ctx.bridge_ip))
    assert second.ok, second.text
    assert "already serving" in second.out
    pid2 = (pod_ctx.tmp / "relay.pid").read_text().strip()
    assert pid1 == pid2, "a second relay was stacked on the first"


async def test_tear_down_command_stops_relay_and_browser(pod_ctx: SimpleNamespace) -> None:
    if pod_ctx.bridge_ip is None:
        pytest.skip("no pod-bridge-like address on this host")
    relay = await pod_ctx.ctx.run_cmd(ops.pod_relay_command(pod_ctx.port, address=pod_ctx.bridge_ip))
    assert relay.ok, relay.text
    launch = await pod_ctx.ctx.run_cmd(ops.pod_launch_command(pod_ctx.port))
    assert launch.ok, launch.text
    deadline = time.monotonic() + 10
    while not _port_open(pod_ctx.bridge_ip, pod_ctx.port) and time.monotonic() < deadline:
        await asyncio.sleep(0.25)
    assert _port_open(pod_ctx.bridge_ip, pod_ctx.port), "browser never came up"

    result = await pod_ctx.ctx.run_cmd(ops.pod_teardown_command())
    assert result.ok, result.text
    deadline = time.monotonic() + 5
    while _port_open(pod_ctx.bridge_ip, pod_ctx.port) and time.monotonic() < deadline:
        await asyncio.sleep(0.25)
    assert not _port_open(pod_ctx.bridge_ip, pod_ctx.port), "the relay survived the teardown"
    assert not _port_open("127.0.0.1", pod_ctx.port), "the browser survived the teardown"
    assert not pod_ctx.profile.exists()
    assert not (pod_ctx.tmp / "relay.pid").exists()


async def test_browser_close_issues_the_pod_tear_down(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`browser.close` on a pod session runs the bounded teardown in the pod."""
    ctx = ToolContext(store=_Store(), attempt_id="boot.3", workdir=tmp_path, sandbox_container="browsertest-pod")
    seen: list[str] = []

    async def fake_run_cmd(cmd: str, **_kw: Any) -> CmdResult:
        seen.append(cmd if isinstance(cmd, str) else " ".join(str(c) for c in cmd))
        return CmdResult(code=0, out="", err="")

    monkeypatch.setattr(ctx, "run_cmd", fake_run_cmd)

    class _Noop:
        async def close(self) -> None:
            return None

        async def stop(self) -> None:
            return None

    session = ops.BrowserSession(
        playwright=_Noop(), browser=_Noop(), context=_Noop(), page=_Noop(), where="pod", endpoint="http://x:9222"
    )
    ops._SESSIONS[ctx.attempt_id] = session
    try:
        result = await ops.browser_close(ctx, {})
    finally:
        ops._SESSIONS.pop(ctx.attempt_id, None)
    assert result["closed"] is True
    # Exactly one pod command, and it is the bounded teardown.
    assert seen == [ops.pod_teardown_command()], "browser.close must run the pod teardown"
