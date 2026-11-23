"""`browser.*` — driving a real browser against a real app (docs/AUTOMATIONS.md §5.4).

The `uitest` automation exists because a UI suite that only asserts on the DOM
of a component test tells you nothing about whether a person can sign in to
Corner this morning. So these tools drive a browser, and the question that
shapes the module is *where that browser runs*.

**It runs in the pod.** The tool handlers are host-side — fleet-mcp moved there
with #51 — but the browser process itself is launched inside the attempt's
container with `docker exec`, and driven from here over the Chrome DevTools
Protocol. Three reasons, in order of weight:

1. **Egress.** `sandbox.py` states what a pod may reach as an iptables policy on
   the pods' bridge. A browser on the *node* is outside that policy entirely: it
   would reach prod, Postgres, MinIO, Neo4j and the Proxmox host, and the
   allowlist a workflow declares (`pod.egress`) would be decoration. In the pod
   the policy is the thing that decides, which is the point of having one.
2. **Chromium is already there.** #137 put Playwright's Chromium in
   `deploy/pod/Dockerfile` at `/usr/local/ms-playwright`, pinned to corner's own
   `@playwright/test` version. The node has no browser and should not grow one.
3. **It dies with the pod.** A browser is a long-lived process holding memory
   and sockets; leaking one on the node per failed attempt is how a node ends up
   with forty of them. The container is the reaper.

What stays host-side is the *client*: the Playwright driver, the page object,
the screenshot write. That is one implementation of every tool, and the only
thing that differs between a sandboxed attempt and an unsandboxed one is how
the browser is obtained — `connect_over_cdp` to the pod, or `launch()` here when
there is no pod (a dev box, and the integration test in `tests/`). Everything
below the connection is identical, which is why the local test exercises the
real code path rather than a mock of it.

**The browser only listens on loopback, and a relay publishes it.** Chromium in
`--headless=new` serves the DevTools Protocol on `127.0.0.1` and ignores
`--remote-debugging-address` (fleet#343: `/proc/net/tcp` in a live pod showed
only the loopback bind, and the host-side client spent 45 s on a
`/json/version` timeout for it). `ensure_pod_cdp` therefore runs
`CDP_RELAY_SOURCE` inside the pod — a small standard-library TCP relay on the
pod's bridge IP that forwards to loopback, rewrites the request `Host` to
`127.0.0.1:{CDP_PORT}`, and rewrites the loopback `webSocketDebuggerUrl`
values in CDP JSON responses back to the address the client presented, so
Playwright's websocket lands where it can. It listens on the bridge interface
only (the port is still not published, and the pod network is still the only
path to it), and the whole lifecycle is idempotent: an answering CDP endpoint
is reused, a stuck or dead launch is killed and its profile cleaned before
exactly one fresh start (no stacked launches, no stale `SingletonLock`), and a
failed bootstrap reports its real cause from the launch log and tears down
what it started.

One browser, one context, one page, per attempt: a suite that signs in once and
then walks fifteen scenarios needs the session cookie to survive between tool
calls, and a fresh context per call would sign in fifteen times.
"""

from __future__ import annotations

import asyncio
import importlib.util
import logging
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from ipaddress import IPv4Address
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit, urlunsplit

from fleet.ci_runs import mask
from fleet.mcp_tools.context import ESCAPE_PATTERN, FenceError, ToolContext, ToolError
from fleet.mcp_tools.exec_ops import EV_SCREENSHOT

log = logging.getLogger("fleet.mcp.browser")

#: Port the pod's Chromium serves the DevTools Protocol on. Fixed rather than
#: allocated: it is reachable only on the pods' bridge, one browser per pod.
CDP_PORT = 9222
#: How long to wait for that browser to answer `/json/version` after launch.
CDP_READY_TIMEOUT_S = 45.0
#: Where the pod's browser keeps its profile, its log and its pid file. A
#: scratch directory under /tmp, deliberately not the workspace: the browser
#: is fleet's, not the attempt's, and a profile is one browser's private state.
BROWSER_PROFILE = "/tmp/fleet-browser"
BROWSER_LOG = "/tmp/fleet-browser.log"
BROWSER_PID = "/tmp/fleet-browser.pid"
#: The relay's own log and pid file, beside the browser's.
RELAY_LOG = "/tmp/fleet-cdp-relay.log"
RELAY_PID = "/tmp/fleet-cdp-relay.pid"
#: Default wall clock for `browser.expect` and for a navigation.
DEFAULT_EXPECT_TIMEOUT_S = 15.0
DEFAULT_NAV_TIMEOUT_S = 45.0
#: Cap on what `browser.text` hands back. A Corner page's full text is tens of
#: kilobytes of map labels; the model needs the assertion, not the DOM.
TEXT_CAP_CHARS = 4096
# Fixed, read-only inspection: innerText omits controls inside open shadow roots
# (including Authentik's stages). Never read input values, even password values.
# Scope, traversal, row count and strings are bounded independently.
VISIBLE_CONTROLS = r"""root => {
    const controls = [], pending = [root];
    let visited = 0, truncated = false;
    const short = value => String(value || '').replace(/\s+/g, ' ').trim().slice(0, 80);
    while (pending.length) {
        const el = pending.pop();
        if (++visited > 2000) { truncated = true; break; }
        if (el.nodeType === Node.ELEMENT_NODE) {
            const style = getComputedStyle(el);
            if (style.display === 'none' || style.visibility === 'hidden') continue;
            if (el.matches('input, button, select, textarea') && el.getClientRects().length) {
                if (controls.length === 20) { truncated = true; break; }
                const row = {tag: el.localName, type: short(el.type), name: short(el.name),
                             disabled: el.matches(':disabled')};
                if (el.localName === 'button') row.text = short(el.innerText);
                controls.push(row);
            }
        }
        // Read open component trees, not unrelated page regions or field values.
        for (const tree of [el, el.shadowRoot]) {
            const children = tree?.children;
            if (children) for (let i = children.length - 1; i >= 0; i--) pending.push(children[i]);
        }
    }
    return {controls, controls_truncated: truncated};
}"""
#: Viewport every scenario runs at, so two screenshots of one screen are
#: comparable and so "the header is cut off" means something.
VIEWPORT = {"width": 1440, "height": 900}

#: Where the pod's Chromium lives (`deploy/pod/Dockerfile`, #137). The full
#: `chrome` build first: `headless_shell` is smaller but has no `--headless=new`
#: code path and renders some CSS differently, and a UI suite that photographs a
#: different browser than the one corner's CI runs is photographing the wrong
#: thing.
POD_CHROME_GLOBS = (
    "/usr/local/ms-playwright/chromium-*/chrome-linux/chrome",
    "/usr/local/ms-playwright/chromium-*/chrome-linux64/chrome",
    "/usr/local/ms-playwright/chromium_headless_shell-*/chrome-linux/headless_shell",
)


def chrome_flags(port: int = CDP_PORT) -> tuple[str, ...]:
    """Flags the pod needs and a desktop does not.

    `--no-sandbox` because the container runs with `--cap-drop ALL
    --security-opt no-new-privileges`, so Chrome's own sandbox cannot install
    itself and the browser exits at start; `--disable-dev-shm-usage` because
    /dev/shm in a container is 64 MB and a map page exhausts it into a renderer
    crash that reads as a blank screenshot. `--remote-debugging-address=0.0.0.0`
    is kept for parity with the existing UI suite, but `--headless=new`
    Chromium ignores it and binds the DevTools endpoint to loopback only —
    which is exactly why the relay exists: the bridge path is
    `CDP_RELAY_SOURCE`, not this flag.
    """
    return (
        "--headless=new",
        "--no-sandbox",
        "--disable-gpu",
        "--disable-dev-shm-usage",
        "--remote-allow-origins=*",
        f"--remote-debugging-port={port}",
        "--remote-debugging-address=0.0.0.0",
        f"--user-data-dir={BROWSER_PROFILE}",
    )


#: The default-port form, kept as a constant because the docs and tests quote it.
CHROME_FLAGS = chrome_flags()

#: The pod-local bridge for the loopback-only CDP endpoint (fleet#343).
#:
#: Chromium in `--headless=new` ignores `--remote-debugging-address` and serves
#: DevTools on `127.0.0.1:{CDP_PORT}` only; the host-side fleet-mcp talks to the
#: pod by its bridge IP and times out. This relay runs *in the pod* on the pod's
#: bridge IP and forwards TCP to loopback. It is a byte pipe with exactly two
#: rewrites, both needed for a client that is not inside the pod:
#:
#: * the request `Host` becomes `127.0.0.1:{port}`, so Chromium sees its own
#:   loopback name whatever address the client dialed;
#: * loopback references in JSON response bodies (`webSocketDebuggerUrl`)
#:   become the address the client presented in `Host`, so Playwright's
#:   websocket connects back through the relay instead of to a loopback that
#:   does not exist on the client's side.
#:
#: Once the websocket upgrade (HTTP 101) is seen, the bytes are untouched.
#: Standard library only, so a host-supplied `python3 -c` is the whole
#: deployment — no image rebuild (the pod image already ships python3). It
#: listens on the pod's bridge interface only: one more listener inside the
#: same network namespace, no published port, no wider egress, no host process.
CDP_RELAY_SOURCE = r"""
import contextlib
import socket
import sys
import threading

port = int(sys.argv[1])
listen_ip = sys.argv[2]
upstream = ("127.0.0.1", port)
loopback_ref = ("127.0.0.1:%d" % port).encode()
local_ref = ("localhost:%d" % port).encode()

listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
try:
    listener.bind((listen_ip, port))
except OSError as exc:
    sys.stderr.write("cdp-relay: cannot bind %s:%d: %s\n" % (listen_ip, port, exc))
    sys.exit(1)
listener.listen(16)
print("cdp-relay: %s:%d -> %s:%d" % (listen_ip, port, upstream[0], upstream[1]), flush=True)


def _split_headers(buf):
    i = buf.find(b"\r\n\r\n")
    if i < 0:
        return None, buf
    return buf[: i + 4], buf[i + 4 :]


def _header_value(hdr, name):
    for line in hdr.split(b"\r\n")[1:]:
        if line.lower().startswith(name):
            return line[len(name):].strip()
    return None


def _header_int(hdr, name):
    value = _header_value(hdr, name + b":")
    return int(value) if value is not None and value.isdigit() else None


def _status(hdr):
    parts = hdr.split(b"\r\n", 1)[0].split(b" ", 2)
    return int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0


def _client_host(hdr):
    host = _header_value(hdr, b"host:")
    if host is None:
        return None
    host = host.decode("ascii", "replace")
    if not host:
        return None
    if ":" not in host:
        host += ":%d" % port
    return host


def _rewrite_request_headers(hdr):
    lines = hdr.split(b"\r\n")
    keep = [l for l in lines[1:] if not l.lower().startswith(b"host:")]
    return b"\r\n".join([lines[0], b"Host: 127.0.0.1:%d" % port] + keep)


def _rewrite_response_body(body, public_host):
    if not public_host:
        return body
    target = public_host.encode("ascii", "replace")
    return body.replace(loopback_ref, target).replace(local_ref, target)


def _update_content_length(hdr, length):
    # The rewrite changes the body length, so the header must follow it.
    out = []
    for line in hdr.split(b"\r\n"):
        if line.lower().startswith(b"content-length:"):
            out.append(b"Content-Length: " + str(length).encode())
        else:
            out.append(line)
    return b"\r\n".join(out)


def _pipe(src, dst, direction, shared):
    # One direction of one connection: header-rewriting until it is raw.
    # (A comment, not a docstring: this source is embedded in a triple-quoted
    # string in browser_ops and ships base64-encoded into the pod.)
    #
    # The buffer is always drained before blocking on recv: a DevTools
    # response arrives in one read and the server closes right after, so a
    # pipe that recvs first would hand the client a body with no headers.
    buf = b""
    mode = "headers"
    remaining = 0
    hold = b""
    try:
        while True:
            while True:
                if mode == "headers":
                    hdr, rest = _split_headers(buf)
                    if hdr is None:
                        break
                    buf = rest
                    if direction == "request":
                        shared["public_host"] = _client_host(hdr)
                        dst.sendall(_rewrite_request_headers(hdr))
                        cl = _header_int(hdr, b"content-length")
                        if cl is not None:
                            mode, remaining = "body", cl
                        else:
                            mode = "raw"
                    else:
                        cl = _header_int(hdr, b"content-length")
                        if _status(hdr) == 101:
                            dst.sendall(hdr)
                            mode = "raw"
                        elif cl is not None:
                            hold, mode, remaining = hdr, "body", cl
                        else:
                            dst.sendall(hdr)
                            mode = "raw"
                    continue
                if mode == "body":
                    if len(buf) < remaining:
                        break
                    if direction == "response":
                        body = buf[:remaining]
                        new_body = _rewrite_response_body(body, shared.get("public_host"))
                        if len(new_body) != len(body):
                            hold = _update_content_length(hold, len(new_body))
                        dst.sendall(hold + new_body)
                    else:
                        dst.sendall(buf[:remaining])
                    buf = buf[remaining:]
                    mode = "raw"
                    continue
                if buf:
                    dst.sendall(buf)
                    buf = b""
                    continue
                break
            data = src.recv(65536)
            if not data:
                if mode == "body" and buf:
                    # The peer closed mid-body: forward what arrived rather
                    # than inventing a complete message out of nothing.
                    if direction == "response":
                        new_body = _rewrite_response_body(buf, shared.get("public_host"))
                        if len(new_body) != len(buf):
                            hold = _update_content_length(hold, len(new_body))
                        dst.sendall(hold + new_body)
                    else:
                        dst.sendall(buf)
                break
            buf += data
    except OSError:
        pass
    finally:
        with contextlib.suppress(OSError):
            dst.shutdown(socket.SHUT_WR)


def _handle(client):
    try:
        up = socket.create_connection(upstream, timeout=5)
    except OSError:
        with contextlib.suppress(OSError):
            client.sendall(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        client.close()
        return
    client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    # The connect deadline must not become a five-second idle deadline on a
    # long-lived CDP websocket while a page or the agent is thinking.
    up.settimeout(None)
    up.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    shared = {"public_host": None}
    a = threading.Thread(target=_pipe, args=(client, up, "request", shared), daemon=True)
    b = threading.Thread(target=_pipe, args=(up, client, "response", shared), daemon=True)
    a.start()
    b.start()
    a.join()
    b.join()
    with contextlib.suppress(OSError):
        client.close()
        up.close()


while True:
    client, _addr = listener.accept()
    threading.Thread(target=_handle, args=(client,), daemon=True).start()
"""


def _relay_b64() -> str:
    import base64  # noqa: PLC0415 - small, and keeps the import off the module top for tests

    return base64.b64encode(CDP_RELAY_SOURCE.encode()).decode()


def pod_relay_command(port: int = CDP_PORT, *, address: str) -> str:
    """`sh -c` run in the pod: make the relay serving, idempotently.

    Already serving (something answers on the bridge IP:port) is left alone;
    otherwise the relay is started detached and its log is reported when it
    failed to come up — a failed bootstrap says why, per the route. The base64
    exists only because the relay is a host-supplied program with quotes in it;
    the payload is exactly `CDP_RELAY_SOURCE`, stdlib only.
    """
    address = str(IPv4Address(address))
    if address in {"0.0.0.0", "255.255.255.255"} or IPv4Address(address).is_multicast:
        raise ValueError("CDP relay requires one explicit pod interface address")
    blob = _relay_b64()
    return (
        f"ip={address}; "
        f'if (exec 3<>"/dev/tcp/${{ip:-0.0.0.0}}/{port}") 2>/dev/null; then '
        f'echo "cdp relay already serving on ${{ip:-0.0.0.0}}:{port}"; '
        "else "
        f'nohup python3 -c \'import base64,sys;exec(base64.b64decode(b"{blob}").decode())\' {port} "$ip" '
        f">{RELAY_LOG} 2>&1 & "
        f"echo $! >{RELAY_PID}; "
        "sleep 0.5; "
        f'if [ -n "$ip" ] && (exec 3<>"/dev/tcp/$ip/{port}") 2>/dev/null; then '
        f'echo "cdp relay serving on $ip:{port} (pid $(cat {RELAY_PID}))"; '
        f'else echo "cdp relay not serving on ${{ip:-0.0.0.0}}:{port}" >&2; '
        f"tail -c 400 {RELAY_LOG} >&2; exit 70; fi; "
        "fi"
    )


def pod_launch_command(port: int = CDP_PORT) -> str:
    """`sh -c` run in the pod: find the browser, start it detached, record its pid.

    Detached on purpose — `docker exec` returns when the shell exits and the
    browser has to outlive it. Its orphan is reaped by the pod's init
    (`sandbox.POD_INIT`), which is why that init is a `wait` loop. The pid file
    is what makes the later kill bounded: exactly the process this launch
    started, no pattern-guessing.
    """
    return (
        "for c in " + " ".join(POD_CHROME_GLOBS) + '; do [ -x "$c" ] && chrome="$c" && break; done; '
        '[ -n "${chrome:-}" ] || { echo "no chromium under /usr/local/ms-playwright" >&2; exit 66; }; '
        f"mkdir -p {BROWSER_PROFILE}; "
        'nohup "$chrome" ' + " ".join(chrome_flags(port)) + f" about:blank >{BROWSER_LOG} 2>&1 & "
        f"echo $! >{BROWSER_PID}; "
        'echo "$chrome"'
    )


#: The default-port launch line, kept for compatibility with the docs.
POD_LAUNCH = pod_launch_command()


def _kill_pattern() -> str:
    """The pgrep/pkill pattern for *this* browser only.

    The `[/]` makes the regex match `/tmp/fleet-browser` while the recover
    command's own command line carries `[/]tmp/...` and does not match itself
    — a bare pattern would let `pkill -f` kill the very shell running the
    recovery. The anchor on our fixed `--user-data-dir` is what keeps it from
    touching anything the agent started.
    """
    return f"user-data-dir=[/]{BROWSER_PROFILE[1:]}"


def pod_recover_command() -> str:
    """`sh -c` run in the pod: make room for one clean launch.

    Kill the previous launch by pid file first, then by the scoped pattern
    (the pid file can be gone while a stuck launch is not), wait for the
    processes to actually exit, and remove the profile so a stale
    `SingletonLock` cannot refuse the next start. Nothing here touches the
    workspace; the profile is the browser's own scratch directory.
    """
    return (
        f'if [ -f {BROWSER_PID} ]; then kill "$(cat {BROWSER_PID})" 2>/dev/null || true; fi; '
        f'pkill -f "{_kill_pattern()}" 2>/dev/null || true; '
        "n=0; "
        f'while pgrep -f "{_kill_pattern()}" >/dev/null 2>&1 && [ "$n" -lt 30 ]; do sleep 0.5; n=$((n+1)); done; '
        f"rm -rf {BROWSER_PROFILE} {BROWSER_PID}; "
        'echo "recovered browser state under ${BROWSER_PROFILE}"'
    )


def pod_teardown_command() -> str:
    """`sh -c` run in the pod: take the relay and every browser remnant down."""
    return (
        f'if [ -f {RELAY_PID} ]; then kill "$(cat {RELAY_PID})" 2>/dev/null || true; fi; '
        f'if [ -f {BROWSER_PID} ]; then kill "$(cat {BROWSER_PID})" 2>/dev/null || true; fi; '
        f'pkill -f "{_kill_pattern()}" 2>/dev/null || true; '
        f"rm -f {RELAY_PID} {RELAY_LOG}; "
        f"rm -rf {BROWSER_PROFILE} {BROWSER_PID}; "
        "echo torn-down"
    )


#: attempt id -> the browser it is driving. One process serves one attempt
#: (`fleet-mcp --http` is started per attempt), so this never grows past one
#: entry in production; it is a dict so a test can drive two contexts.
_SESSIONS: dict[str, BrowserSession] = {}


@dataclass
class BrowserSession:
    """One attempt's browser: the driver, the connection, and the single page."""

    playwright: Any
    browser: Any
    context: Any
    page: Any
    #: `pod` or `host` — reported by every tool so a screenshot is never
    #: ambiguous about which network it was taken from.
    where: str
    endpoint: str = ""

    async def close(self) -> None:
        for closer in (self.context, self.browser):
            try:
                await closer.close()
            except Exception as exc:  # noqa: BLE001 - teardown is best effort
                log.debug("browser teardown: %s", exc)
        try:
            await self.playwright.stop()
        except Exception as exc:  # noqa: BLE001
            log.debug("playwright stop: %s", exc)


# ------------------------------------------------------------------- plumbing


def _require_playwright() -> Any:
    if importlib.util.find_spec("playwright") is None:
        raise ToolError(
            "unavailable: playwright is not installed for fleet-mcp. "
            "`uv sync --extra browser && uv run playwright install chromium` on the node "
            "(the browser itself runs in the pod; this is only the driver)."
        )
    from playwright.async_api import async_playwright  # noqa: PLC0415 - optional dependency

    return async_playwright


async def _pod_address(ctx: ToolContext) -> str:
    """The pod's address on the pods' bridge, per `docker inspect`.

    `on_host` is used the way `git` uses it — the argv is fixed and built here,
    never anything the agent chose — because this asks *docker* about the
    container, and asking from inside the container is not a thing.
    """
    fmt = "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}"
    result = await ctx.run_cmd(
        [ctx.sandbox_docker, "inspect", "-f", fmt, ctx.sandbox_container],
        timeout_s=30,
        on_host=True,
    )
    return next((part for part in result.out.split() if part), "")


async def _wait_for_cdp(endpoint: str, timeout_s: float) -> None:
    """Poll the DevTools endpoint until the browser answers, or say why not."""
    import httpx  # noqa: PLC0415 - already a fleet dependency, imported late to keep startup cheap

    deadline = time.monotonic() + timeout_s
    last = "no response"
    async with httpx.AsyncClient(timeout=5.0) as client:
        while time.monotonic() < deadline:
            try:
                response = await client.get(f"{endpoint}/json/version")
                if response.status_code == 200:
                    return
                last = f"HTTP {response.status_code}"
            except Exception as exc:  # noqa: BLE001 - a browser still starting refuses connections
                last = f"{type(exc).__name__}: {exc}"
            await asyncio.sleep(0.5)
    raise ToolError(f"the pod's browser never answered {endpoint}/json/version within {timeout_s:g}s ({last})")


async def _cdp_up(endpoint: str) -> bool:
    """One quick probe: is CDP answering on `endpoint` right now?"""
    import httpx  # noqa: PLC0415 - see _wait_for_cdp

    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.get(f"{endpoint}/json/version")
            return response.status_code == 200
    except Exception:  # noqa: BLE001 - a refused connection or a timeout is "not up"
        return False


async def _launch_cause(ctx: ToolContext) -> str:
    """The tail of the browser's launch log — the real cause of a dead start."""
    result = await ctx.run_cmd(f"tail -c 400 {BROWSER_LOG} 2>/dev/null || true", timeout_s=30)
    return result.out.strip()[:400] or "(no log)"


async def _bounded_cleanup(ctx: ToolContext) -> None:
    """Tear down everything this bootstrap may have started, best effort.

    Bounded by construction: the command knows only the relay's and the
    browser's own pid files and the fixed profile pattern, so a failed
    bootstrap can at worst clean up after itself.
    """
    try:
        await ctx.run_cmd(pod_teardown_command(), timeout_s=60)
    except Exception as exc:  # noqa: BLE001 - cleanup must never mask the real failure
        log.debug("pod browser cleanup: %s", exc)


async def ensure_pod_cdp(ctx: ToolContext, *, endpoint: str | None = None) -> str:
    """Idempotently make the pod's CDP endpoint answer, and return it.

    The preference order is the lifecycle:

    1. **Reuse.** CDP already answers on the bridge endpoint — a live browser
       from an earlier `browser.open`, a previous `browser.close`/reopen, or a
       restarted fleet-mcp over the same pod. Nothing is launched or killed.
    2. **Restore the relay.** If the endpoint is silent but the relay died
       while its Chromium lived, a fresh relay is all the recovery needs, and
       the second probe reuses that Chromium.
    3. **Recover, then launch exactly one.** A live-but-silent launch owns the
       profile (`SingletonLock`) and a new start would fail on it; a dead one
       leaves the lock stale. The recover command kills the previous launch
       (pid file, then the scoped pattern), waits for it to exit and removes
       the profile, so the next start cannot hit a locked or corrupt profile.
    4. **Report, and clean up, on failure.** A launch that does not answer
       within `CDP_READY_TIMEOUT_S` raises with the real cause from the launch
       log, and `_bounded_cleanup` removes what this bootstrap started.
    """
    if endpoint is None:
        address = await _pod_address(ctx)
        if not address:
            raise ToolError(
                f"the pod {ctx.sandbox_container} has no address on the pods' bridge, "
                "so its browser cannot be reached from the tool server"
            )
        endpoint = f"http://{address}:{CDP_PORT}"

    if await _cdp_up(endpoint):
        log.info("reusing the pod's browser at %s", endpoint)
        return endpoint

    relay = await ctx.run_cmd(pod_relay_command(CDP_PORT, address=urlsplit(endpoint).hostname), timeout_s=60)
    if not relay.ok:
        await _bounded_cleanup(ctx)
        raise ToolError(f"could not start the pod's CDP relay: {relay.text.strip()[:400]}")

    if await _cdp_up(endpoint):
        log.info("relay restored; reusing the pod's browser at %s", endpoint)
        return endpoint

    recover = await ctx.run_cmd(pod_recover_command(), timeout_s=60)
    if not recover.ok:
        log.warning("pod browser recovery reported: %s", recover.text.strip()[:300])
    started = await ctx.run_cmd(pod_launch_command(CDP_PORT), timeout_s=120)
    if not started.ok:
        await _bounded_cleanup(ctx)
        raise ToolError(f"could not start the pod's browser: {started.text.strip()[:400]}")
    try:
        await _wait_for_cdp(endpoint, CDP_READY_TIMEOUT_S)
    except ToolError as exc:
        cause = await _launch_cause(ctx)
        await _bounded_cleanup(ctx)
        raise ToolError(f"{exc}; launch log: {cause}") from exc
    log.info("pod browser ready at %s", endpoint)
    return endpoint


async def _connect(endpoint: str, async_playwright: Any, *, where: str) -> BrowserSession:
    """Attach the driver to an answering CDP endpoint (pod or host browser)."""
    pw = await async_playwright().start()
    try:
        browser = await pw.chromium.connect_over_cdp(endpoint)
        # A CDP-attached Chromium already has a context and a page (`about:blank`
        # from the launch line). Reusing them keeps one browser, one profile —
        # a `new_context()` here would be a second, cookie-less window.
        context = browser.contexts[0] if browser.contexts else await browser.new_context()
        context.set_default_timeout(DEFAULT_EXPECT_TIMEOUT_S * 1000)
        page = context.pages[0] if context.pages else await context.new_page()
        await page.set_viewport_size(VIEWPORT)
    except Exception:
        await pw.stop()
        raise
    return BrowserSession(playwright=pw, browser=browser, context=context, page=page, where=where, endpoint=endpoint)


async def _launch_on_host(async_playwright: Any) -> BrowserSession:
    """The no-pod path: a dev box, and the integration test in `tests/`.

    This is *not* a second implementation of the tools — every handler below
    talks to `session.page` and cannot tell the two apart. It is the fallback
    that exists because an unsandboxed attempt has no container to launch a
    browser in, and because a test that needs a running pod is a test nobody
    runs on a laptop.
    """
    pw = await async_playwright().start()
    try:
        browser = await pw.chromium.launch(args=["--no-sandbox"])
        context = await browser.new_context(viewport=VIEWPORT)
        context.set_default_timeout(DEFAULT_EXPECT_TIMEOUT_S * 1000)
        page = await context.new_page()
    except Exception:
        await pw.stop()
        raise
    return BrowserSession(playwright=pw, browser=browser, context=context, page=page, where="host")


async def session_for(ctx: ToolContext) -> BrowserSession:
    """This attempt's browser, started on first use."""
    existing = _SESSIONS.get(ctx.attempt_id)
    if existing is not None:
        if existing.browser.is_connected() and not existing.page.is_closed():
            return existing
        # A crashed browser leaves the Python session cached. Discard its
        # driver before reusing or recovering the pod's browser transport.
        await close_session(ctx.attempt_id)
    if ctx.sandbox_container:
        # A sandboxed attempt always gets its browser in the pod; the refusal
        # below only exists for the no-pod path, where policy is checked
        # before capability so it reads as a refusal, not a missing driver.
        async_playwright = _require_playwright()
        endpoint = await ensure_pod_cdp(ctx)
        session = await _connect(endpoint, async_playwright, where="pod")
    else:
        if ctx.sandbox_required:
            raise ToolError(
                "refused: sandbox.require is on and this attempt has no pod, so the browser "
                "would run on the fleet node, outside the egress policy entirely"
            )
        async_playwright = _require_playwright()
        session = await _launch_on_host(async_playwright)
    _SESSIONS[ctx.attempt_id] = session
    log.info("browser for %s: %s %s", ctx.attempt_id, session.where, session.endpoint)
    return session


async def close_session(attempt_id: str) -> bool:
    """Tear an attempt's browser down. Idempotent; used by `browser.close`."""
    session = _SESSIONS.pop(attempt_id, None)
    if session is None:
        return False
    await session.close()
    return True


def expand_secrets(ctx: ToolContext, text: str) -> tuple[str, list[str]]:
    """Substitute `$NAME` for the names this workflow's `pod.env` granted.

    This is how a suite signs in without the *model* ever holding a password.
    The tool server is host-side, so it already has fleetd's environment; the
    grant list says which of those names a workflow asked for, and nothing else
    is substitutable — `$PATH`, `$GITEA_TOKEN` and `$HOME` are left as literal
    text in every workflow, because the grant list is what makes a name
    expandable, not the fact that it exists.

    The raw argument is what the `tool.call` event records, so the placeholder
    is what lands in the ledger and the value never does.
    """
    used: list[str] = []
    from fleet.sandbox import ENV_NEVER

    for name in ctx.pod_env:
        if name in ENV_NEVER:
            continue
        token = f"${name}"
        if token not in text:
            continue
        value = os.environ.get(name, "")
        if not value:
            raise ToolError(
                f"unavailable: ${name} is granted to this workflow but is not set on the node — "
                f"set {name} in /opt/fleet/.env and restart fleetd"
            )
        text = text.replace(token, value)
        used.append(name)
    return text, used


#: Query parameter names that carry IdP state. After the sign-in redirect the
#: authorization code lives in the page URL, and every tool result that carries
#: that URL lands in the model's context and the ledger — a working credential
#: the suite must not read (cornerstone/fleet#353). The names are IdP-shaped
#: (Authentik's continuation/consent redirects, SAML); a benign parameter that
#: shares one is a value we can afford to blank.
AUTH_QUERY_PARAMS = frozenset(
    {
        "code",
        "state",
        "token",
        "access_token",
        "id_token",
        "refresh_token",
        "session_id",
        "sid",
        "signature",
        "nonce",
        "samlrequest",
        "samlresponse",
        "assertion",
    }
)


def mask_auth_query(url: str) -> str:
    """Blank the values of auth query params out of `url`.

    The app's own URL otherwise comes back untouched; a URL with no matching
    param is returned byte-for-byte. `SAMLResponse` gets the same treatment as
    `code` and worse — it is a base64 assertion, which in the transcript is
    both a secret and a context bomb. Tokens are rewritten in place (value
    out, `=***` in) so every other parameter keeps its original encoding.
    """
    if not url or "?" not in url:
        return url
    parts = urlsplit(url)
    if not parts.query:
        return url
    changed = False
    tokens: list[str] = []
    for token in parts.query.split("&"):
        key, sep, value = token.partition("=")
        if sep and unquote(key).lower() in AUTH_QUERY_PARAMS and value != "***":
            tokens.append(f"{key}=***")
            changed = True
        else:
            tokens.append(token)
    if not changed:
        return url
    return urlunsplit(parts._replace(query="&".join(tokens)))


def _locator(
    session: BrowserSession, args: Mapping[str, Any], *, required: bool = True, visible: bool = False,
) -> Any:
    """`selector` (CSS/XPath/Playwright) or `text` (visible text), as a locator."""
    selector = str(args.get("selector") or "").strip()
    text = str(args.get("text") or "").strip()
    if selector:
        locator = session.page.locator(selector)
    elif text:
        locator = session.page.get_by_text(text, exact=False)
    else:
        if required:
            raise ToolError("needs a selector or a text to find")
        return None
    if visible:
        # Pick from visible matches before .first; a hidden duplicate must
        # not spend the action timeout while an available control is on screen.
        locator = locator.and_(session.page.locator(":visible"))
    return locator.first


async def _click_locator(session: BrowserSession, args: Mapping[str, Any]) -> Any:
    text = str(args.get("text") or "").strip()
    if not str(args.get("selector") or "").strip() and text:
        # Icon buttons often put their text in a pointerless sibling tooltip.
        # Prefer the actual named control; explicit selectors keep their scope.
        controls = session.page.get_by_role("button", name=text, exact=True).or_(
            session.page.get_by_role("link", name=text, exact=True)
        ).and_(session.page.locator(":visible"))
        if await controls.count():
            return controls.first
    return _locator(session, args, visible=True)


def _timeout_ms(args: Mapping[str, Any], default_s: float) -> float:
    return float(args.get("timeout_s") or default_s) * 1000


# ----------------------------------------------------------------------- tools


async def browser_open(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    url = str(args.get("url") or "").strip()
    if not url:
        raise ToolError("browser.open needs a url")
    session = await session_for(ctx)
    try:
        response = await session.page.goto(url, timeout=_timeout_ms(args, DEFAULT_NAV_TIMEOUT_S), wait_until="load")
        status = response.status if response is not None else None
        title = await session.page.title()
    except Exception as exc:  # noqa: BLE001 - return a bounded, masked browser diagnostic
        raise ToolError(f"browser.open failed: {_short(exc)}") from None
    ctx.note(where=session.where, http_status=status)
    # `session.page.url` is the URL *after* redirects: an auth code returned
    # from the IdP lives in its query string and must not reach the model.
    return {
        "ok": True,
        "url": mask_auth_query(session.page.url),
        "http_status": status,
        "title": title,
        "where": session.where,
    }


async def browser_click(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    session = await session_for(ctx)
    try:
        locator = await _click_locator(session, args)
        await locator.click(timeout=_timeout_ms(args, DEFAULT_EXPECT_TIMEOUT_S))
    except Exception as exc:  # noqa: BLE001 - a missing target is the scenario's answer, not a crash
        raise ToolError(f"browser.click found nothing to click: {_short(exc)}") from exc
    ctx.note(where=session.where)
    return {"ok": True, "url": mask_auth_query(session.page.url), "where": session.where}


async def browser_type(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    text = str(args.get("text") or "")
    if not text:
        raise ToolError("browser.type needs text")
    session = await session_for(ctx)
    locator = _locator(session, args, visible=True)
    value, used = expand_secrets(ctx, text)
    timeout = _timeout_ms(args, DEFAULT_EXPECT_TIMEOUT_S)
    try:
        await locator.fill(value, timeout=timeout)
        if args.get("submit"):
            await locator.press("Enter", timeout=timeout)
    except Exception as exc:  # noqa: BLE001
        raise ToolError(f"browser.type could not reach the field: {_short(exc)}") from exc
    # `used`, never the value: the point of the grant is that the secret is not
    # in the ledger, the transcript or the model's context.
    ctx.note(where=session.where, expanded=used, submitted=bool(args.get("submit")))
    return {"ok": True, "url": mask_auth_query(session.page.url), "expanded": used, "where": session.where}


async def browser_expect(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Wait for text or an element. A miss is a `ToolError` — that is the verdict.

    Deliberately not `{"ok": true, "found": false}`: this tool exists to decide
    whether a scenario passed, the dispatcher records an errored call as
    `ok: false` with the message, and a result the model has to remember to read
    is a result the model forgets to read.
    """
    session = await session_for(ctx)
    locator = _locator(session, args, visible=True)
    timeout = _timeout_ms(args, DEFAULT_EXPECT_TIMEOUT_S)
    what = args.get("selector") or args.get("text")
    try:
        await locator.wait_for(state="visible", timeout=timeout)
    except Exception as exc:  # noqa: BLE001
        where = mask_auth_query(session.page.url)
        detail = f"expect failed: {what!r} was not visible within {timeout / 1000:g}s on {where} ({_short(exc)})"
        raise ToolError(detail) from exc
    ctx.note(where=session.where, found=True)
    return {"ok": True, "found": True, "url": mask_auth_query(session.page.url), "where": session.where}


async def browser_text(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    session = await session_for(ctx)
    locator = _locator(session, args, required=False)
    target = locator if locator is not None else session.page.locator("body")
    try:
        text = await target.inner_text(timeout=_timeout_ms(args, DEFAULT_EXPECT_TIMEOUT_S))
        observed = await target.evaluate(VISIBLE_CONTROLS)
    except Exception as exc:  # noqa: BLE001
        raise ToolError(f"browser.text found nothing to read: {_short(exc)}") from exc
    clipped = text[:TEXT_CAP_CHARS]
    return {
        "ok": True,
        "text": clipped,
        "truncated": len(text) > TEXT_CAP_CHARS,
        **observed,
        "url": mask_auth_query(session.page.url),
        "where": session.where,
    }


async def browser_screenshot(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Photograph the current page (or `url`) into the attempt's artifacts.

    Extends the #97 tool rather than replacing it: `{url, path}` still works and
    still records `screenshot` evidence, because that is the only evidence the
    `ui` change class accepts and a fix pod's prompt tells it to take two.
    """
    rel = str(args.get("path") or "").strip()
    url = str(args.get("url") or "").strip()
    if url and rel and ctx.attempt_id not in _SESSIONS:
        # Preserve the governed one-shot screenshot path used by code workers.
        # Interactive audits use the persistent browser they opened explicitly.
        from fleet.mcp_tools.exec_ops import browser_screenshot as capture_once

        return await capture_once(ctx, args)
    if Path(rel).is_absolute():
        resolved = Path(rel).resolve()
        if not resolved.is_relative_to(ctx.workdir.resolve()):
            raise FenceError(rel, ESCAPE_PATTERN)
        rel = resolved.relative_to(ctx.workdir.resolve()).as_posix()
    if rel:
        # `workdir / rel` is *not* confinement: with an absolute `rel` the join
        # discards the workdir outright, and `../../..` climbs out of it — in
        # both cases the fence never sees the directory actually written to.
        ctx.check_escape([rel])
        ctx.check_fence([rel])
        target = ctx.workdir / rel
        if not ctx.inside_workdir(target):  # a symlinked parent is the last way out
            raise FenceError(rel, ESCAPE_PATTERN)
        target.parent.mkdir(parents=True, exist_ok=True)
    else:
        target = ctx.artifact_path(f"shot-{int(time.time() * 1000)}.png")

    session = await session_for(ctx)
    status: int | None = None
    loaded = not url  # nothing was navigated, so nothing failed to load
    if url:
        response = await session.page.goto(url, timeout=_timeout_ms(args, DEFAULT_NAV_TIMEOUT_S), wait_until="load")
        if response is not None:
            status, loaded = response.status, bool(response.ok)
    full_page = bool(args.get("full_page", True))
    if not ctx.inside_workdir(target):
        raise FenceError(str(target), ESCAPE_PATTERN)
    await session.page.screenshot(path=str(target), full_page=full_page)
    # A 500 page photographs just as well as a working one. `screenshot` is the
    # sole evidence for the `ui` change class, so it records what the browser
    # actually got, not the fact that a PNG exists.
    final_url = mask_auth_query(url or session.page.url)
    await ctx.record_evidence(EV_SCREENSHOT, loaded, str(target), url=final_url, http_status=status)
    ctx.note(path=str(target), http_status=status, loaded=loaded, where=session.where)
    return {
        "ok": True,
        "path": str(target),
        "url": final_url,
        "http_status": status,
        "loaded": loaded,
        "full_page": full_page,
        "where": session.where,
        "evidence": EV_SCREENSHOT,
    }


async def browser_close(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    session = _SESSIONS.get(ctx.attempt_id)
    closed = await close_session(ctx.attempt_id)
    if closed and session is not None and session.where == "pod" and ctx.sandbox_container:
        # Bounded teardown inside the pod: the relay and any remnant of the
        # browser this session started die with the session. Best effort,
        # because the sentinel may destroy the pod before this returns.
        try:
            await ctx.run_cmd(pod_teardown_command(), timeout_s=60)
        except Exception as exc:  # noqa: BLE001 - a close is a close; the log keeps the why
            log.debug("pod browser teardown: %s", exc)
    ctx.note(closed=closed)
    return {"ok": True, "closed": closed}


def _short(exc: Exception) -> str:
    """Keep the reason, masking redirect credentials before truncation."""
    first = str(exc).strip().splitlines()
    if not first:
        return type(exc).__name__

    def masked_url(match: re.Match[str]) -> str:
        try:
            return mask_auth_query(match.group())
        except ValueError:
            return "[invalid URL]"

    return mask(re.sub(r"https?://[^\s\"'<>]+", masked_url, first[0]))[:300]


async def browser_batch(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Run known browser actions sequentially, retaining every governed call."""
    actions = args.get("actions")
    allowed = {"browser.open", "browser.click", "browser.type", "browser.expect", "browser.text"}
    if not isinstance(actions, list) or not actions:
        raise ToolError("browser.batch needs a nonempty actions list")
    for action in actions:
        if (not isinstance(action, dict) or action.get("tool") not in allowed
                or not isinstance(action.get("args", {}), dict)):
            raise ToolError("each batch action needs an allowed browser tool and an args object")
    last: dict[str, Any] = {}
    for index, action in enumerate(actions):
        try:
            # Re-read policy and apply the scenario clock for every action.
            last = await ctx.call(action["tool"], action.get("args", {}))
        except ToolError as exc:
            return {"ok": False, "completed": index, "failed_tool": action["tool"], "error": str(exc)}
        if not last.get("ok", True):
            return {"ok": False, "completed": index, "failed_tool": action["tool"], "result": last}
    return {"ok": True, "completed": len(actions), "result": last}


HANDLERS = {
    "browser.batch": browser_batch,
    "browser.open": browser_open,
    "browser.click": browser_click,
    "browser.type": browser_type,
    "browser.expect": browser_expect,
    "browser.text": browser_text,
    "browser.screenshot": browser_screenshot,
    "browser.close": browser_close,
}

__all__ = [
    "AUTH_QUERY_PARAMS",
    "BROWSER_LOG",
    "BROWSER_PID",
    "BROWSER_PROFILE",
    "CDP_PORT",
    "CDP_RELAY_SOURCE",
    "CHROME_FLAGS",
    "DEFAULT_EXPECT_TIMEOUT_S",
    "HANDLERS",
    "mask_auth_query",
    "POD_CHROME_GLOBS",
    "POD_LAUNCH",
    "RELAY_LOG",
    "RELAY_PID",
    "TEXT_CAP_CHARS",
    "VIEWPORT",
    "BrowserSession",
    "chrome_flags",
    "close_session",
    "ensure_pod_cdp",
    "expand_secrets",
    "pod_launch_command",
    "pod_recover_command",
    "pod_relay_command",
    "pod_teardown_command",
    "session_for",
]
