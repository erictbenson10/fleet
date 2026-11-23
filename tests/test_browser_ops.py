"""`browser.*` against a real browser and a real page (docs/AUTOMATIONS.md §5.4).

Marked `integration` and skipped without Playwright's Chromium, because the
thing under test *is* a browser and a mock of one would only assert that the
mock was called. It runs against a two-page static site served by this file, so
it needs no network, no pod and no app.

What it covers is the half of `browser_ops` that a pod exercises on every
scenario: the session is created once and reused, `expect` fails loudly when
the thing is not there, `type` substitutes a granted secret without putting it
in the result, and `screenshot` lands inside the workspace and records
`screenshot` evidence. The pod-side half — launching Chromium with `docker exec`
and attaching over CDP — is the same code below `session_for` and is not
reachable from a laptop; see the PR's "not verified" list.

    uv sync --extra dev --extra browser && uv run playwright install chromium
"""

from __future__ import annotations

import contextlib
import importlib.util
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from fleet.mcp_tools import ToolContext, ToolError
from fleet.mcp_tools.browser_ops import (
    TEXT_CAP_CHARS,
    browser_click,
    browser_close,
    browser_expect,
    browser_open,
    browser_screenshot,
    browser_text,
    close_session,
)
from fleet.mcp_tools.exec_ops import EV_SCREENSHOT

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(importlib.util.find_spec("playwright") is None, reason="playwright is not installed"),
]

INDEX = """<!doctype html>
<title>Corner UI test fixture</title>
<h1>Corner test page</h1>
<p id="tagline">the map is not here, and that is fine</p>
<label for="who">Who</label>
<input id="who" name="who" />
<button id="go" onclick="document.getElementById('greeting').textContent =
  'hello ' + document.getElementById('who').value">Greet</button>
<p id="greeting"></p>
<a id="next" href="/second.html">second page</a>
"""

SECOND = """<!doctype html>
<title>Second</title>
<h1>Second page</h1>
<p>you clicked through</p>
"""


class _Store:
    """The one store method these handlers touch: `record_evidence` writes one."""

    def __init__(self) -> None:
        self.events: list[tuple[str, Any, dict[str, Any]]] = []

    async def add_event(self, attempt_id: str, kind: Any, payload: dict[str, Any]) -> None:
        self.events.append((attempt_id, kind, payload))


@pytest.fixture
def site(tmp_path_factory: pytest.TempPathFactory) -> Any:
    """A two-page static site on a loopback port, gone at the end of the test."""
    root = tmp_path_factory.mktemp("site")
    (root / "index.html").write_text(INDEX, encoding="utf-8")
    (root / "second.html").write_text(SECOND, encoding="utf-8")
    handler = partial(SimpleHTTPRequestHandler, directory=str(root))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def ctx(tmp_path: Path) -> Any:
    """A tool context with no pod, so the browser is launched here."""
    context = ToolContext(
        store=_Store(),  # type: ignore[arg-type]
        attempt_id="browsertest.1",
        workdir=tmp_path,
        repo="cornerstone/corner",
        issue=1,
        pod_env=("UITEST_PASSWORD",),
    )
    try:
        yield context
    finally:
        import asyncio  # noqa: PLC0415 - teardown only

        with contextlib.suppress(Exception):
            asyncio.get_event_loop().run_until_complete(close_session(context.attempt_id))


async def test_open_expect_type_click_text_screenshot_round_trip(
    ctx: ToolContext, site: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One session, six tools, in the order a scenario actually uses them."""
    monkeypatch.setenv("UITEST_PASSWORD", "hunter2")
    try:
        opened = await browser_open(ctx, {"url": f"{site}/index.html"})
        assert opened["http_status"] == 200
        assert opened["title"] == "Corner UI test fixture"
        assert opened["where"] == "host"

        await browser_expect(ctx, {"text": "Corner test page"})
        await browser_expect(ctx, {"selector": "#tagline"})

        # The pod writes `$UITEST_PASSWORD`; the value is substituted host-side
        # and never appears in the tool's own result.
        typed = await _type(ctx, {"selector": "#who", "text": "$UITEST_PASSWORD"})
        assert typed["expanded"] == ["UITEST_PASSWORD"]
        assert "hunter2" not in repr(typed)

        await browser_click(ctx, {"selector": "#go"})
        await browser_expect(ctx, {"text": "hello hunter2"})

        read = await browser_text(ctx, {"selector": "#greeting"})
        assert read["text"] == "hello hunter2"
        assert not read["truncated"]

        shot = await browser_screenshot(ctx, {"path": "shots/greeting.png", "full_page": False})
        saved = Path(shot["path"])
        assert saved.is_file() and saved.stat().st_size > 0
        assert saved.is_relative_to(ctx.workdir)
        assert shot["evidence"] == EV_SCREENSHOT

        # A click that navigates is still the same session and the same page.
        await browser_click(ctx, {"selector": "#next"})
        await browser_expect(ctx, {"text": "Second page"})
    finally:
        assert (await browser_close(ctx, {}))["closed"] is True


async def test_expect_failing_is_an_error_that_names_what_was_missing(ctx: ToolContext, site: str) -> None:
    """A miss is the scenario's verdict, so it must not read as a pass."""
    try:
        await browser_open(ctx, {"url": f"{site}/index.html"})
        with pytest.raises(ToolError, match="expect failed"):
            await browser_expect(ctx, {"text": "the parcel card", "timeout_s": 1})
    finally:
        await browser_close(ctx, {})


async def test_the_session_is_reused_rather_than_relaunched(ctx: ToolContext, site: str) -> None:
    """Fifteen scenarios share one sign-in; a new context per call would not."""
    from fleet.mcp_tools.browser_ops import session_for  # noqa: PLC0415

    try:
        first = await session_for(ctx)
        await browser_open(ctx, {"url": f"{site}/index.html"})
        assert await session_for(ctx) is first
    finally:
        await browser_close(ctx, {})


async def test_a_screenshot_outside_the_workspace_is_refused(ctx: ToolContext, site: str) -> None:
    """`workdir / "/etc/x.png"` is `/etc/x.png` — the join is not confinement."""
    for path in ("/tmp/fleet-escape.png", "../../escape.png", "shots/../../escape.png"):
        with pytest.raises(ToolError, match="forbidden_path"):
            await browser_screenshot(ctx, {"path": path})
    assert not Path("/tmp/fleet-escape.png").exists()


async def test_screenshot_without_a_path_lands_in_the_attempt_artifacts(ctx: ToolContext, site: str) -> None:
    try:
        await browser_open(ctx, {"url": f"{site}/index.html"})
        shot = await browser_screenshot(ctx, {})
        assert Path(shot["path"]).parent == ctx.workdir / ".fleet" / "artifacts"
        evidence = [p for _, _, p in ctx.store.events if p.get("type") == EV_SCREENSHOT]  # type: ignore[union-attr]
        assert evidence and evidence[-1]["ok"] is True
    finally:
        await browser_close(ctx, {})


async def test_text_is_capped(ctx: ToolContext, site: str) -> None:
    try:
        await browser_open(ctx, {"url": f"{site}/index.html"})
        read = await browser_text(ctx, {})
        assert len(read["text"]) <= TEXT_CAP_CHARS
    finally:
        await browser_close(ctx, {})


async def test_text_observes_visible_controls_across_auth_shadow_roots_without_values(ctx: ToolContext) -> None:
    from fleet.mcp_tools.browser_ops import session_for

    try:
        session = await session_for(ctx)
        await session.page.set_content("<div id='auth'></div><input id='outside'>")
        await session.page.locator("#auth").evaluate("""el => {
          const root = el.attachShadow({mode: 'open'});
          root.innerHTML = '<div id="stage"></div><input type="hidden" name="csrf" value="private-csrf">';
          root.querySelector('#stage').attachShadow({mode: 'open'}).innerHTML =
            '<input name="password" type="password" value="private-password">' +
            '<button type="submit">Continue</button>' +
            '<button style="display:none">Hidden</button>';
        }""")
        read = await browser_text(ctx, {"selector": "#auth"})
        controls = read.get("controls", [])
        assert any(c.get("type") == "password" for c in controls)
        assert any(c.get("text") == "Continue" for c in controls)
        assert len(controls) == 2
        assert not read["controls_truncated"]
        assert "private-password" not in repr(read)
        assert "private-csrf" not in repr(read)
        assert "outside" not in repr(read)
    finally:
        await browser_close(ctx, {})


@pytest.mark.parametrize("target", [{"text": "Campaigns"}, {"selector": "button"}])
async def test_click_reaches_visible_control_after_hidden_duplicate(ctx: ToolContext, target) -> None:
    from fleet.mcp_tools.browser_ops import session_for

    try:
        session = await session_for(ctx)
        await session.page.set_content('''<button hidden>Campaigns</button>
          <button onclick="document.querySelector('#result').textContent='opened'">Campaigns</button>
          <p id="result"></p>''')
        await browser_click(ctx, {**target, "timeout_s": 0.5})
        assert await session.page.locator("#result").inner_text() == "opened"
        with pytest.raises(ToolError, match="nothing to click"):
            await browser_click(ctx, {"selector": "button[hidden]", "timeout_s": 0.2})
    finally:
        await browser_close(ctx, {})


async def test_type_and_expect_reach_visible_field_but_reject_hidden_only_target(ctx: ToolContext) -> None:
    from fleet.mcp_tools.browser_ops import session_for

    try:
        session = await session_for(ctx)
        await session.page.set_content('<input id="hidden" class="field" hidden><input id="visible" class="field">')
        await _type(ctx, {"selector": ".field", "text": "test value", "timeout_s": 0.5})
        assert await session.page.locator("#visible").input_value() == "test value"
        assert await session.page.locator("#hidden").input_value() == ""
        await browser_expect(ctx, {"selector": ".field", "timeout_s": 0.5})
        with pytest.raises(ToolError, match="not visible"):
            await browser_expect(ctx, {"selector": "#hidden", "timeout_s": 0.2})
    finally:
        await browser_close(ctx, {})


@pytest.mark.parametrize("tag", ["button", "a"])
async def test_text_click_prefers_named_control_to_pointerless_tooltip(ctx: ToolContext, tag: str) -> None:
    from fleet.mcp_tools.browser_ops import session_for

    try:
        session = await session_for(ctx)
        await session.page.set_content(f'''<span style="position:relative;display:inline-flex">
          <{tag} href="#campaigns" aria-label="Campaigns"
            style="display:block;width:40px;height:40px"
            onclick="document.querySelector('#result').textContent='opened'">◆</{tag}>
          <span role="tooltip" style="position:absolute;left:60px;pointer-events:none;opacity:0">Campaigns</span>
          </span><p id="result"></p>''')
        await browser_click(ctx, {"text": "Campaigns", "timeout_s": 0.5})
        assert await session.page.locator("#result").inner_text() == "opened"
        # An explicit selector remains authoritative even with a text argument.
        with pytest.raises(ToolError, match="nothing to click"):
            await browser_click(ctx, {"selector": "[role=tooltip]", "text": "Campaigns", "timeout_s": 0.2})
    finally:
        await browser_close(ctx, {})


async def test_text_click_keeps_plain_text_fallback_when_named_control_is_hidden(ctx: ToolContext) -> None:
    from fleet.mcp_tools.browser_ops import session_for

    try:
        session = await session_for(ctx)
        await session.page.set_content('''<button aria-label="Parcel" hidden>◆</button>
          <div onclick="document.querySelector('#result').textContent='selected'">Parcel</div>
          <p id="result"></p>''')
        await browser_click(ctx, {"text": "Parcel", "timeout_s": 0.5})
        assert await session.page.locator("#result").inner_text() == "selected"
    finally:
        await browser_close(ctx, {})


async def test_text_control_observations_are_bounded(ctx: ToolContext) -> None:
    from fleet.mcp_tools.browser_ops import session_for

    try:
        session = await session_for(ctx)
        html = '<button>' + 'x' * 1000 + '</button>'
        html += ''.join(f'<input name="field{i}">' for i in range(30))
        await session.page.set_content(html)
        read = await browser_text(ctx, {})
        assert 0 < len(read.get("controls", [])) <= 20
        assert read["controls_truncated"]
        assert all(len(str(v)) <= 80 for c in read["controls"] for v in c.values())
    finally:
        await browser_close(ctx, {})


async def test_observed_auth_stages_reach_the_v2_shell_without_retyping_credentials(
    ctx: ToolContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fleet.mcp_tools.browser_ops import session_for
    from fleet.originators.uitest import load_suite

    hints = next(s.hints for s in load_suite() if s.id == "login")
    ctx.pod_env = ("UITEST_USERNAME", "UITEST_PASSWORD")
    monkeypatch.setenv("UITEST_USERNAME", "test-user")
    monkeypatch.setenv("UITEST_PASSWORD", "private-password")
    try:
        session = await session_for(ctx)
        await session.page.set_content('<div id="auth"></div>')
        await session.page.locator('#auth').evaluate("""el => {
            const root = el.attachShadow({mode: 'open'});
            const show = (html, next) => {
                root.innerHTML = html + '<button type="submit">Continue</button>';
                root.querySelector('button').onclick = next;
            };
            show('<input name="uidField">', () => {
                if (root.querySelector('input').value !== 'test-user') throw Error('wrong username');
                show('<input type="password">', () => {
                    if (root.querySelector('input').value !== 'private-password') throw Error('wrong password');
                    show('<p>Signing you in</p>', () => {
                        el.remove();
                        document.body.innerHTML = '<div class="v2-cmd">' +
                            '<input placeholder="Search address, APN, or ask anything"></div>' +
                            '<button aria-haspopup="menu">C</button>';
                    });
                });
            });
        }""")
        for field, credential, expected_type in (
            ("username_field", "$UITEST_USERNAME", "text"),
            ("password_field", "$UITEST_PASSWORD", "password"),
        ):
            observed = await browser_text(ctx, {"selector": "#auth"})
            assert [c["type"] for c in observed["controls"]] == [expected_type, "submit"]
            assert "private-password" not in repr(observed)
            await _type(ctx, {"selector": hints[field], "text": credential})
            await browser_click(ctx, {"selector": hints["primary_submit"]})
        consent = await browser_text(ctx, {"selector": "#auth"})
        assert [c["type"] for c in consent["controls"]] == ["submit"]
        await browser_click(ctx, {"selector": hints["primary_submit"]})
        for key in ("app_ready", "header", "user_menu"):
            await browser_expect(ctx, {"selector": hints[key], "timeout_s": 1})
    finally:
        await browser_close(ctx, {})


async def _type(ctx: ToolContext, args: dict[str, Any]) -> dict[str, Any]:
    from fleet.mcp_tools.browser_ops import browser_type  # noqa: PLC0415

    return await browser_type(ctx, args)


async def test_session_screenshot_accepts_an_absolute_path_inside_its_workspace(ctx, site):
    await browser_open(ctx, {"url": f"{site}/index.html"})
    target = ctx.workdir / "shots" / "absolute.png"
    result = await browser_screenshot(ctx, {"path": str(target)})
    assert Path(result["path"]) == target
    assert target.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
