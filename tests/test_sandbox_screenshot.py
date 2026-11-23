"""A host-side MCP server uses the browser installed in its attempt's pod."""

import base64
import json
from unittest.mock import AsyncMock

import pytest

from fleet.mcp_tools.context import CmdResult, FenceError, ToolContext, ToolError
from fleet.mcp_tools.exec_ops import browser_screenshot

PNG = b"\x89PNG\r\n\x1a\nunit-test-placeholder"

#: The packaged default fences (config.example.yaml) — what the incident pods
#: (cornerstone/fleet#234) ran under.
DEFAULT_FENCES = [".env*", "onto/migrations/", ".gitea/workflows/", "fleet/"]


@pytest.fixture
def ctx(tmp_path):
    return ToolContext(store=AsyncMock(), attempt_id="ui.1", workdir=tmp_path, sandbox_container="fleet-ui.1")


def response(status=200, loaded=True):
    return CmdResult(
        code=0, out=json.dumps({"http_status": status, "loaded": loaded, "png": base64.b64encode(PNG).decode()}), err=""
    )


async def test_sandbox_browser_works_without_host_python_playwright(ctx, monkeypatch):
    monkeypatch.setattr("fleet.mcp_tools.exec_ops.importlib.util.find_spec", lambda _: None)
    ctx.run_cmd = AsyncMock(return_value=response())
    result = await browser_screenshot(ctx, {"url": "http://localhost:3000/listings", "path": ".fleet/ui.png"})
    argv = ctx.run_cmd.call_args.args[0]
    assert argv[:2] == ["node", "-e"]
    assert argv[-1] == "http://localhost:3000/listings"
    assert "playwright" in argv[2]
    assert (ctx.workdir / ".fleet/ui.png").read_bytes() == PNG
    assert result["loaded"] is True
    payload = next(call.args[2] for call in ctx.store.add_event.call_args_list
                   if call.args[2].get("type") == "screenshot")
    assert payload["type"] == "screenshot" and payload["ok"] is True
    assert payload["http_status"] == 200


@pytest.mark.parametrize("status,loaded", [(500, False), (404, False), (None, False)])
async def test_browser_error_pages_do_not_satisfy_screenshot_evidence(ctx, status, loaded):
    ctx.run_cmd = AsyncMock(return_value=response(status, loaded))
    result = await browser_screenshot(ctx, {"url": "http://localhost:3000", "path": "shot.png"})
    assert result["loaded"] is False
    assert ctx.store.add_event.call_args.args[2]["ok"] is False


@pytest.mark.parametrize(
    "output",
    [
        "not-json",
        "{}",
        json.dumps({"http_status": 200, "loaded": True, "png": "not base64"}),
        json.dumps({"http_status": 200, "loaded": True, "png": "bm90IGEgcG5n"}),
        response(500, True).out,
        response(200, False).out,
        response(200, "true").out,
    ],
)
async def test_invalid_browser_output_records_no_evidence(ctx, output):
    ctx.run_cmd = AsyncMock(return_value=CmdResult(code=0, out=output, err=""))
    with pytest.raises(ToolError):
        await browser_screenshot(ctx, {"url": "http://localhost:3000", "path": "shot.png"})
    ctx.store.add_event.assert_not_called()
    assert not (ctx.workdir / "shot.png").exists()


async def test_browser_launch_failure_records_no_evidence(ctx):
    ctx.run_cmd = AsyncMock(return_value=CmdResult(code=1, out="", err="browser executable missing"))
    with pytest.raises(ToolError, match="browser executable missing"):
        await browser_screenshot(ctx, {"url": "http://localhost:3000", "path": "shot.png"})
    ctx.store.add_event.assert_not_called()


async def test_required_missing_sandbox_never_uses_host_browser(ctx):
    ctx.sandbox_container = ""
    ctx.sandbox_required = True
    with pytest.raises(ToolError, match="sandbox.require"):
        await browser_screenshot(ctx, {"url": "http://localhost:3000", "path": "shot.png"})
    ctx.store.add_event.assert_not_called()


async def test_sandbox_screenshot_keeps_workspace_and_fence_checks(ctx):
    ctx.fences = ["protected/"]
    ctx.run_cmd = AsyncMock()
    for path in ("../outside.png", "protected/shot.png"):
        with pytest.raises(FenceError):
            await browser_screenshot(ctx, {"url": "http://localhost:3000", "path": path})
    ctx.run_cmd.assert_not_called()

async def test_screenshot_accepts_absolute_path_in_the_artifact_dir(ctx, monkeypatch):
    """#234: the artifact dir the prompts point pods at was declined as `outside-workspace`.

    An absolute path that resolves inside the workspace is the same write as
    its relative form, so it must be normalized and accepted — this is the
    exact shape of the path attempt 6c92.3 was declined for.
    """
    monkeypatch.setattr("fleet.mcp_tools.exec_ops.importlib.util.find_spec", lambda _: None)
    ctx.fences = list(DEFAULT_FENCES)
    ctx.run_cmd = AsyncMock(return_value=response())
    target = ctx.workdir / ".fleet" / "artifacts" / "probe-branch-home.png"

    result = await browser_screenshot(ctx, {"url": "http://localhost:3000/home", "path": str(target)})

    assert target.read_bytes() == PNG
    assert result["loaded"] is True
    assert result["path"] == str(target)
    payload = next(call.args[2] for call in ctx.store.add_event.call_args_list
                   if call.args[2].get("type") == "screenshot")
    assert payload["type"] == "screenshot" and payload["ok"] is True


async def test_screenshot_absolute_path_outside_workspace_is_an_escape_with_the_pattern_named(ctx):
    """An absolute path that lands outside the workspace is still refused — and the
    message says which pattern caught it, not just the path (#234)."""
    ctx.run_cmd = AsyncMock()
    outside = ctx.workdir.parent / "outside.png"

    with pytest.raises(FenceError) as exc:
        await browser_screenshot(ctx, {"url": "http://localhost:3000", "path": str(outside)})

    message = str(exc.value)
    assert "forbidden_path" in message
    assert "outside-workspace" in message
    ctx.run_cmd.assert_not_called()
    assert not outside.exists()


async def test_screenshot_normalized_absolute_path_is_still_fence_checked(ctx):
    """Normalizing an absolute path must not skip the fence: an absolute spelling of a
    fenced path trips the same fence as the relative one."""
    ctx.fences = ["protected/"]
    ctx.run_cmd = AsyncMock()
    target = ctx.workdir / "protected" / "shot.png"

    with pytest.raises(FenceError) as exc:
        await browser_screenshot(ctx, {"url": "http://localhost:3000", "path": str(target)})

    assert "forbidden_path" in str(exc.value)
    assert "protected/" in str(exc.value)
    ctx.run_cmd.assert_not_called()
