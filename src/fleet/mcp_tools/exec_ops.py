"""`tests.run`, `build.run`, `real.run` and `browser.screenshot` — the evidence tools (§4.7).

Evidence is the only thing that lets a verify gate say yes, so it is recorded
from what actually ran, never from what the agent claims. `tests-red-green` in
particular is *derived*: it needs a run against the base tree that failed and a
run against the branch that passed, in that order, inside one attempt. The base
result is read back out of the attempt's own `tool.call` events, so a restarted
server or a second pod cannot forge half of the pair from memory.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import importlib.util
import json
import os
import re
import shlex
import shutil
import time
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from fleet.checklist import EV_REAL_RUN
from fleet.evidence import INFRA_ERROR_KEY, environmental_failure
from fleet.failure import TOOLCHAIN_EXIT_CODE, toolchain_reason
from fleet.mcp_tools.context import ESCAPE_PATTERN, CmdResult, FenceError, ToolContext, ToolError
from fleet.mcp_tools.git_ops import merge_base
from fleet.model import EventKind, FailureClass

#: Tail of a command's output handed back to the model (the full log is on disk).
OUTPUT_TAIL_CHARS = 4000
#: Evidence names, spec §8 `change_classes.*.evidence`.
EV_RED_GREEN = "tests-red-green"
EV_BUILD_LOG = "build-log"
#: Recorded by `browser.screenshot` (`mcp_tools/browser_ops.py`), which moved out
#: of this module when it grew a browser session; the name stays here because
#: this is where the evidence vocabulary lives.
EV_SCREENSHOT = "screenshot"
#: `real-run` (#201) is declared in `fleet.gates`, beside the derived gates that
#: consume it, and imported above so every evidence name is still listed here.

# The MCP server runs on the node; browser binaries and the target dev server
# live in the pod. Return PNG bytes to the governed host-side artifact writer,
# so root-owned .fleet directories do not require widening pod write access.
SANDBOX_SCREENSHOT_JS = """
const path = require('node:path');
const { chromium } = require(require.resolve('playwright', {
  paths: [process.cwd(), path.join(process.cwd(), 'client')]
}));
(async () => {
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    const response = await page.goto(process.argv[1]);
    const png = await page.screenshot({ fullPage: true, type: 'png' });
    process.stdout.write(JSON.stringify({
      http_status: response ? response.status() : null,
      loaded: response ? response.ok() : false,
      png: png.toString('base64')
    }));
  } finally { await browser.close(); }
})().catch(error => { console.error(String(error)); process.exitCode = 1; });
"""


def _tail(text: str) -> str:
    return text if len(text) <= OUTPUT_TAIL_CHARS else "…" + text[-OUTPUT_TAIL_CHARS:]


def _toolchain_failure(cmd: str, code: int) -> tuple[str | None, str | None]:
    """`(failure_class, reason)` for a pod command that exited 127 (#90).

    A 127 from a repo's own test/build command is the image missing the
    toolchain, not a verdict on the work. Record it as `harness` so it is
    never scored as a `task` failure that burns an attempt. Any other exit
    code — including a genuine 1 from a red suite — is the command's own
    result and carries no failure class.
    """
    if code == TOOLCHAIN_EXIT_CODE:
        return str(FailureClass.HARNESS), toolchain_reason(cmd)
    return None, None


def _write_log(ctx: ToolContext, prefix: str, cmd: str, result: CmdResult) -> Path:
    path = ctx.artifact_path(f"{prefix}-{int(time.time() * 1000)}.log")
    path.write_text(f"$ {cmd}\n\n{result.out}\n{result.err}\n", encoding="utf-8")
    return path


async def _last_base_result(ctx: ToolContext, cmd_sha256: str) -> bool | None:
    """Result of the latest base run, only when it ran this exact command.

    Tool arguments are clipped in the event log, so compare a digest of the
    entire executed command, never the echoed argument. Legacy events without
    a digest cannot establish a pair. This proves command identity, not that
    the base and branch had identical dependencies or test fixtures.
    """
    for event in await ctx.store.list_events(ctx.attempt_id, kind=EventKind.TOOL_CALL, limit=500):
        payload = event.payload
        against = payload.get("against", (payload.get("args") or {}).get("against"))
        if payload.get("tool") == "tests.run" and against == "base":
            if payload.get("ok") is not True or payload.get("cmd_sha256") != cmd_sha256:
                return None
            passed = payload.get("passed")
            if passed is False and (
                payload.get("counts_as_red") is False
                or payload.get("failure_class")
                or payload.get("exit_code") in (126, 127)
                or (payload.get("exit_code") == 2 and payload.get("counts_as_red") is not True)
            ):
                return None
            return passed if isinstance(passed, bool) else None
    return None


def _chown_tree(tree: Path, uid: int, gid: int | None) -> None:
    """Hand every path under `tree` — including `tree` itself — to the pod's uid.

    The pod's command creates files and directories all over the checkout
    (venvs, test caches, coverage), so a handover that stops at the top
    directory leaves the first `mkdir` in a subdirectory on EACCES. Symlinks
    are chowned as links: following one could reach outside the tree.
    """
    group = -1 if gid is None else gid  # -1 keeps the existing group
    os.chown(tree, uid, group, follow_symlinks=False)
    for dirpath, dirnames, filenames in os.walk(tree, followlinks=False):
        for name in [*dirnames, *filenames]:
            os.chown(Path(dirpath) / name, uid, group, follow_symlinks=False)


async def _run_against_base(ctx: ToolContext, cmd: str, timeout_s: float | None) -> CmdResult:
    """Run `cmd` on the merge-base in a throwaway `git worktree`."""
    base = await merge_base(ctx)
    if base is None:
        raise ToolError(f"tests.run against=base: no base ref for {ctx.base!r} in this workspace")
    ctx.note(tested_base_sha=base)
    # **Inside the workspace**, not a host `mkdtemp`. The workspace is what a
    # sandbox bind-mounts, at the same absolute path on both sides, so this is
    # the only place a base tree exists for the pod as well as for us. A host
    # temp dir does not, and `docker exec --workdir <missing>` exits 127 — which
    # this function then reported as a red base, forging the first half of a
    # `tests-red-green` pair without running anything (measured on CT 100:
    # 16 base runs, every one `exit_code 127`, 8 red-green evidences recorded).
    root = ctx.scratch_path("base", f"{int(time.time() * 1000)}")
    tree = root / "tree"
    try:
        added = await ctx.git("worktree", "add", "--detach", str(tree), base, timeout_s=300)
        if not added.ok:
            raise ToolError(f"tests.run against=base: git worktree add failed: {added.text[:400]}")
        # The pod's side of the boundary (#270). `git worktree add` ran on the
        # host as the daemon's uid — git is the governed surface — while the
        # command below lands in the pod as the pod's uid, so the checkout is
        # readable but unwritable by the pod: run 6669's `cp` and `uv venv`
        # died `Permission denied` in a tree that exists *for* the pod. The
        # sentinel chowns the workspace to this uid at start (#51) and already
        # passed it here for the same ownership split; the throwaway base tree
        # gets the same handover, and it must happen before the command runs.
        overlaid = await overlay_branch_tests(ctx, tree, base)
        if overlaid:
            ctx.note(base_overlay=overlaid[:40])
        if ctx.sandbox_container:
            if ctx.sandbox_uid is None:
                raise ToolError(
                    "tests.run against=base: sandboxed, but the pod's uid is unknown, so "
                    "the host-made base tree could not be handed to the pod; refusing "
                    "rather than report the pod's EACCES as a red base"
                )
            await asyncio.to_thread(_chown_tree, tree, ctx.sandbox_uid, ctx.sandbox_gid)
        return await ctx.run_cmd(cmd, cwd=tree, timeout_s=timeout_s)
    finally:
        await ctx.git("worktree", "remove", "--force", str(tree), timeout_s=120)
        shutil.rmtree(root, ignore_errors=True)


#: What counts as a test file for the base overlay: the branch's own tests are
#: what a red base is supposed to run. Source files are deliberately not
#: overlaid — that would turn the base tree into the branch tree and the red
#: half of the pair would prove nothing.
_TEST_PATH_RE = re.compile(
    r"(^|/)(tests?|__tests__|e2e|spec|specs|fixtures)/|(^|/)(test_[^/]+\.py|[^/]+_test\.py|conftest\.py|"
    r"[^/]+\.(test|spec)\.[cm]?[jt]sx?)$"
)


def overlay_test_paths(changed: Iterable[str]) -> list[str]:
    """The subset of changed paths a red base run needs from the branch."""
    return sorted({p for p in changed if p and _TEST_PATH_RE.search(p)})


async def overlay_branch_tests(ctx: ToolContext, tree: Path, base: str) -> list[str]:
    """Copy the branch's new and changed test files into the base worktree.

    A red base is "the branch's tests fail on the old code". The base tree
    does not have the branch's tests — the new test module is the whole point
    — so a pod had to seed it by hand, and it did: `cp <workspace>/tests/… &&
    pytest …` against base, plain `pytest …` against branch. Two different
    commands. `_last_base_result` pairs on the command digest, so that pair
    never formed and the attempt reached review with a `tests-red-green` gap
    it could not close. Measured on CT 100, 2026-09-11 06:00–16:00Z: 197
    green branch runs, 87 with a base run under a different command, 34
    paired. This overlays the tests fleet-side so the identical command works
    on both trees. Only test paths are copied (`_TEST_PATH_RE`); a deleted
    test is left deleted on base, which is also what the branch says.
    """
    diff = await ctx.git("diff", "--name-only", "--diff-filter=AM", base, timeout_s=60)
    if not diff.ok:
        return []
    paths = overlay_test_paths(diff.out.splitlines())
    copied: list[str] = []
    for rel in paths:
        src = ctx.workdir / rel
        if not src.is_file():
            continue
        dst = tree / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        copied.append(rel)
    return copied


async def _run_readonly_tests(ctx: ToolContext, cmd: str, against: str, timeout_s: float) -> CmdResult:
    """Tests may write caches/build products in a fresh container-only copy.

    The source mount remains kernel-enforced read-only, including for native
    agent shell tools. No scratch tree or arbitrary command reaches the host.
    """
    if not ctx.sandbox_container:
        raise ToolError("read-only tests require a container; host execution is forbidden")
    base = await merge_base(ctx) if against == "base" else None
    if against == "base" and base is None:
        raise ToolError(f"tests.run against=base: no base ref for {ctx.base!r}")
    checkout = f"git -c safe.directory='*' checkout --detach {shlex.quote(base)}; " if base else ""
    overlay = ""
    if base:
        diff = await ctx.git("diff", "--name-only", "-z", "--diff-filter=AM", base, timeout_s=60)
        if not diff.ok:
            raise ToolError(f"tests.run against=base: cannot enumerate branch tests: {diff.text[:400]}")
        paths = overlay_test_paths(diff.out.split("\0"))
        for rel in paths:
            source = ctx.workdir / rel
            if not source.is_file():
                continue
            # Copy only tests, after checkout, inside the disposable container
            # tree. Keep the caller's command identical on base and branch.
            overlay += (
                f"mkdir -p -- {shlex.quote(str(Path(rel).parent))}; "
                f"cp -- {shlex.quote(str(source))} {shlex.quote('./' + rel)}; "
            )
        ctx.note(base_overlay=paths[:40])
    script = (
        # /tmp is a small RAM-backed mount for agent spills. npm ci plus the
        # repository exceeded it in a watched review; /var/tmp lives in the
        # disposable container's disk layer and dies with the container.
        "set -e; scratch=$(mktemp -d /var/tmp/fleet-review-tests.XXXXXX); "
        "trap 'rm -rf -- \"$scratch\"' EXIT; "
        f'cp -a -- {shlex.quote(str(ctx.workdir))} "$scratch/tree"; '
        'cd -- "$scratch/tree"; ' + checkout + overlay + f"bash -o pipefail -c {shlex.quote(cmd)}"
    )
    return await ctx.run_cmd(script, timeout_s=timeout_s)


# ----------------------------------------------------------------------- tools


async def tests_run(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    cmd = str(args.get("cmd") or "").strip()
    if not cmd:
        raise ToolError("tests.run needs a cmd")
    against = str(args.get("against") or "branch")
    if against not in ("base", "branch"):
        raise ToolError("tests.run: against must be 'base' or 'branch'")
    timeout_s = float(args.get("timeout_s") or ctx.cmd_timeout_s)

    cmd_sha256 = hashlib.sha256(cmd.encode()).hexdigest()
    prior_base = await _last_base_result(ctx, cmd_sha256) if against == "branch" else None
    if ctx.readonly_workspace:
        result = await _run_readonly_tests(ctx, cmd, against, timeout_s)
    elif against == "base":
        result = await _run_against_base(ctx, cmd, timeout_s)
    else:
        result = (
            await _run_readonly_tests(ctx, cmd, "branch", timeout_s)
            if ctx.readonly_workspace
            else await ctx.run_cmd(cmd, timeout_s=timeout_s)
        )
    if result.timed_out:
        raise ToolError(f"timeout: tests.run exceeded {timeout_s:g}s")

    log = _write_log(ctx, f"tests-{against}", cmd, result)
    passed = result.ok
    failure_class, reason = _toolchain_failure(cmd, result.code)
    red_excluded_reason = None
    infra = None if passed else environmental_failure(cmd, result.code, result.text)
    if result.code in (126, 127):
        red_excluded_reason = "The test command could not execute. This is not regression evidence."
    elif infra:
        red_excluded_reason = f"Infrastructure error, not a test result: {infra}"
    elif result.code == 2 and re.search(r"ERROR collecting|errors? during collection", result.text, re.I):
        red_excluded_reason = (
            "Test collection failed before regression assertions ran. Fix the test setup or test contract; "
            "this result cannot establish tests-red-green, even if the branch later passes."
        )
    elif not passed and re.search(
        r"^npm (?:ERR!|error|warn tar)[^\n]*ENOSPC|^(?:cp|mkdir|mktemp):[^\n]*No space left on device",
        result.text,
        re.M | re.I,
    ):
        red_excluded_reason = "Test preparation ran out of space. This is not regression evidence."
    counts_as_red = against == "base" and not passed and not failure_class and red_excluded_reason is None
    if infra and not failure_class:
        failure_class, reason = str(FailureClass.INFRA), f"infrastructure error, not a test result: {infra}"
    ctx.note(
        cmd=cmd,
        against=against,
        passed=passed,
        exit_code=result.code,
        log=str(log),
        cmd_sha256=cmd_sha256,
        failure_class=failure_class,
        reason=reason,
        counts_as_red=counts_as_red,
        red_excluded_reason=red_excluded_reason,
    )

    evidence = None
    if against == "branch" and passed and prior_base is False:
        evidence = EV_RED_GREEN
        await ctx.record_evidence(EV_RED_GREEN, True, str(log), cmd=cmd)
    return {
        "ok": True,
        "against": against,
        "execution_scope": "isolated read-only review test copy" if ctx.readonly_workspace else "workspace",
        "passed": passed,
        "exit_code": result.code,
        "failure_class": failure_class,
        "reason": reason,
        "output": _tail(result.text),
        "log": str(log),
        "evidence": evidence,
        "counts_as_red": counts_as_red,
        "red_excluded_reason": red_excluded_reason,
    }


async def build_run(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    cmd = str(args.get("cmd") or "").strip()
    if not cmd:
        raise ToolError("build.run needs a cmd")
    timeout_s = float(args.get("timeout_s") or ctx.cmd_timeout_s)
    result = (
        await _run_readonly_tests(ctx, cmd, "branch", timeout_s)
        if ctx.readonly_workspace else await ctx.run_cmd(cmd, timeout_s=timeout_s)
    )
    if result.timed_out:
        raise ToolError(f"timeout: build.run exceeded {timeout_s:g}s")
    log = _write_log(ctx, "build", cmd, result)
    failure_class, reason = _toolchain_failure(cmd, result.code)
    # A build that never started (missing worktree, missing toolchain) is an
    # infrastructure error, not a red build: record it flagged so it neither
    # satisfies nor revokes `build-log`, and say so to the caller.
    infra = None if result.ok else environmental_failure(cmd, result.code, result.text)
    if infra:
        await ctx.record_evidence(EV_BUILD_LOG, False, str(log), cmd=cmd, **{INFRA_ERROR_KEY: infra})
        failure_class = failure_class or str(FailureClass.INFRA)
        reason = reason or f"infrastructure error, not a build result: {infra}"
    else:
        await ctx.record_evidence(EV_BUILD_LOG, result.ok, str(log), cmd=cmd)
    ctx.note(cmd=cmd, passed=result.ok, exit_code=result.code, log=str(log), failure_class=failure_class, reason=reason)
    return {
        "ok": True,
        "passed": result.ok,
        "exit_code": result.code,
        "failure_class": failure_class,
        "reason": reason,
        "output": _tail(result.text),
        "log": str(log),
        "evidence": EV_BUILD_LOG,
    }


async def real_run(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Invoke the changed thing once, for real, and record `real-run` (#201).

    A passing test says the code does what its author expected. It does not say
    the feature *works*: corner#1547 and corner#1497 both shipped UI flows with
    green tests where the save threw on every press, because nobody had pressed
    it. This tool is the difference — one honest invocation of the thing that
    changed (the CLI, the endpoint, the script, the tool call), whose output is
    kept as the evidence.

    `what` is required and is not decoration: the evidence has to say which
    feature was exercised, or a reviewer reading it later cannot tell whether
    the command touched the change at all. A non-zero exit still records
    evidence, `ok=false` — an attempt that ran the feature and watched it fail
    has learned something; a gate that only accepts success teaches the pod to
    run something else.
    """
    cmd = str(args.get("cmd") or "").strip()
    what = str(args.get("what") or "").strip()
    if not cmd:
        raise ToolError("real.run needs a cmd")
    if not what:
        raise ToolError("real.run needs `what` — one line naming the feature this invocation exercises")
    timeout_s = float(args.get("timeout_s") or ctx.cmd_timeout_s)
    result = await ctx.run_cmd(cmd, timeout_s=timeout_s)
    if result.timed_out:
        raise ToolError(f"timeout: real.run exceeded {timeout_s:g}s")
    log = _write_log(ctx, "real-run", cmd, result)
    await ctx.record_evidence(EV_REAL_RUN, result.ok, str(log), cmd=cmd, what=what[:300])
    ctx.note(passed=result.ok, exit_code=result.code, what=what[:300], log=str(log))
    return {
        "ok": True,
        "passed": result.ok,
        "exit_code": result.code,
        "what": what,
        "output": _tail(result.text),
        "log": str(log),
        "evidence": EV_REAL_RUN,
    }


async def browser_screenshot(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    url = str(args.get("url") or "").strip()
    rel = str(args.get("path") or "").strip()
    if not url or not rel:
        raise ToolError("browser.screenshot needs url and path")
    # `workdir / rel` is *not* confinement: with an absolute `rel` the join
    # discards the workdir outright, and `../../..` climbs out of it — in both
    # cases the fence never sees the directory actually written to. So an
    # absolute path is normalized *first*: one that resolves inside the
    # workspace is rewritten to its relative form and then checked like any
    # other path — this is what makes `<workdir>/.fleet/artifacts/` reachable,
    # the artifact directory the prompts point pods at (#234 declined the
    # absolute spelling as `outside-workspace`). One that lands outside the
    # workspace is an escape, exactly as before.
    if Path(rel).is_absolute():
        workdir = ctx.workdir.resolve()
        resolved = Path(rel).resolve()
        if not resolved.is_relative_to(workdir):
            raise FenceError(rel, ESCAPE_PATTERN)
        rel = resolved.relative_to(workdir).as_posix()
    ctx.check_escape([rel])
    ctx.check_fence([rel])
    target = ctx.workdir / rel
    if not ctx.inside_workdir(target):  # a symlinked parent is the last way out
        raise FenceError(rel, ESCAPE_PATTERN)
    status: int | None = None
    loaded = False
    if ctx.sandbox_container or ctx.sandbox_required:
        result = await ctx.run_cmd(["node", "-e", SANDBOX_SCREENSHOT_JS, url])
        if not result.ok:
            raise ToolError(f"browser.screenshot failed in pod: {_tail(result.text)}")
        try:
            payload = json.loads(result.out)
            status, loaded = payload["http_status"], payload["loaded"]
            png = base64.b64decode(payload["png"], validate=True)
            if not isinstance(loaded, bool) or not png.startswith(b"\x89PNG\r\n\x1a\n"):
                raise ValueError("invalid screenshot response")
            if loaded != (isinstance(status, int) and 200 <= status < 300):
                raise ValueError("inconsistent page status")
        except (ValueError, KeyError, TypeError, binascii.Error) as exc:
            raise ToolError("browser.screenshot returned invalid browser output") from exc
        # The browser call can be slow; recheck confinement before writing.
        if not ctx.inside_workdir(target):
            raise FenceError(rel, ESCAPE_PATTERN)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(png)
    else:
        if importlib.util.find_spec("playwright") is None:
            raise ToolError("unavailable: playwright is not installed in this pod")
        from playwright.async_api import async_playwright  # noqa: PLC0415 - optional dependency

        target.parent.mkdir(parents=True, exist_ok=True)
        async with async_playwright() as pw:
            browser = await pw.chromium.launch()
            try:
                page = await browser.new_page()
                response = await page.goto(url)
                if response is not None:
                    status, loaded = response.status, bool(response.ok)
                await page.screenshot(path=str(target), full_page=True)
            finally:
                await browser.close()
    # A 500 page photographs just as well as a working one. `screenshot` is the
    # sole evidence for the `ui` change class, so it records what the browser
    # actually got, not the fact that a PNG exists.
    await ctx.record_evidence(EV_SCREENSHOT, loaded, str(target), url=url, http_status=status)
    # A page that actually loaded *is* a real run of the feature: the pod drove
    # the browser to the changed screen and something rendered. Recording it as
    # `real-run` too is what lets the `ui` class ask for both without making a
    # UI pod invent a second command to satisfy the second name (#201).
    if loaded:
        await ctx.record_evidence(EV_REAL_RUN, True, str(target), what=f"page load: {url}"[:300])
    ctx.note(path=rel, http_status=status, loaded=loaded)
    return {
        "ok": True,
        "path": str(target),
        "url": url,
        "http_status": status,
        "loaded": loaded,
        "evidence": EV_SCREENSHOT,
    }


HANDLERS = {
    "tests.run": tests_run,
    "build.run": build_run,
    "real.run": real_run,
}

__all__ = ["EV_BUILD_LOG", "EV_REAL_RUN", "EV_RED_GREEN", "EV_SCREENSHOT", "HANDLERS", "OUTPUT_TAIL_CHARS"]
