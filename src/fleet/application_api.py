"""A scoped caller can submit/read/retry only bounded application inference."""

from __future__ import annotations

import asyncio
import hmac
import json
import os

from aiohttp import web
from pydantic import ValidationError

from fleet.application_profiles import ApplicationRequest
from fleet.application_store import ApplicationConflict, ApplicationStore
from fleet.model import TERMINAL_STATES


def authorize(request):
    from fleet.api import CFG_KEY, STORE_KEY

    cfg = request.app[CFG_KEY]
    if not cfg.applications.enabled:
        raise web.HTTPServiceUnavailable(text="application transport is disabled")
    expected = os.environ.get(cfg.applications.token_env, "")
    if not expected or not hmac.compare_digest(request.headers.get("Authorization", ""), "Bearer " + expected):
        raise web.HTTPUnauthorized(text="invalid application token")
    return ApplicationStore(request.app[STORE_KEY]), cfg


def reply(value, status=200):
    return web.Response(text=json.dumps(value, default=str), status=status, content_type="application/json")


async def body(request):
    try:
        value = await request.json()
    except (ValueError, UnicodeError):
        raise web.HTTPBadRequest(text="invalid application JSON") from None
    if not isinstance(value, dict):
        raise web.HTTPBadRequest(text="application input must be an object")
    return value


def wake(request):
    from fleet.api import RECONCILE_KEY

    loop = request.app[RECONCILE_KEY]
    if loop is not None:
        loop.notify_application()


async def submit(request):
    app, cfg = authorize(request)
    try:
        parsed = ApplicationRequest.model_validate(await body(request))
    except ValidationError as exc:
        # Pydantic errors otherwise echo private input text into access/error logs.
        raise web.HTTPBadRequest(text=json.dumps(exc.errors(include_input=False, include_context=False))) from None
    try:
        run, created = await app.submit(parsed, cfg)
    except ApplicationConflict as exc:
        raise web.HTTPConflict(text=str(exc)) from None
    wake(request)
    return reply({"run_id": run.id, "state": str(run.state)}, 201 if created else 200)


async def detail(request):
    app, _ = authorize(request)
    value = await app.detail(request.match_info["run_id"])
    if value is None:
        raise web.HTTPNotFound(text="application run not found")
    return reply(value)


async def events(request):
    app, _ = authorize(request)
    run_id = request.match_info["run_id"]
    if await app.request(run_id) is None:
        raise web.HTTPNotFound(text="application run not found")
    try:
        after = max(0, int(request.query.get("after", "0")))
        wait_s = min(10, max(0, float(request.query.get("wait", "0"))))
    except ValueError:
        raise web.HTTPBadRequest(text="invalid event cursor or wait") from None
    deadline = asyncio.get_running_loop().time() + wait_s
    while True:
        rows = await app.events(run_id, after)
        run = await app.store.get_run(run_id)
        complete = run.state in TERMINAL_STATES
        if rows or complete or asyncio.get_running_loop().time() >= deadline:
            return reply({"events": rows, "after": rows[-1]["id"] if rows else after,
                          "complete": complete, "has_more": len(rows) == 256})
        await asyncio.sleep(0.1)


async def retry(request):
    app, cfg = authorize(request)
    value = await body(request)
    if set(value) != {"after_attempt"} or not isinstance(value["after_attempt"], str):
        raise web.HTTPBadRequest(text="retry requires only after_attempt")
    try:
        attempt = await app.retry(request.match_info["run_id"], value["after_attempt"], cfg)
    except ApplicationConflict as exc:
        raise web.HTTPConflict(text=str(exc)) from None
    wake(request)
    return reply({"run_id": attempt.run_id, "attempt_id": attempt.id, "state": str(attempt.state)})


async def cancel(request):
    from fleet.api import RECONCILE_KEY

    app, cfg = authorize(request)
    run_id = request.match_info["run_id"]
    if await app.request(run_id) is None:
        raise web.HTTPNotFound(text="application run not found")
    attempts = await app.store.list_attempts(run_id=run_id)
    attempt = max(attempts, key=lambda a: a.n)
    await app.interrupt(attempt, "application caller cancelled", input_weight=cfg.budgets.input_weight)
    loop = request.app[RECONCILE_KEY]
    if loop is not None and (task := loop._tasks.get(attempt.id)) is not None:
        task.cancel()
    return reply({"run_id": run_id, "attempt_id": attempt.id})


def install(app):
    app.add_routes([
        web.post("/api/application-runs", submit),
        web.get("/api/application-runs/{run_id}", detail),
        web.get("/api/application-runs/{run_id}/events", events),
        web.post("/api/application-runs/{run_id}/retry", retry),
        web.post("/api/application-runs/{run_id}/cancel", cancel),
    ])
