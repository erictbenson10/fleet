"""`fleetd`'s HTTP surface (spec §6b).

Read endpoints are open on the tailnet — the panel, the CLI and a browser all
read the same JSON the TUI draws. Writes (answer, eject, policy, pause, route)
require `Authorization: Bearer $FLEET_ADMIN_TOKEN`, and every one of them
writes an event with `by`, so an action taken through the API is as traceable
as one taken at the console.

`aiohttp` rather than FastAPI: this is nine endpoints over a store that is
already async, and the daemon should not carry a web framework and a validation
layer it will never use (recorded in DECISIONS).
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import json
import logging
import os
import re
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from aiohttp import web
from pydantic import ValidationError

from fleet.admit import budget_gate_status
from fleet.agent_activity import read_agents
from fleet.config import Config
from fleet.crew import CrewError
from fleet.meetings import MeetingRequest, public_job
from fleet.model import EventKind, Policy, Route, State
from fleet.progress import PROGRESS_KEY, active_progress
from fleet.queue import QueueError, queue_run, queue_subject_runs
from fleet.reconcile import AUTOMATION_ENABLED_KEY, RequeueError
from fleet.schedule import automation_rows
from fleet.sentinel import workdir_usage
from fleet.store import (
    TICK_ERROR_KEY,
    TICK_KEY,
    TICK_REPORT_KEY,
    WORKDIR_USAGE_KEY,
    AlreadyAnswered,
    QuestionArchived,
    Store,
    fresh_tick_error,
)
from fleet.versions import read_last_good_sha

log = logging.getLogger("fleet.api")

STORE_KEY = web.AppKey("store", Store)
CFG_KEY = web.AppKey("cfg", Config)
TOKEN_KEY = web.AppKey("token", object)

#: Ceiling on `?limit=` for the open read endpoints.
MAX_EVENT_LIMIT = 1000
RECONCILE_KEY = web.AppKey("reconcile", object)


class Unauthorized(web.HTTPUnauthorized):
    def __init__(self, reason: str) -> None:
        super().__init__(text=f'{{"ok": false, "error": "{reason}"}}', content_type="application/json")


def _json(data: Any, status: int = 200) -> web.Response:
    return web.json_response(data, status=status)


def _require_token(request: web.Request) -> str:
    """Every write endpoint's first line. Fail closed when no token is configured."""
    expected = request.app[TOKEN_KEY]
    if not expected:
        log.warning("write refused: no admin token configured (%s)", request.path)
        raise Unauthorized("no admin token configured")
    header = request.headers.get("Authorization", "")
    presented = header[7:].strip() if header.lower().startswith("bearer ") else ""
    # `compare_digest`, not `!=`: this secret gates merge-to-master over a
    # network socket, and it is the one comparison in this file that must not
    # leak its answer through how long it took.
    if not presented or not hmac.compare_digest(presented, str(expected)):
        log.warning("write refused: bad token (%s)", request.path)
        raise Unauthorized("bad or missing bearer token")
    return presented


async def _body(request: web.Request) -> dict[str, Any]:
    if not request.can_read_body:
        return {}
    try:
        data = await request.json()
    except Exception:  # noqa: BLE001 - a malformed body is a 400, not a 500
        raise web.HTTPBadRequest(
            text='{"ok": false, "error": "invalid JSON"}', content_type="application/json"
        ) from None
    return data if isinstance(data, dict) else {}


# ------------------------------------------------------------------ read side


async def healthz(request: web.Request) -> web.Response:
    store: Store = request.app[STORE_KEY]
    progress_row = await store.kv_get(PROGRESS_KEY)
    tick = await store.kv_get(TICK_KEY, None)
    age: float | None = None
    if isinstance(tick, dict) and tick.get("ts"):
        with_ts = datetime.fromisoformat(str(tick["ts"]))
        age = round((datetime.now(UTC) - with_ts).total_seconds(), 3)
    cfg: Config = request.app[CFG_KEY]
    progress = active_progress(progress_row, tick)
    progress_fields: dict[str, Any] = {}
    if progress:
        progress_fields["progress"] = progress
        if progress["state"] in {"stalled", "stopped", "failed"}:
            progress_fields.update(ok=False, reason=f"reconcile {progress['state']} in {progress['phase']}")
    return _json(
        {
            "ok": True,
            "daemon": "up",
            "tick_age_s": age,
            "node": cfg.node.name,
            "paused": bool(await store.kv_get("paused", False)),
            "draining": bool(await store.kv_get("draining", False)),
            "workdir": await _workdir_report(store, cfg),

            # #138: what the pipeline last verified. Read per request (not at
            # startup) so the deploy job's post-smoke write shows up without a
            # restart, and None until a deploy has gone green at all.
            "sha": read_last_good_sha(),
            **progress_fields,
        }
    )


async def _workdir_report(store: Store, cfg: Config) -> dict[str, Any]:
    """Workdir usage for the status screen, next to the disk gate (#177).

    The byte count is the *last measurement the workspace sweep recorded* —
    the sweep is the only thing that walks the trees, so reading its KV row
    keeps `healthz` cheap. When no sweep has run yet (a fresh daemon that has
    not ticked), compute it once and cache it.
    """
    node = cfg.node
    workdir = Path(node.workdir)
    usage = await store.kv_get(WORKDIR_USAGE_KEY, None)
    if not (isinstance(usage, dict) and usage.get("used_bytes") is not None):
        try:
            used, trees = await asyncio.to_thread(workdir_usage, workdir)
            usage = {"ts": datetime.now(UTC).isoformat(), "used_bytes": used, "trees": trees}
            with contextlib.suppress(Exception):
                await store.kv_set(WORKDIR_USAGE_KEY, usage)
        except Exception:  # noqa: BLE001 - disk info must never break healthz
            usage = None
    report: dict[str, Any] = {
        "workdir": str(workdir),
        "disk_max": node.disk_max,
        "keep_workspaces": node.keep_workspaces,
    }
    if usage is not None:
        report["used_bytes"] = int(usage["used_bytes"])
        report["trees"] = int(usage.get("trees") or 0)
        report["measured_at"] = usage.get("ts")
    try:
        stat = await asyncio.to_thread(shutil.disk_usage, workdir)
        report["disk_total_bytes"] = stat.total
        report["disk_used_fraction"] = round(stat.used / stat.total, 4) if stat.total else None
    except Exception:  # noqa: BLE001 - no statvfs on this platform/path; the bytes still show
        pass
    return report


async def status(request: web.Request) -> web.Response:
    store: Store = request.app[STORE_KEY]
    cfg: Config = request.app[CFG_KEY]
    stats = dict(await store.stats_for_watch())
    # The daemon's last tick report, so `fleet status` can show the unworked
    # backlog (#235). It is None until the first tick; a missing row is not an
    # error — the render side treats it as "count unknown, show nothing".
    stats["last_tick"] = await store.kv_get(TICK_REPORT_KEY, None)
    # The daemon's last tick *error*, if still fresh (#109): a tick that raised
    # in the last minute reads as `degraded`, with the message, until a tick
    # succeeds. `None` when healthy or when the row is too old to matter.
    stats["tick_error"] = fresh_tick_error(await store.kv_get(TICK_ERROR_KEY, None))

    # The budget gate's state (cornerstone/fleet#105): a tier at or over its
    # daily ceiling is withholding admission for every queued pod, and that has
    # to be in the status, not only a per-tick debug line. The ceiling lives in
    # config and the spend in the ledger, so this endpoint joins the two.
    stats["budget"] = await budget_gate_status(store, cfg)
    # A disabled alert channel must be visible where its absence hurts (#105):
    # the incident's only alert was an ntfy call logged "ntfy (disabled)".
    stats["alerts"] = "enabled" if cfg.ntfy.enabled else "disabled"
    return _json(stats)


async def ci_event(request: web.Request) -> web.Response:
    """A signed notification wakes the existing watcher; payload states are never trusted."""
    cfg = request.app[CFG_KEY]
    secret = os.environ.get(cfg.ci_webhook_secret_env, "")
    if not secret:
        raise Unauthorized("CI webhook is not configured")
    raw = await request.read()
    signature = request.headers.get("X-Gitea-Signature", "")
    expected = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    if (
        len(signature) != 64
        or any(char not in "0123456789abcdef" for char in signature)
        or not hmac.compare_digest(signature, expected)
    ):
        raise Unauthorized("invalid CI signature")
    try:
        payload = json.loads(raw)
    except ValueError:
        raise web.HTTPBadRequest(text="invalid JSON") from None
    if not isinstance(payload, dict):
        raise web.HTTPBadRequest(text="expected object")
    repository = payload.get("repository")
    if not isinstance(repository, dict):
        raise web.HTTPBadRequest(text="expected repository object")
    repo = repository.get("full_name")
    if not isinstance(repo, str):
        raise web.HTTPBadRequest(text="expected repository full_name")
    if repo not in cfg.repo_names:
        raise web.HTTPForbidden(text="repository is not managed by this Fleet")
    loop = request.app[RECONCILE_KEY]
    if loop is None:
        raise web.HTTPServiceUnavailable(text="CI watcher unavailable")
    # Coalesce deliveries in the controller; it reads current owned PR heads
    # and deduplicates transitions. An event cannot adopt a stranger's PR.
    if not loop.notify_ci():
        raise web.HTTPServiceUnavailable(text="CI watcher is shutting down")
    return _json({"ok": True, "queued": True}, status=202)


async def escalate_review(request: web.Request) -> web.Response:
    _require_token(request)
    store = request.app[STORE_KEY]
    loop = request.app[RECONCILE_KEY]
    run_id = request.match_info["run_id"]
    body = await _body(request)
    reason = str(body.get("reason") or "").strip()
    if not reason or len(reason) > 1000:
        raise web.HTTPBadRequest(text="give a bounded review escalation reason (1–1000 characters)")
    run = await store.get_run(run_id)
    attempt = await store.latest_attempt(run_id) if run else None
    if not attempt or not loop or attempt.state not in (State.REVIEW, State.PARKED):
        raise web.HTTPConflict(text="no reviewable attempt; preserve active and completed work")
    if (await store.get_policy(attempt.id)).paused:
        raise web.HTTPConflict(text="attempt is deliberately paused")
    pr = await loop.gitea.get_pr_for_branch(run.repo, attempt.branch or "")
    if not pr:
        raise web.HTTPConflict(text="no open PR for review")
    await store.kv_set(f"review.escalation:{run_id}", {"reason": reason, "head_sha": pr.head_sha})
    await store.add_event(
        attempt.id,
        "review.escalation",
        {
            "reason": reason,
            "head_sha": pr.head_sha,
            "by": str(body.get("by") or "api"),
        },
    )
    await store.update_attempt_state(attempt.id, State.REVIEW, reason="explicit paid review requested")
    await store.set_run_state(run_id, State.REVIEW, close=False)
    return _json({"ok": True, "run": run_id, "head_sha": pr.head_sha}, status=202)


async def requeue_run(request: web.Request) -> web.Response:
    """`POST /api/runs/{run_id}/requeue` — one more attempt on a parked or declined run (#303).

    The re-queue surfaces the loop's scan finds are the run's issue and PR
    (#198), and a subject-keyed run has neither by design (#222) — a held
    `plan-extract` park therefore has no trigger at all, and this is the
    surface that un-parks it. The body may carry `findings` (the re-attempt's
    spec, the way a hold comment carries it) and `by` (recorded on the ledger
    event, as every other write here). One request buys exactly one attempt:
    the key is the attempt that parked, so a re-park is a different request,
    but the same park does not burn a second one.
    """
    _require_token(request)
    loop = request.app[RECONCILE_KEY]
    run_id = request.match_info["run_id"]
    body = await _body(request)
    findings = str(body.get("findings") or "").strip()
    if len(findings) > 8000:
        # The ledger truncates at 8000 anyway; refusing here means the operator
        # is not told "it was accepted" for words that were then thrown away.
        raise _bad("findings must be at most 8000 characters")
    by = str(body.get("by") or "api")
    if loop is None or not hasattr(loop, "requeue_run"):
        raise web.HTTPServiceUnavailable(
            text=json.dumps({"ok": False, "error": "no reconcile loop in this process"}),
            content_type="application/json",
        )
    try:
        result = await loop.requeue_run(run_id, by=by, findings=findings)
    except RequeueError as exc:
        cls = {404: web.HTTPNotFound, 503: web.HTTPServiceUnavailable}.get(exc.status, web.HTTPConflict)
        raise cls(text=json.dumps({"ok": False, "error": str(exc)}), content_type="application/json") from exc
    return _json({"ok": True, **result}, status=202)


async def recover_extraction(request: web.Request) -> web.Response:
    """Authenticated, attempt-scoped recovery requested by an artifact consumer."""
    _require_token(request)
    body = await _body(request)
    attempt_id, uri = body.get("attempt"), body.get("uri")
    if not isinstance(attempt_id, str) or not attempt_id or not isinstance(uri, str) or not uri:
        raise _bad("attempt and uri must be nonempty strings")
    loop = request.app[RECONCILE_KEY]
    if loop is None:
        raise web.HTTPServiceUnavailable()
    try:
        result = await loop.recover_extraction(request.match_info["run_id"], attempt_id=attempt_id, uri=uri)
    except RequeueError as exc:
        cls = {404: web.HTTPNotFound, 503: web.HTTPServiceUnavailable}.get(exc.status, web.HTTPConflict)
        raise cls(text=json.dumps({"ok": False, "error": str(exc)}), content_type="application/json") from exc
    return _json({"ok": True, **result}, status=202)


async def crew_view(request: web.Request) -> web.Response:
    store = request.app[STORE_KEY]
    run_id = request.match_info["run_id"]
    if await store.get_run(run_id) is None:
        raise web.HTTPNotFound(text="no such run")
    snapshot = await store.crew_snapshot(await store.crew_root(run_id))
    usage = await store.paid_usage(await store.crew_root(run_id))
    return _json({"crew": snapshot, "paid_calls": json.loads(json.dumps(usage, default=str))})


async def list_attempts(request: web.Request) -> web.Response:
    store: Store = request.app[STORE_KEY]
    states = request.query.getall("state", None)
    attempts = await store.list_attempts(states if states else None)
    return _json({"attempts": [a.model_dump(mode="json") for a in attempts]})


async def get_attempt(request: web.Request) -> web.Response:
    store: Store = request.app[STORE_KEY]
    attempt_id = request.match_info["attempt_id"]
    attempt = await store.get_attempt(attempt_id)
    if attempt is None:
        raise web.HTTPNotFound(text='{"ok": false, "error": "no such attempt"}', content_type="application/json")
    events = await store.list_events(attempt_id=attempt_id, limit=200)
    workspaces = await store.list_events(attempt_id=attempt_id, kind=EventKind.ATTEMPT_START, limit=20)
    agents = await asyncio.to_thread(read_agents, [e.model_dump(mode="json") for e in workspaces])
    return _json({"attempt": attempt.model_dump(mode="json"), "events": [e.model_dump(mode="json") for e in events],
                  "agents": agents})


async def list_events(request: web.Request) -> web.Response:
    store: Store = request.app[STORE_KEY]
    kind = request.query.get("kind")
    since_raw = request.query.get("since")
    # Unparseable query values are the caller's mistake, not a server fault:
    # `?since=yesterday` and `?limit=x` both used to raise into a 500. `limit`
    # is clamped as well, so an unauthenticated caller cannot ask for the whole
    # events table in one read.
    try:
        since = datetime.fromisoformat(since_raw) if since_raw else None
    except ValueError:
        raise web.HTTPBadRequest(
            text='{"ok": false, "error": "since must be an ISO-8601 timestamp"}',
            content_type="application/json",
        ) from None
    try:
        limit = int(request.query.get("limit", 100))
    except ValueError:
        raise web.HTTPBadRequest(
            text='{"ok": false, "error": "limit must be an integer"}',
            content_type="application/json",
        ) from None
    limit = max(1, min(limit, MAX_EVENT_LIMIT))
    events = await store.list_events(kind=kind, since=since, limit=limit)
    return _json({"events": [e.model_dump(mode="json") for e in events]})


async def get_run(request: web.Request) -> web.Response:
    """`fleet graph <job>` — one run whole: attempts, events, PRs, questions, child issues.

    `ref` is a run id, `#issue`, or `owner/repo#issue` (newest run for the issue).
    """
    store: Store = request.app[STORE_KEY]
    document = await store.run_document(request.match_info["ref"])
    if document is None:
        raise web.HTTPNotFound(text='{"ok": false, "error": "no such run"}', content_type="application/json")
    return _json(document)


#: What a submitter may read out of a recorded artifact (#222, corner #1745).
#: A fixed vocabulary rather than "any file under the directory": the artifact
#: sits inside a pod's workspace, and the workspace holds a checkout.
ARTIFACT_FILES = frozenset({"facts.json", "scoreboard.json", "meta.json", "cover_form.json", "runner.log"})
ARTIFACT_PAGE_RE = re.compile(r"^pages/(\d{1,5})\.(txt|png)$")
_ARTIFACT_TYPES = {".json": "application/json", ".txt": "text/plain; charset=utf-8", ".png": "image/png"}


def artifact_member(name: str) -> str | None:
    """The relative path inside an artifact a request may name, or None."""
    if name in ARTIFACT_FILES or ARTIFACT_PAGE_RE.match(name):
        return name
    return None


async def get_run_artifact_file(request: web.Request) -> web.Response:
    """`GET /api/runs/{ref}/artifact/{name}` — one file out of the run's artifact.

    The other half of `deliver` (#222): the artifact is recorded on the run as a
    path on THIS node, and the submitter — corner's Dagster asset on another
    container — has no way to that path. So the daemon serves the files itself,
    read-only and open on the tailnet exactly like `GET /api/runs/{ref}`. Only
    the artifact's own members are reachable (`facts.json`, `scoreboard.json`,
    `meta.json`, `cover_form.json`, `runner.log`, `pages/<n>.txt|png`); the
    directory is a pod workspace and nothing else in it is anyone's business.
    Served whether or not the run delivered: a held run's `facts.json` and
    `runner.log` are what a person reads to see why the gate said no.
    """
    store: Store = request.app[STORE_KEY]
    document = await store.run_document(request.match_info["ref"])
    if document is None:
        raise web.HTTPNotFound(text='{"ok": false, "error": "no such run"}', content_type="application/json")
    artifact = document.get("artifact") or {}
    if not artifact.get("path"):
        raise web.HTTPNotFound(
            text='{"ok": false, "error": "the run has no recorded artifact"}', content_type="application/json"
        )
    member = artifact_member(request.match_info["name"])
    if member is None:
        raise web.HTTPNotFound(text='{"ok": false, "error": "not an artifact member"}', content_type="application/json")
    root = Path(str(artifact["path"])).resolve()
    target = (root / member).resolve()
    if root not in target.parents or not target.is_file():
        raise web.HTTPNotFound(
            text='{"ok": false, "error": "artifact file is not on disk (workspace pruned?)"}',
            content_type="application/json",
        )
    return web.FileResponse(
        target, headers={"Content-Type": _ARTIFACT_TYPES.get(target.suffix, "application/octet-stream")}
    )


async def graph(request: web.Request) -> web.Response:
    """`fleet graph` — pods, their models, claims, PRs, questions and child issues.

    Read-only and open on the tailnet, like `/api/attempts`: it is the same
    ledger the panel already serves, joined differently. `?since=` is the
    `--all` window (attempts that ended after that moment stay on the picture).
    """
    store: Store = request.app[STORE_KEY]
    repo = request.query.get("repo") or None
    since_raw = request.query.get("since")
    try:
        since = datetime.fromisoformat(since_raw) if since_raw else None
    except ValueError:
        raise web.HTTPBadRequest(
            text='{"ok": false, "error": "since must be an ISO-8601 timestamp"}',
            content_type="application/json",
        ) from None
    return _json(await store.graph_snapshot(repo, include_ended_since=since))


async def list_questions(request: web.Request) -> web.Response:
    store: Store = request.app[STORE_KEY]
    return _json({"questions": [q.model_dump(mode="json") for q in await store.list_open_questions()]})


async def list_claims(request: web.Request) -> web.Response:
    """`fleet graph --once` — the ledger's live claims. Read-only and open on the
    tailnet, like `/api/graph`: the same data the pods pane already shows."""
    store: Store = request.app[STORE_KEY]
    claims = await store.active_claims(request.query.get("repo") or None)
    return _json({"claims": [c.model_dump(mode="json") for c in claims]})


#: The event kinds the §12c runs graph reads: a PR from `push`/`ci`/`merge`, a
#: child issue from `tool.call`. Everything else (budget, lease, …) is noise.
RUNS_GRAPH_KINDS = ("push", "ci", "merge", "tool.call")


async def get_run_events(request: web.Request) -> web.Response:
    """`fleet graph --once` — one run's events, newest first. Defaults to the
    kinds the runs graph reads (`?kinds=` narrows further), so a long run's
    budget and lease noise cannot crowd the PR and child-issue facts out of the
    window."""
    store: Store = request.app[STORE_KEY]
    run_id = request.match_info["run_id"]
    if await store.get_run(run_id) is None:
        raise web.HTTPNotFound(text="no such run")
    kinds_raw = request.query.get("kinds")
    kinds = tuple(k for k in (s.strip() for s in kinds_raw.split(",")) if k) if kinds_raw else RUNS_GRAPH_KINDS
    try:
        limit = int(request.query.get("limit", 200))
    except ValueError:
        raise web.HTTPBadRequest(
            text='{"ok": false, "error": "limit must be an integer"}',
            content_type="application/json",
        ) from None
    limit = max(1, min(limit, MAX_EVENT_LIMIT))
    events = await store.list_run_events(run_id, kinds or None, limit=limit)
    return _json({"events": [e.model_dump(mode="json") for e in events]})


# ----------------------------------------------------------------- write side


async def answer_question(request: web.Request) -> web.Response:
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    body = await _body(request)
    qid = request.match_info["qid"]
    answer = str(body.get("answer", ""))
    by = str(body.get("by", "api"))
    if not answer:
        raise web.HTTPBadRequest(text='{"ok": false, "error": "answer required"}', content_type="application/json")
    try:
        ok = await store.answer_question(qid, answer, by=by)
    except QuestionArchived as exc:
        raise web.HTTPConflict(
            text=json.dumps({"ok": False, "error": str(exc), "qid": qid, "archived": True}),
            content_type="application/json",
        ) from exc
    except AlreadyAnswered as exc:
        raise web.HTTPConflict(
            text=json.dumps(
                {"ok": False, "error": str(exc), "qid": qid, "answer": exc.answer, "by": exc.by},
                default=str,
            ),
            content_type="application/json",
        ) from exc
    if not ok:
        raise web.HTTPNotFound(text='{"ok": false, "error": "no such question"}', content_type="application/json")
    return _json({"ok": True, "qid": qid, "answer": answer, "by": by})


async def eject_attempt(request: web.Request) -> web.Response:
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    body = await _body(request)
    attempt_id = request.match_info["attempt_id"]
    reason = str(body.get("reason", "ejected"))
    by = str(body.get("by", "api"))
    attempt = await store.get_attempt(attempt_id)
    if attempt is None:
        raise web.HTTPNotFound(text='{"ok": false, "error": "no such attempt"}', content_type="application/json")
    reconcile = request.app[RECONCILE_KEY]
    if reconcile is not None and hasattr(reconcile, "eject"):
        await reconcile.eject(attempt_id, reason, by=by)
    else:
        await store.add_event(
            attempt_id, EventKind.TOOL_CALL, {"tool": "eject", "ok": True, "reason": reason, "by": by}
        )
        await store.update_attempt_state(attempt_id, State.DECLINED, reason=f"ejected by {by}: {reason}"[:500])
    return _json({"ok": True, "attempt": attempt_id, "reason": reason, "by": by})


def _bad(message: str) -> web.HTTPBadRequest:
    """A 400 in this file's shape: `{"ok": false, "error": "..."}`."""
    return web.HTTPBadRequest(text=json.dumps({"ok": False, "error": message}), content_type="application/json")


def _subjects_from(body: dict[str, Any]) -> list[Any] | None:
    """`subject` / `subjects` from a create-run body, or None when it has neither.

    A bare string is accepted as shorthand for `{"ref": "<it>"}`: a submitter
    posting one document by hash should not have to spell out an object, and
    `fleet run --subject sha256:…` sends exactly that.
    """
    if body.get("subjects") is not None:
        many = body["subjects"]
        if not isinstance(many, list):
            raise _bad("subjects must be a list")
        return [{"ref": s} if isinstance(s, str) else s for s in many]
    if body.get("subject") is not None:
        one = body["subject"]
        return [{"ref": one} if isinstance(one, str) else one]
    return None


async def create_run(request: web.Request) -> web.Response:
    """Queue a run on demand: one issue (`fleet run`), or one/many subjects (#222).

    The daemon does this rather than the CLI so the run is opened with the same
    Gitea-informed title, labels and triage the label scan would have used, and
    so a hand-queued run is admitted by the same loop, under the same budgets,
    as every other one.

    `{workflow, subject}` or `{workflow, subjects: [...]}` opens subject-keyed
    runs instead — one run per subject, all sharing a `batch_id`. `issue` is
    then neither required nor accepted; `repo` still is, because the run's pod
    checks that repo out to find the entrypoint it runs.
    """
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    cfg: Config = request.app[CFG_KEY]
    body = await _body(request)
    repo = str(body.get("repo") or "").strip()
    subjects = _subjects_from(body)
    if not repo and subjects is not None:
        # A submitter names the workflow, not the checkout: which repo holds
        # the entrypoint is the fleet's configuration, not the caller's. The
        # issue path keeps requiring `repo` — there is no sane default for
        # "which repo is this issue number in".
        repo = cfg.repo_names[0] if cfg.repo_names else ""
    if not repo or repo.count("/") != 1:
        raise _bad("repo must be owner/name")
    by = str(body.get("by", "api"))
    if subjects is not None:
        return await _create_subject_runs(request, repo=repo, subjects=subjects, body=body, by=by)
    try:
        issue = int(body.get("issue"))
    except (TypeError, ValueError):
        raise _bad("issue must be a number, or post `subject`/`subjects` for a submit workflow") from None
    workflow = str(body["workflow"]) if body.get("workflow") else None
    harness = str(body["harness"]) if body.get("harness") else None
    model = str(body["model"]) if body.get("model") else None
    priority = str(body["priority"]) if body.get("priority") else None
    interactive = bool(body.get("interactive", False))
    reconcile = request.app[RECONCILE_KEY]
    try:
        if reconcile is not None and hasattr(reconcile, "queue_run"):
            result = await reconcile.queue_run(
                repo, issue, workflow=workflow, harness=harness, model=model, priority=priority,
                interactive=interactive, by=by
            )
        else:
            result = await queue_run(
                store,
                repo=repo,
                issue=issue,
                workflow=workflow or "bugfix",
                harness=harness,
                model=model,
                priority=priority,
                interactive=interactive,
                by=by,
                required_evidence=cfg.required_evidence("code-shaped"),
                default_harness=cfg.harness.ic,
            )
    except (QueueError, CrewError) as exc:
        raise web.HTTPConflict(
            text=json.dumps({"ok": False, "error": str(exc)}), content_type="application/json"
        ) from exc
    return _json({"ok": True, **result}, status=201)


async def _create_subject_runs(
    request: web.Request, *, repo: str, subjects: list[Any], body: dict[str, Any], by: str
) -> web.Response:
    """The submit path of `POST /api/runs` (#222)."""
    store: Store = request.app[STORE_KEY]
    workflow = str(body.get("workflow") or "").strip()
    if not workflow:
        raise _bad("workflow is required when posting a subject")
    if body.get("issue") is not None:
        raise _bad("a run is keyed by an issue or by a subject, never by both")
    model = str(body["model"]) if body.get("model") else None
    priority = str(body["priority"]) if body.get("priority") else None
    reconcile = request.app[RECONCILE_KEY]
    try:
        if reconcile is not None and hasattr(reconcile, "queue_subjects"):
            result = await reconcile.queue_subjects(
                repo, subjects, workflow=workflow, model=model, priority=priority, by=by
            )
        else:
            # No loop attached (tests, a store-only harness): the workflow
            # catalog is the loop's, so there is nothing here to check it
            # against and the queue is taken at face value.
            result = await queue_subject_runs(
                store, repo=repo, workflow=workflow, subjects=subjects, model=model, priority=priority, by=by
            )
    except QueueError as exc:
        # A malformed subject is the caller's mistake (400); "already open" is a
        # conflict. The submit path has no conflict case — re-extracting a
        # document is legitimate — so everything it raises is a bad request.
        raise _bad(str(exc)) from exc
    return _json({"ok": True, **result}, status=201)
# ------------------------------------------------------------ automations (§2.6)


async def list_automations(request: web.Request) -> web.Response:
    """`GET /api/automations` — the table `fleet automations` prints."""
    store: Store = request.app[STORE_KEY]
    cfg: Config = request.app[CFG_KEY]
    reconcile = request.app[RECONCILE_KEY]
    if reconcile is not None and hasattr(reconcile, "refresh_automation_overrides"):
        with contextlib.suppress(Exception):
            await reconcile.refresh_automation_overrides()
    overrides = getattr(reconcile, "_automation_overrides", {}) if reconcile is not None else {}
    schedules = {s.name: s for s in await store.list_schedules()}
    return _json({"ok": True, "automations": automation_rows(cfg, schedules, overrides)})


def _automation_or_404(cfg: Config, name: str) -> Any:
    automation = cfg.automation(name)
    if automation is None:
        raise web.HTTPNotFound(
            text=json.dumps({"ok": False, "error": f"no automation named {name!r}"}),
            content_type="application/json",
        )
    return automation


async def run_automation(request: web.Request) -> web.Response:
    """`POST /api/automations/{name}/run` — fire now, recorded as `by: human`.

    It runs in the request, not on the next tick, because the operator asking
    for it wants to see what it filed; the firing is bounded by the same
    `originate.max_proposals` cap as the clock's.
    """
    _require_token(request)
    cfg: Config = request.app[CFG_KEY]
    name = request.match_info["name"]
    automation = _automation_or_404(cfg, name)
    reconcile = request.app[RECONCILE_KEY]
    if reconcile is None or not hasattr(reconcile, "fire_automation"):
        raise web.HTTPServiceUnavailable(
            text=json.dumps({"ok": False, "error": "no reconcile loop in this process"}),
            content_type="application/json",
        )
    body = await _body(request)
    by = str(body.get("by") or "human")
    result = await reconcile.fire_automation(automation, by=by)
    return _json(result, status=200 if result.get("ok") else 500)


async def set_automation_enabled(request: web.Request) -> web.Response:
    """`POST /api/automations/{name}/enabled {"enabled": bool}` — the kv override.

    A row in `fleet.kv`, not an edit to `config.yaml`: the config file on the CT
    is a change-controlled artifact, and silencing a noisy automation at 3am
    must not require a PR. It survives restarts and the table shows it next to
    the configured value.
    """
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    cfg: Config = request.app[CFG_KEY]
    name = request.match_info["name"]
    _automation_or_404(cfg, name)
    body = await _body(request)
    if "enabled" not in body:
        raise web.HTTPBadRequest(
            text='{"ok": false, "error": "enabled must be true or false"}', content_type="application/json"
        )
    enabled = bool(body["enabled"])
    by = str(body.get("by") or "api")
    await store.kv_set(AUTOMATION_ENABLED_KEY.format(name=name), enabled)
    await store.add_event(None, EventKind.POLICY, {"automation": name, "enabled": enabled, "by": by})
    reconcile = request.app[RECONCILE_KEY]
    if reconcile is not None and hasattr(reconcile, "refresh_automation_overrides"):
        with contextlib.suppress(Exception):
            await reconcile.refresh_automation_overrides()
    return _json({"ok": True, "automation": name, "enabled": enabled, "by": by})


async def say_to_attempt(request: web.Request) -> web.Response:
    """Send a human message to a running pod (`fleet say`).

    Delivered on the pod's next fleet-mcp tool call: there is no channel into a
    headless process, and inventing one would put the message outside the
    ledger every other instruction to a pod goes through.
    """
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    body = await _body(request)
    attempt_id = request.match_info["attempt_id"]
    text = str(body.get("text", "")).strip()
    by = str(body.get("by", "api"))
    if not text:
        raise web.HTTPBadRequest(text='{"ok": false, "error": "text required"}', content_type="application/json")
    attempt = await store.get_attempt(attempt_id)
    if attempt is None:
        raise web.HTTPNotFound(text='{"ok": false, "error": "no such attempt"}', content_type="application/json")
    event_id = await store.add_message(attempt_id, text, by)
    return _json({"ok": True, "attempt": attempt_id, "event": event_id, "by": by, "state": str(attempt.state)})


async def set_policy(request: web.Request) -> web.Response:
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    body = await _body(request)
    attempt_id = request.match_info["attempt_id"]
    by = str(body.pop("by", "api"))
    current = (await store.get_policy(attempt_id)).model_dump(mode="json")
    merged = Policy.model_validate({**current, **{k: v for k, v in body.items() if v is not None}})
    await store.set_policy(attempt_id, merged, by=by)
    return _json({"ok": True, "attempt": attempt_id, "policy": merged.model_dump(mode="json")})


async def _set_paused(request: web.Request, paused: bool) -> web.Response:
    """`/api/pause` (optionally `{"drain": true}`) and `/api/resume`.

    Pause stops admission at the next tick; drain additionally lets the daemon
    finish what is running and exit — the same switch `fleetd` flips on SIGTERM.
    """
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    body = await _body(request)
    by = str(body.get("by", "api"))
    drain = bool(body.get("drain", False)) and paused
    await store.kv_set("paused", paused)
    await store.kv_set("draining", drain)
    reconcile = request.app[RECONCILE_KEY]
    if reconcile is not None and hasattr(reconcile, "draining"):
        reconcile.draining = drain
    await store.add_event(None, EventKind.POLICY, {"paused": paused, "draining": drain, "by": by, "scope": "daemon"})
    return _json({"ok": True, "paused": paused, "draining": drain, "by": by})


async def pause(request: web.Request) -> web.Response:
    return await _set_paused(request, True)


async def resume(request: web.Request) -> web.Response:
    return await _set_paused(request, False)


async def set_route(request: web.Request) -> web.Response:
    """A human correction to the routing decision (spec §6b/§9.1)."""
    _require_token(request)
    store: Store = request.app[STORE_KEY]
    cfg: Config = request.app[CFG_KEY]
    body = await _body(request)
    repo = request.match_info["repo"]
    issue = int(request.match_info["issue"])
    by = str(body.get("by", "api"))
    existing = await store.get_route(repo, issue)
    change_class = str(body.get("change_class") or (existing.change_class if existing else "code-shaped"))
    route = Route(
        repo=repo,
        issue=issue,
        labels_seen=(existing.labels_seen if existing else []),
        workflow=str(body.get("workflow") or (existing.workflow if existing else "bugfix")),
        change_class=change_class,
        risk=(existing.risk if existing else []),
        owner=str(body.get("owner") or (existing.owner if existing else "agent")),
        required_evidence=(
            list(body.get("required_evidence"))
            if body.get("required_evidence") is not None
            else (existing.required_evidence if existing else cfg.required_evidence(change_class))
        ),
        decided_by=f"human:{by}",
    )
    saved = await store.upsert_route(route)
    return _json({"ok": True, "route": saved.model_dump(mode="json")})


def _require_meetings(request: web.Request) -> None:
    cfg = request.app[CFG_KEY].meetings
    if not cfg.enabled:
        raise web.HTTPServiceUnavailable(text="meeting workflow is disabled")
    expected = os.environ.get(cfg.token_env, "")
    header = request.headers.get("Authorization", "")
    presented = header[7:].strip() if header.lower().startswith("bearer ") else ""
    admin = request.app[TOKEN_KEY]
    if not presented or not any(
        hmac.compare_digest(presented, str(candidate)) for candidate in (expected, admin) if candidate
    ):
        raise Unauthorized("bad or missing meetings token")


async def create_meeting(request: web.Request) -> web.Response:
    _require_meetings(request)
    try:
        body = MeetingRequest.model_validate(await _body(request))
    except ValidationError:
        raise web.HTTPBadRequest(text="invalid meeting request") from None
    job = await request.app[STORE_KEY].enqueue_meeting(body.job_id(), body.model_dump())
    return _json({"ok": True, "meeting": public_job(job)}, status=202)


async def list_meetings(request: web.Request) -> web.Response:
    _require_meetings(request)
    jobs = await request.app[STORE_KEY].list_meetings()
    return _json({"meetings": [public_job(job) for job in jobs]})


async def retry_meeting(request: web.Request) -> web.Response:
    _require_meetings(request)
    ok = await request.app[STORE_KEY].retry_meeting(request.match_info["meeting_id"])
    if not ok:
        raise web.HTTPConflict(text="meeting is not waiting for retry or parked")
    return _json({"ok": True})


# ---------------------------------------------------------------------- wiring


def build_app(
    store: Store,
    cfg: Config,
    *,
    token: str | None = None,
    reconcile: Any | None = None,
) -> web.Application:
    """The `fleetd` HTTP application. `token` defaults to `$<api.token_env>`."""
    app = web.Application()
    app[STORE_KEY] = store
    app[CFG_KEY] = cfg
    resolved = token if token is not None else cfg.api.token()
    app[TOKEN_KEY] = resolved
    app[RECONCILE_KEY] = reconcile
    from fleet.open_design_api import install as install_open_design

    install_open_design(app)
    from fleet.application_api import install as install_applications

    install_applications(app)
    if not resolved:
        # Failing closed is right; failing closed *silently* is not. The daemon
        # comes up looking healthy with every write endpoint 401ing, and the
        # operator finds out when `fleet eject` does not work during an
        # incident. Say it once, loudly, while someone is still reading the log.
        log.warning(
            "write API disabled: %s unset - run, say, answer, eject, policy, pause and route will all return 401",
            cfg.api.token_env,
        )
    app.add_routes(
        [
            web.get("/healthz", healthz),
            web.post("/webhooks/gitea/ci", ci_event),
            web.post("/api/runs/{run_id}/review-escalation", escalate_review),
            web.post("/api/runs/{run_id}/requeue", requeue_run),
            web.post("/api/runs/{run_id}/recover", recover_extraction),
            web.get("/api/crews/{run_id}", crew_view),
            web.post("/api/meetings", create_meeting),
            web.get("/api/meetings", list_meetings),
            web.post("/api/meetings/{meeting_id}/retry", retry_meeting),
            web.get("/api/status", status),
            web.get("/api/attempts", list_attempts),
            web.get("/api/attempts/{attempt_id}", get_attempt),
            web.get("/api/events", list_events),
            web.get("/api/graph", graph),
            web.get("/api/claims", list_claims),
            web.get("/api/runs/{run_id}/events", get_run_events),
            web.get(r"/api/runs/{ref:[^/]+}", get_run),
            web.get(r"/api/runs/{ref:[^/]+}/artifact/{name:.+}", get_run_artifact_file),
            web.get("/api/questions", list_questions),
            web.post("/api/questions/{qid}/answer", answer_question),
            web.post("/api/runs", create_run),
            web.post("/api/attempts/{attempt_id}/eject", eject_attempt),
            web.post("/api/attempts/{attempt_id}/say", say_to_attempt),
            web.post("/api/attempts/{attempt_id}/policy", set_policy),
            web.post("/api/pause", pause),
            web.post("/api/resume", resume),
            web.post(r"/api/routes/{repo:[^{}]+}/{issue:\d+}", set_route),
            web.get("/api/automations", list_automations),
            web.post("/api/automations/{name}/run", run_automation),
            web.post("/api/automations/{name}/enabled", set_automation_enabled),
        ]
    )
    return app


async def serve(app: web.Application, *, host: str, port: int) -> web.AppRunner:
    """Start the API in the daemon's own loop; the caller cleans it up."""
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    log.info("api listening on http://%s:%s", host, port)
    return runner


__all__ = ["TICK_KEY", "build_app", "serve"]
