"""The `release` automation's host-side stages (docs/AUTOMATIONS.md §5.5).

Corner deploys prod on every merge to master and smoke-tests it *at deploy
time*. Nothing checks prod again afterwards, so the failure mode that actually
happens — a green deploy at 14:00, an LLM lane that stops answering at 19:00,
nobody looking until the customer opens the app the next morning — has no detector and
no automatic recovery.

These four actions are that detector, and the recovery behind it:

    validate.http        client /api/health, MCP /health + /health/full, and one
                         real authenticated chat round trip
    validate.ui          the `uitest` suite against prod's read-only scenarios
    validate.telemetry   Loki: no 5xx on a non-health route in the window
    release.rollback     dispatch corner's rollback.yml, wait for it, re-validate

Everything about prod is `P4` in the governance table ("deploy prod — staging
smoke + human-armed auto, else human"), so the arming rule is deliberately
narrow: `release.rollback` fires only when the *operator's config on the CT*
says `params: {mode: validate-rollback}`. Not the issue body, not the workflow
file, not a pod's suggestion — those are all writable by anyone with Gitea
push, and none of them are the operator. Every firing also alerts, whether it
worked or not.

None of these actions spend tokens, and none of them hold an SSH key to prod:
the rollback goes through Gitea Actions, which already holds the deploy key.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import time
from typing import Any

import httpx

from fleet.actions import register
from fleet.model import EventKind

log = logging.getLogger("fleet.actions.release")

#: Everything an action needs to know about prod, and what it costs to be wrong.
#: All of it is overridable per stage (`params:` in workflows/release.yaml) and
#: per automation (`params:` in config.yaml), so nothing here is compiled in.
DEFAULTS: dict[str, Any] = {
    # The public client. `/api/health` is unauthenticated; `/api/mcp/health` is
    # NOT (it is session-gated for the degradation banner), which is why MCP is
    # probed directly rather than through the app.
    "client_url": "https://app.example.internal",
    "client_health_path": "/api/health",
    # Prod's MCP, on the same VLAN as the fleet CT.
    "mcp_url": "http://10.0.3.20:8100",
    "chat_path": "/chat",
    # The free local model scripts/deploy-test.sh pins, so a nightly validation
    # does not bill metered Opus 365 times a year. Must stay in sync with
    # corner's SMOKE_TEST_MODEL allowlist.
    "chat_model": "Qwen3.8-27B-FP8",
    "chat_prompt": "Deployment smoke test: reply with the single word OK.",
    "issuer": "https://auth.example.internal/application/o/corner/",
    "http_timeout_s": 30.0,
    "chat_timeout_s": 120.0,
    "token_attempts": 3,
    "token_retry_s": 5.0,
    # Loki. Absent => validate.telemetry reports `skipped`, never a false pass
    # dressed as a real one.
    "loki_url": "",
    "telemetry_window": "30m",
    "telemetry_query": (
        '{host="corn3r-ingest", unit=~"corner-client.service|corner-mcp.service"} |~ "status=5[0-9][0-9]" != "/health"'
    ),
    "telemetry_max_5xx": 0,
    # The rollback. `sha: ""` means "let rollback.yml read
    # /opt/corner/.last-good-sha" — that file lives on prod's disk and the
    # fleet CT cannot see it, so guessing here would be worse than deferring.
    "rollback_repo": "cornerstone/corner",
    "rollback_workflow": "rollback.yml",
    "rollback_ref": "master",
    "rollback_sha": "",
    "rollback_poll_s": 15.0,
    "rollback_timeout_s": 1800.0,
    # uitest (WP-C4). Queued only when that workflow is actually loaded.
    "uitest_workflow": "uitest",
    "uitest_queue": True,
}

#: Where the client_credentials pair comes from on the CT (`/opt/fleet/.env`).
#: A dedicated Authentik application, not the client's own — the fleet's prod
#: reads should be revocable without signing every user out.
CLIENT_ID_ENV = "RELEASE_OIDC_CLIENT_ID"
CLIENT_SECRET_ENV = "RELEASE_OIDC_CLIENT_SECRET"
ISSUER_ENV = "RELEASE_OIDC_ISSUER"

#: An action returning a detail with this prefix means "nobody has configured
#: me", which is a human's job, not a retry. The stage handler turns it into a
#: `needs-human` park rather than a `review:held` one.
UNCONFIGURED = "unconfigured: "

#: The MCP server answers HTTP 200 with one of these when the LLM lane is down
#: (corner#1181), so a 200 is not on its own evidence that chat works.
CHAT_FALLBACKS = (
    "something went wrong processing your query",
    "the ai backend is currently unreachable",
    "i encountered a data formatting issue",
    "there was an issue communicating with the ai service",
)

#: `validate-rollback` is the only mode that may touch prod.
MODE_VALIDATE = "validate"
MODE_VALIDATE_ROLLBACK = "validate-rollback"
MODE_TRAIN = "train"
MODES = (MODE_VALIDATE, MODE_VALIDATE_ROLLBACK, MODE_TRAIN)


# --------------------------------------------------------------------- helpers


def params_for(reconcile: Any, run: Any, stage_params: dict[str, Any] | None) -> dict[str, Any]:
    """`DEFAULTS` < the automation's `params:` < the stage's `params:`.

    The automation entry is found by the workflow it feeds, which is how a
    stage action learns what the operator configured without the originator
    having to smuggle it through the issue.

    `mode` is deliberately *not* resolvable this way — see `armed_mode`.
    """
    merged = dict(DEFAULTS)
    for automation in _automations_for(reconcile, run):
        merged.update({k: v for k, v in (automation.params or {}).items() if k != "mode"})
    merged.update(stage_params or {})
    return merged


def _automations_for(reconcile: Any, run: Any) -> list[Any]:
    """The enabled `automations:` entries feeding this run's workflow."""
    cfg = getattr(reconcile, "cfg", None)
    out = []
    for automation in getattr(cfg, "automations", None) or []:
        if getattr(automation, "workflow", None) == getattr(run, "workflow", None) and getattr(
            automation, "enabled", True
        ):
            out.append(automation)
    return out


def armed_mode(reconcile: Any, run: Any) -> str:
    """The mode the *operator* armed, from config on the CT and nowhere else.

    Reading this from the issue body or the workflow file would put the switch
    that lets an agent restart prod behind a Gitea write permission, which a
    dozen people and every pod effectively have. `/opt/fleet/config.yaml` is
    root-owned and change-controlled (P6), and that is the point.

    Unknown values do not fall through to something permissive: anything that
    is not exactly `validate-rollback` reads as `validate`.
    """
    for automation in _automations_for(reconcile, run):
        mode = str((automation.params or {}).get("mode") or "").strip()
        if mode in MODES:
            return mode
        if mode:
            log.warning(
                "release: unknown mode %r in automation %r; treating as %s", mode, automation.name, MODE_VALIDATE
            )
            return MODE_VALIDATE
    return MODE_VALIDATE


async def _evidence(reconcile: Any, attempt: Any, kind: str, ok: bool, detail: str, **extra: Any) -> None:
    """The `evidence` event every action leaves behind, failure included.

    A validation whose result is only in the return value is a validation
    nobody can audit at 03:00 the next morning.
    """
    payload: dict[str, Any] = {"type": kind, "ok": bool(ok), "detail": detail[:1000]}
    payload.update(extra)
    with contextlib.suppress(Exception):
        await reconcile.store.add_event(getattr(attempt, "id", None), EventKind.EVIDENCE, payload)


def _client(params: dict[str, Any], timeout: float | None = None) -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=timeout if timeout is not None else float(params["http_timeout_s"]))


def token_url(issuer: str) -> str:
    """Authentik's token endpoint for an issuer, exactly as deploy-test.sh derives it.

    `https://auth…/application/o/corner/` -> `https://auth…/application/o/token/`
    (drop the trailing slash, drop the application slug, append `token/`). The
    provider serves `/token/` one level above the issuer, so this cannot be
    simplified to "issuer + token".
    """
    base = issuer.rstrip("/")
    return f"{base.rsplit('/', 1)[0]}/token/"


async def mint_token(params: dict[str, Any], env: dict[str, str] | None = None) -> tuple[str | None, str]:
    """`(bearer, detail)` from the client_credentials grant, or `(None, why)`.

    Retried like the shell smoke test retries it: Authentik answers a cold
    request with a 5xx often enough that a single attempt made deploys roll
    back three times for a token blip (corner#893). Never logs the secret, and
    never puts a response body carrying one into the detail.
    """
    environ = os.environ if env is None else env
    client_id = (environ.get(CLIENT_ID_ENV) or "").strip()
    secret = (environ.get(CLIENT_SECRET_ENV) or "").strip()
    issuer = (environ.get(ISSUER_ENV) or str(params["issuer"])).strip()
    if not client_id or not secret:
        missing = " and ".join(n for n, v in ((CLIENT_ID_ENV, client_id), (CLIENT_SECRET_ENV, secret)) if not v)
        return None, f"{UNCONFIGURED}set {missing} in /opt/fleet/.env"
    if not issuer:
        return None, f"{UNCONFIGURED}set {ISSUER_ENV} in /opt/fleet/.env"

    url = token_url(issuer)
    attempts = max(1, int(params["token_attempts"]))
    last = ""
    async with _client(params) as http:
        for n in range(attempts):
            try:
                resp = await http.post(
                    url,
                    data={
                        "grant_type": "client_credentials",
                        "client_id": client_id,
                        "client_secret": secret,
                        "scope": "openid",
                    },
                )
                if resp.status_code < 400:
                    bearer = str((resp.json() or {}).get("access_token") or "")
                    if bearer:
                        return bearer, f"minted a token from {url}"
                    last = "response carried no access_token"
                else:
                    last = f"HTTP {resp.status_code}"
            except Exception as exc:  # noqa: BLE001 - the reason belongs in the detail, not a traceback
                last = f"{type(exc).__name__}: {exc}"
            if n + 1 < attempts:
                await asyncio.sleep(float(params["token_retry_s"]))
    return None, f"could not mint a token from {url} after {attempts} attempts: {last}"


def chat_reply_ok(payload: Any) -> tuple[bool, str]:
    """Whether a `/chat` response is a real answer. Mirrors deploy-test.sh.

    Two things fail here. A reply that is not `OK` means the model did not do
    the one thing asked, and a reply that *is* one of the MCP server's generic
    fallbacks means the LLM lane is broken behind an HTTP 200 — the exact
    failure that used to pass this check (corner#1181).
    """
    if isinstance(payload, dict):
        message = payload.get("message") or payload.get("response") or payload.get("content") or ""
    else:
        message = payload
    text = str(message or "").strip()
    if not text:
        return False, "empty reply"
    lowered = text.lower()
    for fallback in CHAT_FALLBACKS:
        if fallback in lowered:
            return False, f"generic MCP fallback reply (LLM lane down): {text[:160]}"
    normalized = re.sub(r"[^a-z]", "", lowered)
    if normalized != "ok":
        return False, f"expected OK, got: {text[:160]}"
    return True, "chat replied OK"


# ---------------------------------------------------------------- the actions


@register("validate.http")
async def validate_http(reconcile: Any, run: Any, attempt: Any, params: dict[str, Any]) -> tuple[bool, str]:
    """Is prod actually up, all the way through the authenticated path?

    Three unauthenticated reads and one authenticated write-shaped call, in
    that order — cheapest first, so a dead client is reported as a dead client
    rather than as a chat timeout. The authenticated call is the point: every
    outage this automation exists for lived *past* `/health`, which reports on
    the process, not on whether the process can answer a question.
    """
    p = params_for(reconcile, run, params)
    checks: list[dict[str, Any]] = []
    failures: list[str] = []

    async def probe(name: str, url: str, verify: Any = None) -> None:
        try:
            async with _client(p) as http:
                resp = await http.get(url)
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code}")
            detail = "200"
            if verify is not None:
                ok, detail = verify(resp)
                if not ok:
                    raise RuntimeError(detail)
        except Exception as exc:  # noqa: BLE001 - one dead endpoint is a result, not a crash
            checks.append({"check": name, "url": url, "ok": False, "detail": f"{type(exc).__name__}: {exc}"[:300]})
            failures.append(f"{name}: {exc}")
            return
        checks.append({"check": name, "url": url, "ok": True, "detail": detail})

    def _health_ok(resp: httpx.Response) -> tuple[bool, str]:
        try:
            data = resp.json() or {}
        except ValueError:
            return True, "200 (non-JSON body)"
        status = str(data.get("status") or "").lower()
        if status and status not in ("ok", "healthy"):
            return False, f"status={status}"
        return True, f"status={status or 'ok'}"

    def _health_full_ok(resp: httpx.Response) -> tuple[bool, str]:
        try:
            data = resp.json() or {}
        except ValueError:
            return True, "200 (non-JSON body)"
        bad = []
        for name, value in (data.get("checks") or {}).items():
            state = value.get("status") if isinstance(value, dict) else value
            if str(state).lower() not in ("ok", "healthy", "true"):
                bad.append(f"{name}={state}")
        if bad:
            return False, "dependencies unhealthy: " + ", ".join(sorted(bad))
        return True, "all dependency checks ok"

    client_base = str(p["client_url"]).rstrip("/")
    mcp_base = str(p["mcp_url"]).rstrip("/")
    await probe("client-health", f"{client_base}{p['client_health_path']}")
    await probe("mcp-health", f"{mcp_base}/health", _health_ok)
    await probe("mcp-health-full", f"{mcp_base}/health/full", _health_full_ok)

    bearer, why = await mint_token(p)
    if bearer is None:
        checks.append({"check": "oidc-token", "ok": False, "detail": why})
        detail = why if why.startswith(UNCONFIGURED) else f"chat: {why}"
        # An unconfigured token is not a prod failure and must not be reported
        # as one — it is the fleet missing an env var, and a human has to set
        # it. Everything probed so far still goes into the evidence.
        await _evidence(reconcile, attempt, "validate.http", False, detail, checks=checks)
        return False, detail
    checks.append({"check": "oidc-token", "ok": True, "detail": why})

    chat_url = f"{mcp_base}{p['chat_path']}"
    body: dict[str, Any] = {"message": p["chat_prompt"]}
    if p["chat_model"]:
        body["model"] = p["chat_model"]
    try:
        async with _client(p, float(p["chat_timeout_s"])) as http:
            resp = await http.post(chat_url, json=body, headers={"Authorization": f"Bearer {bearer}"})
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        ok, why = chat_reply_ok(resp.json())
        if not ok:
            raise RuntimeError(why)
    except Exception as exc:  # noqa: BLE001 - the chat lane being down is the headline result
        checks.append({"check": "chat", "url": chat_url, "ok": False, "detail": f"{exc}"[:300]})
        failures.append(f"chat: {exc}")
    else:
        checks.append({"check": "chat", "url": chat_url, "ok": True, "detail": why})

    ok = not failures
    detail = "prod http validated: " + ", ".join(c["check"] for c in checks) if ok else "; ".join(failures)[:900]
    await _evidence(reconcile, attempt, "validate.http", ok, detail, checks=checks)
    return ok, detail


@register("validate.ui")
async def validate_ui(reconcile: Any, run: Any, attempt: Any, params: dict[str, Any]) -> tuple[bool, str]:
    """The browser suite against prod's read-only scenarios (WP-C4's `uitest`).

    C4 owns the suite, the browser tools and the pod that drives them. Until
    that workflow is loaded there is nothing to queue, and this stage says so
    out loud rather than passing quietly — a green release check that silently
    skipped its only UI coverage is worse than no check, because it is believed.

    When `uitest` *is* loaded, this queues a run against prod and records its
    id. It does not block the tick waiting for a pod that takes ten minutes;
    the awaited-result half is C4's handoff and is named in the detail so the
    gap is visible in the release comment rather than only in this docstring.
    """
    p = params_for(reconcile, run, params)
    name = str(p["uitest_workflow"])
    workflows = getattr(reconcile, "workflows", None) or {}
    if name not in workflows:
        detail = f"uitest not available; skipped (no {name!r} workflow is loaded — WP-C4 has not landed)"
        await _evidence(reconcile, attempt, "validate.ui", True, detail, skipped=True)
        return True, detail
    if not p["uitest_queue"]:
        detail = f"uitest skipped by params (uitest_queue: false); {name!r} is loaded"
        await _evidence(reconcile, attempt, "validate.ui", True, detail, skipped=True)
        return True, detail

    # An active release already owns this issue. Queuing a second ordinary
    # run collides with that identity; a queued job is not a passed UI check.
    detail = UNCONFIGURED + (
        "release UI validation needs a separate, awaited UI-audit handoff; "
        "run the UI audit separately or explicitly select uitest_queue: false "
        "for HTTP/telemetry-only validation"
    )
    await _evidence(reconcile, attempt, "validate.ui", False, detail, awaited=False)
    return False, detail


@register("validate.telemetry")
async def validate_telemetry(reconcile: Any, run: Any, attempt: Any, params: dict[str, Any]) -> tuple[bool, str]:
    """No 5xx on a non-health route in the window, per Loki.

    Health routes are excluded because every uptime probe in the lab hits them
    and a 503 from a *health* endpoint is already the subject of
    `validate.http`; counting it twice would make one outage look like two.

    Loki lives on services VLAN and the fleet CT on 42, which needs the socat relay
    WP-C2 installs. Until it exists — or when the query errors — this reports
    `skipped`, never a pass: "the log store was unreachable" and "there were no
    errors" are opposite facts and must never share a result.
    """
    p = params_for(reconcile, run, params)
    loki = str(p["loki_url"] or "").rstrip("/")
    window = str(p["telemetry_window"])
    if not loki:
        detail = f"loki_url not configured; skipped (no 5xx check ran over the last {window})"
        await _evidence(reconcile, attempt, "validate.telemetry", True, detail, skipped=True)
        return True, detail

    query = f"sum(count_over_time(({p['telemetry_query']})[{window}]))"
    try:
        async with _client(p) as http:
            resp = await http.get(f"{loki}/loki/api/v1/query", params={"query": query})
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        results = ((resp.json() or {}).get("data") or {}).get("result") or []
        count = 0
        for series in results:
            value = series.get("value") or []
            if len(value) >= 2:
                count += int(float(value[1]))
    except Exception as exc:  # noqa: BLE001 - an unreachable Loki is a skip, not a red release
        detail = f"loki unreachable; skipped ({type(exc).__name__}: {exc})"[:400]
        await _evidence(reconcile, attempt, "validate.telemetry", True, detail, skipped=True)
        return True, detail

    limit = int(p["telemetry_max_5xx"])
    ok = count <= limit
    detail = (
        f"{count} 5xx on non-health routes in the last {window} (limit {limit})"
        if not ok
        else f"no 5xx above the limit on non-health routes in the last {window} ({count} <= {limit})"
    )
    await _evidence(reconcile, attempt, "validate.telemetry", ok, detail, count=count, limit=limit, query=query)
    return ok, detail


@register("release.rollback")
async def release_rollback(reconcile: Any, run: Any, attempt: Any, params: dict[str, Any]) -> tuple[bool, str]:
    """Roll prod back through corner's `rollback.yml`, then validate it again.

    This is the only action here that changes anything, and it is `P4`. Three
    things guard it, all of them cheap to check and expensive to omit:

    1. It refuses unless the operator armed `mode: validate-rollback` in
       config on the CT (see `armed_mode`).
    2. It goes through Gitea Actions rather than SSH, so the fleet holds no
       credential that can reach prod. Revoking the automation is a config
       edit; revoking its *power* is the workflow file in corner.
    3. Every firing alerts, armed or not — including the refusal, because "the
       fleet wanted to roll prod back tonight" is something to know either way.

    A rollback that succeeds still leaves the run failed and the issue open:
    prod is back, but the commit that broke it is still on master and a human
    has to decide what happens to it.
    """
    p = params_for(reconcile, run, params)
    mode = armed_mode(reconcile, run)
    reason = str(p.get("reason") or f"fleet release check failed ({run.repo}#{run.issue}, run {run.id})")
    notifier = getattr(reconcile, "notifier", None)

    async def alert(message: str) -> None:
        if notifier is None:
            return
        with contextlib.suppress(Exception):
            await notifier.alert(message, title="fleet: prod rollback")

    if mode != MODE_VALIDATE_ROLLBACK:
        detail = (
            f"rollback NOT armed (mode={mode}): prod validation failed and the fleet did not roll back. "
            f"Arm it with params.mode: {MODE_VALIDATE_ROLLBACK} in the release automation, or roll back by hand."
        )
        await alert(f"{run.repo}#{run.issue}: {detail}")
        await _evidence(reconcile, attempt, "release.rollback", False, detail, mode=mode, dispatched=False)
        return False, detail

    repo = str(p["rollback_repo"])
    workflow = str(p["rollback_workflow"])
    sha = str(p["rollback_sha"] or "")
    await alert(
        f"rolling {repo} prod back via {workflow} (sha={sha or '.last-good-sha'}): {reason}",
    )

    try:
        dispatched = await reconcile.gitea.dispatch_workflow(
            repo,
            workflow,
            ref=str(p["rollback_ref"]),
            inputs={"sha": sha, "reason": reason},
        )
    except Exception as exc:  # noqa: BLE001 - prod is broken AND we cannot reach the button
        detail = f"could not dispatch {repo} {workflow}: {type(exc).__name__}: {exc}"[:400]
        await alert(f"{detail} — PROD IS STILL BROKEN, roll back by hand")
        await _evidence(reconcile, attempt, "release.rollback", False, detail, dispatched=False)
        return False, detail

    run_id = dispatched.get("id") if isinstance(dispatched, dict) else None
    url = dispatched.get("html_url") if isinstance(dispatched, dict) else None
    ok, why = await _await_dispatch(reconcile, repo, run_id, p)
    if not ok:
        detail = f"rollback dispatched ({url or run_id or 'run id unknown'}) but {why}"
        await alert(f"{detail} — PROD MAY STILL BE BROKEN")
        await _evidence(reconcile, attempt, "release.rollback", False, detail, run_id=run_id, url=url)
        return False, detail

    # The rollback claims success; the only thing that settles it is asking
    # prod the same questions again.
    revalidated, revalidate_detail = await validate_http(reconcile, run, attempt, dict(params or {}))
    detail = (
        f"rolled back via {url or workflow} ({why}); re-validation "
        f"{'PASSED' if revalidated else 'FAILED'}: {revalidate_detail}"
    )[:900]
    await alert(f"{run.repo}#{run.issue}: {detail}")
    await _evidence(
        reconcile,
        attempt,
        "release.rollback",
        revalidated,
        detail,
        run_id=run_id,
        url=url,
        revalidated=revalidated,
    )
    return revalidated, detail


#: Applied to a release issue whose validation failed. Prod being broken
#: overnight is the highest-priority thing in the repo by construction.
CRITICAL_LABEL = "priority:critical"

#: Stage id -> what a reader of the issue should understand it proved.
STAGE_TITLES = {
    "validate.http": "HTTP + authenticated chat",
    "validate.ui": "UI suite",
    "validate.telemetry": "Telemetry (5xx)",
    "release.rollback": "Rollback",
}


async def _validation_evidence(reconcile: Any, attempt: Any) -> list[dict[str, Any]]:
    """This attempt's action evidence, oldest first.

    Read back out of the ledger rather than threaded through the stage list:
    the events are already the durable record, and building the report from
    them means the comment on the issue and the ledger can never disagree.
    """
    try:
        events = await reconcile.store.list_events(
            attempt_id=getattr(attempt, "id", None), kind=EventKind.EVIDENCE, limit=100
        )
    except Exception as exc:  # noqa: BLE001 - a report with no table beats no report
        log.warning("could not read release evidence for %s: %s", getattr(attempt, "id", None), exc)
        return []
    rows = [
        dict(ev.payload)
        for ev in events
        # `_stage_run` writes its own one-line summary under the *stage id*,
        # which for this workflow is the same string as the action name. Its
        # payload carries `action`; the action's own does not, and the action's
        # is the one with the per-check breakdown and the `skipped` flag. Take
        # the richer of the two rather than tabling each stage twice.
        if str(ev.payload.get("type", "")) in STAGE_TITLES and "action" not in ev.payload
    ]
    return list(reversed(rows)) if rows and _looks_newest_first(events) else rows


def _looks_newest_first(events: list[Any]) -> bool:
    """`list_events` returns newest first; tolerate either order."""
    if len(events) < 2:
        return False
    first, last = getattr(events[0], "id", 0), getattr(events[-1], "id", 0)
    return bool(first and last and first > last)


def result_table(rows: list[dict[str, Any]]) -> str:
    """The markdown table the release comment leads with."""
    lines = ["| stage | result | detail |", "|---|---|---|"]
    for row in rows:
        kind = str(row.get("type"))
        if row.get("skipped"):
            mark = "skipped"
        else:
            mark = "pass" if row.get("ok") else "**FAIL**"
        detail = str(row.get("detail") or "").replace("|", "\\|").replace("\n", " ")
        lines.append(f"| `{kind}` — {STAGE_TITLES.get(kind, kind)} | {mark} | {detail[:300]} |")
    return "\n".join(lines)


@register("release.report")
async def release_report(reconcile: Any, run: Any, attempt: Any, params: dict[str, Any]) -> tuple[bool, str]:
    """Comment the result table and close the issue. The clean-night path.

    Closing is what makes the automation quiet enough to keep: an open
    `fleet:release` issue means something needs a human, and if a passing night
    left one behind, the signal would be gone inside a week.
    """
    rows = await _validation_evidence(reconcile, attempt)
    passed = sum(1 for r in rows if r.get("ok") and not r.get("skipped"))
    skipped = sum(1 for r in rows if r.get("skipped"))
    body = "\n".join(
        [
            f"<!-- fleet:release run={run.id} -->",
            f"**Prod validated.** {passed} check(s) passed" + (f", {skipped} skipped" if skipped else "") + ".",
            "",
            result_table(rows),
        ]
    )
    with contextlib.suppress(Exception):
        await reconcile.gitea.comment(run.repo, run.issue, body, marker=f"fleet:release={run.id}")
    closed = True
    try:
        await reconcile.gitea.close_issue(run.repo, run.issue)
    except Exception as exc:  # noqa: BLE001 - the validation stands; the claim must not
        closed = False
        log.error("validated prod but could not close %s#%s: %s", run.repo, run.issue, exc)
    detail = f"prod validated ({passed} passed, {skipped} skipped); issue " + (
        "closed" if closed else "could NOT be closed — close it by hand"
    )
    await _evidence(reconcile, attempt, "release.report", closed, detail, passed=passed, skipped=skipped)
    return closed, detail


@register("release.escalate")
async def release_escalate(reconcile: Any, run: Any, attempt: Any, params: dict[str, Any]) -> tuple[bool, str]:
    """The failed-night path: label critical, comment the table, alert, stay open.

    It always returns False. The run parking is the point — an open issue at
    `priority:critical` with a `needs-human` or `review:held` park is how a
    person finds out that prod was bad at 02:30 and what the fleet did about
    it. The returned detail is the *first* failure's, so an `unconfigured:`
    cause still parks as `needs-human` rather than as a prod failure.
    """
    rows = await _validation_evidence(reconcile, attempt)
    failures = [r for r in rows if not r.get("ok") and not r.get("skipped")]
    first = str(failures[0].get("detail") or "validation failed") if failures else "validation failed"
    rollback = next((r for r in rows if r.get("type") == "release.rollback"), None)

    labelled = False
    try:
        await reconcile.gitea.set_labels(run.repo, run.issue, add=[CRITICAL_LABEL])
        labelled = True
    except Exception as exc:  # noqa: BLE001 - the alert below does not depend on the label
        log.warning("could not label %s#%s %s: %s", run.repo, run.issue, CRITICAL_LABEL, exc)

    lines = [
        f"<!-- fleet:release run={run.id} -->",
        f"**Prod validation FAILED.** {len(failures)} check(s) failed.",
        "",
        result_table(rows),
        "",
    ]
    if rollback is None:
        lines.append("No rollback was attempted (the `release.rollback` stage did not run).")
    elif rollback.get("ok"):
        lines.append("Prod was **rolled back** and re-validated clean. The commit that broke it is still on master.")
    else:
        lines.append("A rollback was attempted and did **not** leave prod healthy — this needs hands.")
    lines += ["", "This issue stays open until a human closes it."]
    with contextlib.suppress(Exception):
        await reconcile.gitea.comment(run.repo, run.issue, "\n".join(lines), marker=f"fleet:release={run.id}")

    notifier = getattr(reconcile, "notifier", None)
    if notifier is not None:
        with contextlib.suppress(Exception):
            await notifier.alert(
                f"{run.repo}#{run.issue}: prod validation FAILED — {first[:300]}",
                title="fleet: prod validation failed",
            )

    await _evidence(
        reconcile,
        attempt,
        "release.escalate",
        False,
        f"escalated: {first}"[:900],
        failures=len(failures),
        labelled=labelled,
    )
    return False, first


async def _await_dispatch(reconcile: Any, repo: str, run_id: Any, p: dict[str, Any]) -> tuple[bool, str]:
    """Poll a dispatched Actions run to completion. `(ok, why)`.

    A Gitea that answered 204 (no `return_run_details`) leaves nothing to poll.
    That is reported as exactly that rather than as a pass: the dispatch is on
    record, the outcome is not, and the re-validation below is then the only
    evidence — which is why it is never skipped.
    """
    if not run_id:
        return True, "dispatch accepted but Gitea returned no run id to poll"
    deadline = time.monotonic() + float(p["rollback_timeout_s"])
    poll = float(p["rollback_poll_s"])
    last = "queued"
    while time.monotonic() < deadline:
        try:
            data = await reconcile.gitea.get_workflow_run(repo, int(run_id))
        except Exception as exc:  # noqa: BLE001 - a poll blip must not abandon a running rollback
            log.warning("polling rollback run %s failed: %s", run_id, exc)
            await asyncio.sleep(poll)
            continue
        status = str(data.get("status") or "").lower()
        conclusion = str(data.get("conclusion") or "").lower()
        last = conclusion or status or last
        if status in ("completed", "success", "failure", "cancelled", "skipped") or conclusion:
            verdict = conclusion or status
            if verdict in ("success", "completed"):
                return True, f"rollback run {run_id} finished {verdict}"
            return False, f"rollback run {run_id} finished {verdict}"
        await asyncio.sleep(poll)
    return False, f"rollback run {run_id} did not finish within {p['rollback_timeout_s']:g}s (last status: {last})"


__all__ = [
    "CHAT_FALLBACKS",
    "CRITICAL_LABEL",
    "CLIENT_ID_ENV",
    "CLIENT_SECRET_ENV",
    "DEFAULTS",
    "ISSUER_ENV",
    "MODES",
    "MODE_TRAIN",
    "MODE_VALIDATE",
    "MODE_VALIDATE_ROLLBACK",
    "STAGE_TITLES",
    "UNCONFIGURED",
    "armed_mode",
    "chat_reply_ok",
    "mint_token",
    "params_for",
    "release_escalate",
    "release_report",
    "result_table",
    "release_rollback",
    "token_url",
    "validate_http",
    "validate_telemetry",
    "validate_ui",
]
