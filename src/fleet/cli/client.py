"""One client interface, two backends (spec §6b).

`fleet` is HTTP-first: on a laptop it talks to `fleetd`'s API at `FLEET_URL`; on
the fleet container (and in tests) `--pg` / `FLEET_PG_URL` points it straight at
the ledger.  The TUI and the action verbs only ever see :class:`FleetClient`, so
neither knows which one it got.

Both backends return plain JSON-shaped dicts and lists — never pydantic models —
because the HTTP backend cannot produce anything else and the two must be
interchangeable.

Liveness
--------
`/healthz` is the daemon's own answer over HTTP.  Against Postgres there is no
daemon to ask, so `PgClient.healthz()` reads the completed `tick` receipt and
the active `tick-progress` record. A completed pass or actual in-pass progress
within :data:`HEARTBEAT_STALE_S` proves liveness; a stalled operation does not.
HTTP can distinguish a responsive process from a stalled reconcile operation.
"""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

import httpx

from fleet import config as config_mod
from fleet.admit import budget_gate_status
from fleet.agent_activity import read_agents
from fleet.model import EventKind, Outcome, Route, State
from fleet.progress import PROGRESS_KEY, PROGRESS_STALE_S, active_progress
from fleet.queue import QueueError, queue_run, queue_subject_runs
from fleet.schedule import automation_rows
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
from fleet.workflow import load_workflows, workflows_dir

#: Where the API lives when nothing says otherwise.
DEFAULT_URL = "https://fleet.example.internal"

URL_ENV = "FLEET_URL"
PG_URL_ENV = "FLEET_PG_URL"
#: Read first; `FLEET_ADMIN_TOKEN` is the same token under the daemon's name.
TOKEN_ENVS = ("FLEET_TOKEN", "FLEET_ADMIN_TOKEN")

#: Completed-tick receipt; in-progress passes also publish PROGRESS_KEY.
#: It is :data:`fleet.store.TICK_KEY` — the key the reconcile loop actually
#: writes — and not a second spelling of it: this constant said `heartbeat`
#: while the loop wrote `tick`, so `fleet status --pg` called a healthy daemon
#: down. Aliased rather than renamed because the CLI's vocabulary is "heartbeat".
HEARTBEAT_KEY = TICK_KEY
#: A heartbeat older than this reads as a dead daemon (ticks are 10s by default).
HEARTBEAT_STALE_S = PROGRESS_STALE_S

DEFAULT_TIMEOUT = 10.0


class FleetError(RuntimeError):
    """A backend refused or could not answer. Carries a human-readable line."""


def _now() -> datetime:
    return datetime.now(UTC)


def _age_s(ts: Any) -> float | None:
    if not ts:
        return None
    if isinstance(ts, datetime):
        moment = ts
    else:
        try:
            moment = datetime.fromisoformat(str(ts))
        except ValueError:
            return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return (_now() - moment).total_seconds()


async def _status_with_last_tick(store: Store) -> dict[str, Any]:
    """`stats_for_watch()` plus the daemon's last tick report as `last_tick`.

    Both backends merge the same kv row (`TICK_REPORT_KEY`), so `fleet status`
    reads the unworked backlog the same way over HTTP and `--pg` (#235).
    """
    stats = dict(await store.stats_for_watch())
    stats["last_tick"] = await store.kv_get(TICK_REPORT_KEY, None)
    # The daemon's last tick error, if still fresh (#109): the same kv row the
    # daemon writes when a tick raises, so `--pg` and HTTP agree on degraded.
    stats["tick_error"] = fresh_tick_error(await store.kv_get(TICK_ERROR_KEY, None))

    # The budget gate's state and the alert channel (cornerstone/fleet#105)
    # join config with the ledger. Over HTTP the daemon makes that join; over
    # `--pg` the node's own config is the stand-in. A missing or broken config
    # file is not a status error: the keys stay absent and the render side
    # shows nothing, like `last_tick`.
    cfg = _config_or_none()
    if cfg is not None:
        stats["budget"] = await budget_gate_status(store, cfg)
        stats["alerts"] = "enabled" if cfg.ntfy.enabled else "disabled"
    return stats


async def _health_from_store(store: Store) -> dict[str, Any]:
    """The `--pg` healthz payload, in one store session.

    Progress is read before the completed-tick receipt: a pass that finishes
    between the two reads must not pair its idle marker with an older receipt.
    """
    progress_row = await store.kv_get(PROGRESS_KEY)
    beat = await store.kv_get(HEARTBEAT_KEY)
    ts = beat.get("ts") if isinstance(beat, dict) else beat
    age = _age_s(ts)
    progress = active_progress(progress_row, beat)
    up = age is not None and age <= HEARTBEAT_STALE_S
    if progress and progress["state"] == "running":
        up = True
    if not up:
        if fresh_tick_error(await store.kv_get(TICK_ERROR_KEY)) is not None:
            up = True
    out: dict[str, Any] = {
        "ok": up,
        "daemon": "up" if up else "down",
        "tick_age_s": None if age is None else int(age),
        "sha": read_last_good_sha(),
    }
    if progress:
        out["progress"] = progress
        if progress.get("node"):
            out["node"] = progress["node"]
        if progress["state"] in {"stalled", "stopped", "failed"}:
            out.update(ok=False, daemon="up" if progress["state"] == "failed" else "down")
            out["reason"] = f"reconcile {progress['state']} in {progress['phase']}"
    if not progress and isinstance(beat, dict) and beat.get("node"):
        out["node"] = beat["node"]
    usage = await store.kv_get(WORKDIR_USAGE_KEY)
    if isinstance(usage, dict) and usage.get("used_bytes") is not None:
        out["workdir"] = {
            "used_bytes": int(usage["used_bytes"]),
            "trees": int(usage.get("trees") or 0),
            "measured_at": usage.get("ts"),
        }
    if age is None and not up and "reason" not in out:
        out["reason"] = "no heartbeat in fleet.kv"
    elif not up and "reason" not in out:
        out["reason"] = f"heartbeat {int(age)}s old"
    return out


async def _watch_snapshot(store: Store) -> tuple[dict[str, Any], dict[str, Any]]:
    """Status and healthz in one event-loop hop for `fleet watch`."""
    stats = await _status_with_last_tick(store)
    health = await _health_from_store(store)
    return stats, health


def _config_or_none() -> config_mod.Config | None:
    """The node's config, or `None` when there is no file to read (or it fails)."""
    path = config_mod.config_path()
    if not (path.exists() or os.environ.get(config_mod.CONFIG_ENV)):
        return None
    try:
        return config_mod.load(path)
    except Exception:  # noqa: BLE001 - a broken config must not take status down
        return None


class FleetClient:
    """The surface the CLI and TUI are written against.

    Every method is synchronous: click commands and the curses loop are both
    synchronous, and the TUI keeps the UI responsive by calling these on a
    worker thread rather than by being async itself.
    """

    #: Set by the backends so the header can say where the data came from.
    origin: str = "?"

    def status(self) -> dict[str, Any]:
        """`store.stats_for_watch()` — everything the panel draws."""
        raise NotImplementedError

    def healthz(self) -> dict[str, Any]:
        """`{"ok", "daemon": "up"|"down", "tick_age_s"}`."""
        raise NotImplementedError

    def watch_snapshot(self) -> tuple[dict[str, Any], dict[str, Any]]:
        """One refresh of `(status, healthz)` for `fleet watch`.

        The default issues both reads; backends that can overlap or join them
        should override so a 5s panel refresh is one round trip, not two.
        """
        return self.status(), self.healthz()

    def attempts(self, state: str | None = None) -> list[dict[str, Any]]:
        raise NotImplementedError

    def attempt(self, attempt_id: str) -> dict[str, Any]:
        """`{"attempt": {...}, "run": {...}|None, "events": [...]}`."""
        raise NotImplementedError

    def events(
        self, kind: str | None = None, since: str | datetime | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        raise NotImplementedError

    def questions(self) -> list[dict[str, Any]]:
        raise NotImplementedError

    def graph(self, repo: str | None = None, since: str | datetime | None = None) -> dict[str, Any]:
        """`store.graph_snapshot()` — pods, models, claims, PRs, questions, child issues."""
        raise NotImplementedError

    def run(self, ref: str) -> dict[str, Any]:
        """`store.run_document()` — one job whole. Raises FleetError when there is no such run."""
        raise NotImplementedError

    def claims(self, repo: str | None = None) -> list[dict[str, Any]]:
        """`store.active_claims()` — unreleased claims of live attempts, oldest first."""
        raise NotImplementedError

    def run_events(self, run_id: str, kinds: Sequence[str] | None = None) -> list[dict[str, Any]]:
        """`store.list_run_events()` — one run's events, newest first.

        `kinds` narrows to the event kinds a view reads, so a long run's budget
        and lease noise cannot crowd the view's facts out of the window.
        """
        raise NotImplementedError

    def answer(self, qid: str, answer: str, by: str) -> dict[str, Any]:
        raise NotImplementedError

    def eject(self, attempt_id: str, reason: str, by: str) -> dict[str, Any]:
        raise NotImplementedError

    def set_policy(self, attempt_id: str, patch: dict[str, Any], by: str) -> dict[str, Any]:
        raise NotImplementedError

    def pause(self, by: str, drain: bool = False) -> dict[str, Any]:
        raise NotImplementedError

    def resume(self, by: str) -> dict[str, Any]:
        raise NotImplementedError

    def route(self, repo: str, issue: int, patch: dict[str, Any], by: str) -> dict[str, Any]:
        raise NotImplementedError

    def create_run(self, repo: str, issue: int | None, patch: dict[str, Any], by: str) -> dict[str, Any]:
        """Queue a run (`fleet run`). `patch` carries the overrides.

        `issue` is None when `patch` carries `subjects` — a submit workflow's
        runs are keyed by subject, not by an issue number (#222).
        """
        raise NotImplementedError

    def say(self, attempt_id: str, text: str, by: str) -> dict[str, Any]:
        """Queue a message for a running pod (`fleet say`)."""
        raise NotImplementedError

    def merit(self, area: str | None = None, model_name: str | None = None) -> list[dict[str, Any]]:
        """Merit score per (model_name, prompt_version, effort, area) — the `fleet.merit` view."""
        raise NotImplementedError

    def automations(self) -> list[dict[str, Any]]:
        """The `automations:` table with each one's clock row (docs/AUTOMATIONS.md §2.6)."""
        raise NotImplementedError

    def run_automation(self, name: str, by: str) -> dict[str, Any]:
        """Fire one automation now. Needs the daemon: only it has the loop."""
        raise NotImplementedError

    def set_automation_enabled(self, name: str, enabled: bool, by: str) -> dict[str, Any]:
        """Write the `automation:<name>:enabled` kv override."""
        raise NotImplementedError

    def close(self) -> None:
        """Release whatever the backend holds. Safe to call twice."""

    def __enter__(self) -> FleetClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class _LoopThread:
    """A private event loop on a daemon thread, so one asyncpg pool survives calls.

    Opening a pool per command would be honest but slow, and `fleet watch`
    refreshes every few seconds; the loop is started lazily on first use.
    """

    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def _ensure(self) -> asyncio.AbstractEventLoop:
        with self._lock:
            if self._loop is None:
                loop = asyncio.new_event_loop()
                thread = threading.Thread(target=loop.run_forever, name="fleet-pg", daemon=True)
                thread.start()
                self._loop, self._thread = loop, thread
            return self._loop

    def submit(self, coro: Coroutine[Any, Any, Any]) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self._ensure()).result()

    def close(self) -> None:
        with self._lock:
            loop, thread = self._loop, self._thread
            self._loop, self._thread = None, None
        if loop is None:
            return
        loop.call_soon_threadsafe(loop.stop)
        if thread is not None:
            thread.join(timeout=5)
        loop.close()


class PgClient(FleetClient):
    """Direct ledger access: what runs on the fleet container and under pytest."""

    def __init__(self, pg_url: str, *, node: str = "fleet-cli") -> None:
        self.pg_url = pg_url
        self.node = node
        self.origin = f"pg:{pg_url.rsplit('@', 1)[-1]}"
        self._loop = _LoopThread()
        self._store: Store | None = None

    # -------------------------------------------------------------- plumbing

    async def _ensure_store(self) -> Store:
        if self._store is None:
            self._store = await Store.connect(self.pg_url, node=self.node, min_size=1, max_size=4)
        return self._store

    def _call(self, work: Callable[[Store], Coroutine[Any, Any, Any]]) -> Any:
        async def run() -> Any:
            return await work(await self._ensure_store())

        try:
            return self._loop.submit(run())
        except FleetError:
            raise
        except Exception as exc:  # noqa: BLE001 - every backend failure reads the same to the CLI
            raise FleetError(f"{type(exc).__name__}: {exc}") from exc

    def close(self) -> None:
        store, self._store = self._store, None
        if store is not None:
            try:
                self._loop.submit(store.close())
            except Exception:  # noqa: BLE001 - closing must not raise over a dead loop
                pass
        self._loop.close()

    # ----------------------------------------------------------------- reads

    def status(self) -> dict[str, Any]:
        return self._call(_status_with_last_tick)

    def healthz(self) -> dict[str, Any]:
        return self._call(_health_from_store)

    def watch_snapshot(self) -> tuple[dict[str, Any], dict[str, Any]]:
        return self._call(_watch_snapshot)

    def attempts(self, state: str | None = None) -> list[dict[str, Any]]:
        states = [state] if state else None
        rows = self._call(lambda s: s.list_attempts(states))
        return [a.model_dump(mode="json") for a in rows]

    def attempt(self, attempt_id: str) -> dict[str, Any]:
        async def work(s: Store) -> dict[str, Any]:
            attempt = await s.get_attempt(attempt_id)
            if attempt is None:
                raise FleetError(f"no such attempt: {attempt_id}")
            run = await s.get_run(attempt.run_id)
            events = await s.list_events(attempt_id=attempt_id, limit=200)
            workspaces = await s.list_events(attempt_id=attempt_id, kind=EventKind.ATTEMPT_START, limit=20)
            agents = await asyncio.to_thread(read_agents, [e.model_dump(mode="json") for e in workspaces])
            return {
                "attempt": attempt.model_dump(mode="json"),
                "run": run.model_dump(mode="json") if run else None,
                "events": [e.model_dump(mode="json") for e in events],
                "agents": agents,
            }

        return self._call(work)

    def events(
        self, kind: str | None = None, since: str | datetime | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        moment = since if isinstance(since, datetime | None) else datetime.fromisoformat(str(since))
        rows = self._call(lambda s: s.list_events(kind=kind, since=moment, limit=limit))
        return [e.model_dump(mode="json") for e in rows]

    def questions(self) -> list[dict[str, Any]]:
        rows = self._call(lambda s: s.list_open_questions())
        return [q.model_dump(mode="json") for q in rows]

    def graph(self, repo: str | None = None, since: str | datetime | None = None) -> dict[str, Any]:
        moment = since if isinstance(since, datetime | None) else datetime.fromisoformat(str(since))
        return self._call(lambda s: s.graph_snapshot(repo, include_ended_since=moment))

    def run(self, ref: str) -> dict[str, Any]:
        document = self._call(lambda s: s.run_document(ref))
        if document is None:
            raise FleetError(f"no such run: {ref}")
        return document

    def claims(self, repo: str | None = None) -> list[dict[str, Any]]:
        rows = self._call(lambda s: s.active_claims(repo))
        return [c.model_dump(mode="json") for c in rows]

    def run_events(self, run_id: str, kinds: Sequence[str] | None = None) -> list[dict[str, Any]]:
        rows = self._call(lambda s: s.list_run_events(run_id, kinds))
        return [e.model_dump(mode="json") for e in rows]

    # ---------------------------------------------------------------- writes

    def answer(self, qid: str, answer: str, by: str) -> dict[str, Any]:
        try:
            ok = self._call(lambda s: s.answer_question(qid, answer, by=by))
        except (AlreadyAnswered, QuestionArchived) as exc:
            # The standing answer is the useful half of the refusal: the
            # operator's next move is to read it, not to retry.
            raise FleetError(str(exc)) from exc
        if not ok:
            raise FleetError(f"no open question with qid {qid}")
        return {"ok": True, "qid": qid, "answer": answer, "by": by}

    def eject(self, attempt_id: str, reason: str, by: str) -> dict[str, Any]:
        async def work(s: Store) -> dict[str, Any]:
            async with s.transaction():
                await s.add_event(attempt_id, EventKind.ATTEMPT_END, {"action": "eject", "reason": reason, "by": by})
                attempt = await s.update_attempt_state(
                    attempt_id, State.DECLINED, outcome=Outcome.DECLINED, reason=f"ejected by {by}: {reason}"
                )
            return {"ok": True, "attempt": attempt.model_dump(mode="json")}

        return self._call(work)

    def set_policy(self, attempt_id: str, patch: dict[str, Any], by: str) -> dict[str, Any]:
        async def work(s: Store) -> dict[str, Any]:
            current = (await s.get_policy(attempt_id)).model_dump(mode="json")
            current.update({k: v for k, v in patch.items() if v is not None})
            policy = await s.set_policy(attempt_id, current, by=by)
            return {"ok": True, "attempt": attempt_id, "policy": policy.model_dump(mode="json")}

        return self._call(work)

    def create_run(self, repo: str, issue: int | None, patch: dict[str, Any], by: str) -> dict[str, Any]:
        """Queue offline with the node's configured workflow and evidence policy.

        No Gitea lookup is needed, so an issue without an existing route uses
        the configured code-shaped evidence defaults. Existing triage survives.
        Missing workflow catalogs retain the legacy fallback; a named workflow
        missing from a populated catalog is a mistake, never an open policy.
        """

        if patch.get("subjects"):
            return {"ok": True, **self._call(lambda s: self._queue_subjects(s, repo, patch, by))}

        async def work(s: Store) -> dict[str, Any]:
            path = config_mod.config_path()
            # A bare --pg remains useful without a config file. An explicitly
            # selected missing/broken config must fail rather than drop policy.
            cfg = (
                config_mod.load(path) if path.exists() or os.environ.get(config_mod.CONFIG_ENV) else config_mod.Config()
            )
            workflows = load_workflows(workflows_dir(path), cfg)
            name = str(patch.get("workflow") or "bugfix")
            workflow = workflows.get(name)
            if workflows and workflow is None:
                raise FleetError(f"unknown workflow {name!r}; available: {', '.join(sorted(workflows))}")
            if workflow is not None and workflow.executor not in {"code", "actions"}:
                raise FleetError(f"workflow {name!r} is not a code workflow")
            stage = workflow.stage("fix") if workflow else None
            pod = stage.pod if stage else None
            return await queue_run(
                s,
                repo=repo,
                issue=issue,
                workflow=name,
                harness=(str(patch["harness"]) if patch.get("harness") else None),
                model=(str(patch["model"]) if patch.get("model") else None),
                priority=(str(patch["priority"]) if patch.get("priority") else None),
                interactive=bool(patch.get("interactive", False)),
                by=by,
                default_harness=(pod.harness if pod and pod.harness else cfg.harness.ic),
                policy_tools=list(pod.tools) if pod else [],
                required_evidence=cfg.required_evidence("code-shaped"),
            )

        return {"ok": True, **self._call(work)}

    async def _queue_subjects(self, s: Store, repo: str, patch: dict[str, Any], by: str) -> dict[str, Any]:
        """The `--subject` path of `fleet run` over `--pg` (#222).

        The same three checks the daemon makes — the workflow exists, is an
        `extract` one, and is submit-triggered — because this backend is the
        one used when there is no daemon to make them.
        """
        path = config_mod.config_path()
        cfg = config_mod.load(path) if path.exists() or os.environ.get(config_mod.CONFIG_ENV) else config_mod.Config()
        workflows = load_workflows(workflows_dir(path), cfg)
        name = str(patch.get("workflow") or "")
        workflow = workflows.get(name)
        if workflow is None:
            known = ", ".join(sorted(n for n, w in workflows.items() if w.executor == "extract")) or "(none)"
            raise FleetError(f"unknown workflow {name!r}; submit workflows on this fleet: {known}")
        if workflow.executor != "extract" or not workflow.submit_only:
            raise FleetError(f"workflow {name!r} is not a submit-triggered extract workflow")
        target = repo or (cfg.repo_names[0] if cfg.repo_names else "")
        if not target:
            raise FleetError("no repo configured and none given: --repo owner/name")
        entries = workflow.entry_stages()
        pod = entries[0].pod if entries else None
        model = str(patch["model"]) if patch.get("model") else None
        if model is None:
            model = next(
                (str(st.pod.model) for st in reversed(entries) if st.pod and st.pod.model), cfg.models.extract
            )
        try:
            return await queue_subject_runs(
                s,
                repo=target,
                workflow=name,
                subjects=list(patch["subjects"]),
                harness=(pod.harness if pod and pod.harness else "runner"),
                model=model,
                priority=(str(patch["priority"]) if patch.get("priority") else None),
                by=by,
            )
        except QueueError as exc:
            raise FleetError(str(exc)) from exc

    def say(self, attempt_id: str, text: str, by: str) -> dict[str, Any]:
        async def work(s: Store) -> dict[str, Any]:
            attempt = await s.get_attempt(attempt_id)
            if attempt is None:
                raise FleetError(f"no such attempt: {attempt_id}")
            event_id = await s.add_message(attempt_id, text, by)
            return {"ok": True, "attempt": attempt_id, "event": event_id, "by": by, "state": str(attempt.state)}

        return self._call(work)

    def _set_paused(self, paused: bool, by: str, *, drain: bool = False) -> dict[str, Any]:
        """Flip the pause/drain switches straight in Postgres (`--pg`, no daemon).

        This writes KV only. The HTTP path additionally sets `reconcile.draining`
        on the live daemon object (`api.py:296-298`), so over `--pg` the running
        loop picks the change up when it next re-reads KV rather than instantly.
        """

        async def work(s: Store) -> dict[str, Any]:
            # Resume (or a plain pause) also clears the drain switch, matching the
            # server's `/api/pause`/`/api/resume` behaviour (api._set_paused).
            await s.kv_set("paused", paused)
            await s.kv_set("draining", drain)
            event = {"paused": paused, "draining": drain, "by": by, "scope": "daemon"}
            await s.add_event(None, EventKind.POLICY, event)
            return {"ok": True, "paused": paused, "draining": drain, "by": by}

        return self._call(work)

    def pause(self, by: str, drain: bool = False) -> dict[str, Any]:
        return self._set_paused(True, by, drain=drain)

    def resume(self, by: str) -> dict[str, Any]:
        return self._set_paused(False, by)

    def merit(self, area: str | None = None, model_name: str | None = None) -> list[dict[str, Any]]:
        return self._call(lambda s: s.merit(area=area, model_name=model_name))

    def automations(self) -> list[dict[str, Any]]:
        cfg = _load_config()

        async def work(s: Store) -> list[dict[str, Any]]:
            schedules = {row.name: row for row in await s.list_schedules()}
            overrides: dict[str, bool] = {}
            for automation in getattr(cfg, "automations", []) or []:
                value = await s.kv_get(f"automation:{automation.name}:enabled")
                if value is not None:
                    overrides[automation.name] = bool(value)
            return automation_rows(cfg, schedules, overrides)

        return self._call(work)

    def run_automation(self, name: str, by: str) -> dict[str, Any]:
        # Firing means running an originator and writing to Gitea, which is the
        # daemon's job and needs its config, its client and its loop. Saying so
        # beats a half-firing from a CLI process that has none of them.
        raise FleetError(f"firing {name!r} needs the daemon: run `fleet --url <fleetd> automations run {name}`")

    def set_automation_enabled(self, name: str, enabled: bool, by: str) -> dict[str, Any]:
        async def work(s: Store) -> dict[str, Any]:
            await s.kv_set(f"automation:{name}:enabled", bool(enabled))
            await s.add_event(None, EventKind.POLICY, {"automation": name, "enabled": bool(enabled), "by": by})
            return {"ok": True, "automation": name, "enabled": bool(enabled), "by": by}

        return self._call(work)

    def route(self, repo: str, issue: int, patch: dict[str, Any], by: str) -> dict[str, Any]:
        async def work(s: Store) -> dict[str, Any]:
            existing = await s.get_route(repo, issue)
            if existing is not None:
                data = existing.model_dump()
                data.update({k: v for k, v in patch.items() if v is not None})
            else:
                data = {
                    "repo": repo,
                    "issue": issue,
                    "labels_seen": [],
                    "workflow": "bugfix",
                    "change_class": "code-shaped",
                    "owner": "agent",
                    "required_evidence": [],
                    **{k: v for k, v in patch.items() if v is not None},
                }
            data["repo"], data["issue"] = repo, issue
            data["decided_by"] = f"human:{by}"
            async with s.transaction():
                route = await s.upsert_route(Route.model_validate(data))
                await s.add_event(None, EventKind.ROUTE, {"repo": repo, "issue": issue, "owner": route.owner, "by": by})
            return {"ok": True, "route": route.model_dump(mode="json")}

        return self._call(work)


class HttpClient(FleetClient):
    """`fleetd`'s HTTP API (spec §6b). Reads are open; writes carry the bearer token."""

    def __init__(self, base_url: str = DEFAULT_URL, token: str | None = None, *, timeout: float = DEFAULT_TIMEOUT):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.origin = self.base_url
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout)

    def close(self) -> None:
        self._client.close()

    # -------------------------------------------------------------- plumbing

    def _headers(self, write: bool) -> dict[str, str]:
        if write and self.token:
            return {"Authorization": f"Bearer {self.token}"}
        return {}

    def _request(self, method: str, path: str, *, params: Any = None, json: Any = None) -> Any:
        write = method != "GET"
        try:
            response = self._client.request(method, path, params=params, json=json, headers=self._headers(write))
        except httpx.HTTPError as exc:
            raise FleetError(f"{self.base_url}{path}: {exc}") from exc
        if response.status_code >= 400:
            detail = response.text.strip()
            if response.status_code in (401, 403) and not self.token:
                detail = f"{detail} (no token: set {' or '.join(TOKEN_ENVS)})".strip()
            raise FleetError(f"{method} {path} → {response.status_code}: {detail[:300]}")
        if not response.content:
            return {}
        try:
            return response.json()
        except ValueError as exc:
            raise FleetError(f"{method} {path}: response was not JSON") from exc

    @staticmethod
    def _as_list(payload: Any, key: str) -> list[dict[str, Any]]:
        """Accept both a bare list and `{"<key>": [...]}` so an API tweak cannot break the panel."""
        if isinstance(payload, dict):
            payload = payload.get(key, [])
        return list(payload or [])

    # ----------------------------------------------------------------- reads

    def status(self) -> dict[str, Any]:
        payload = self._request("GET", "/api/status")
        return payload.get("status", payload) if isinstance(payload, dict) else {}

    def healthz(self) -> dict[str, Any]:
        try:
            payload = self._request("GET", "/healthz")
        except FleetError as exc:
            return {"ok": False, "daemon": "down", "tick_age_s": None, "reason": str(exc)}
        return dict(payload) if isinstance(payload, dict) else {"ok": False, "daemon": "down"}

    def watch_snapshot(self) -> tuple[dict[str, Any], dict[str, Any]]:
        """Overlap the heavy `/api/status` query with the cheap `/healthz` probe."""
        with ThreadPoolExecutor(max_workers=2) as pool:
            status_f = pool.submit(self.status)
            health_f = pool.submit(self.healthz)
            return status_f.result(), health_f.result()

    def attempts(self, state: str | None = None) -> list[dict[str, Any]]:
        params = {"state": state} if state else None
        return self._as_list(self._request("GET", "/api/attempts", params=params), "attempts")

    def attempt(self, attempt_id: str) -> dict[str, Any]:
        payload = self._request("GET", f"/api/attempts/{attempt_id}")
        return dict(payload) if isinstance(payload, dict) else {}

    def events(
        self, kind: str | None = None, since: str | datetime | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit}
        if kind:
            params["kind"] = kind
        if since is not None:
            params["since"] = since.isoformat() if isinstance(since, datetime) else str(since)
        return self._as_list(self._request("GET", "/api/events", params=params), "events")

    def questions(self) -> list[dict[str, Any]]:
        return self._as_list(self._request("GET", "/api/questions"), "questions")

    def graph(self, repo: str | None = None, since: str | datetime | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if repo:
            params["repo"] = repo
        if since is not None:
            params["since"] = since.isoformat() if isinstance(since, datetime) else str(since)
        payload = self._request("GET", "/api/graph", params=params or None)
        return dict(payload) if isinstance(payload, dict) else {}

    def run(self, ref: str) -> dict[str, Any]:
        from urllib.parse import quote

        payload = self._request("GET", f"/api/runs/{quote(ref, safe='')}")
        return dict(payload) if isinstance(payload, dict) else {}

    def claims(self, repo: str | None = None) -> list[dict[str, Any]]:
        params = {"repo": repo} if repo else None
        return self._as_list(self._request("GET", "/api/claims", params=params), "claims")

    def run_events(self, run_id: str, kinds: Sequence[str] | None = None) -> list[dict[str, Any]]:
        from urllib.parse import quote

        params = {"kinds": ",".join(kinds)} if kinds else None
        return self._as_list(
            self._request("GET", f"/api/runs/{quote(run_id, safe='')}/events", params=params), "events"
        )

    # ---------------------------------------------------------------- writes

    def answer(self, qid: str, answer: str, by: str) -> dict[str, Any]:
        return self._request("POST", f"/api/questions/{qid}/answer", json={"answer": answer, "by": by})

    def eject(self, attempt_id: str, reason: str, by: str) -> dict[str, Any]:
        return self._request("POST", f"/api/attempts/{attempt_id}/eject", json={"reason": reason, "by": by})

    def set_policy(self, attempt_id: str, patch: dict[str, Any], by: str) -> dict[str, Any]:
        return self._request("POST", f"/api/attempts/{attempt_id}/policy", json={**patch, "by": by})

    def pause(self, by: str, drain: bool = False) -> dict[str, Any]:
        return self._request("POST", "/api/pause", json={"by": by, "drain": drain})

    def resume(self, by: str) -> dict[str, Any]:
        return self._request("POST", "/api/resume", json={"by": by})

    def route(self, repo: str, issue: int, patch: dict[str, Any], by: str) -> dict[str, Any]:
        return self._request("POST", f"/api/routes/{repo}/{issue}", json={**patch, "by": by})

    def create_run(self, repo: str, issue: int | None, patch: dict[str, Any], by: str) -> dict[str, Any]:
        body: dict[str, Any] = {**patch, "by": by}
        if repo:
            body["repo"] = repo
        # `issue: null` alongside `subjects` would be read as "both keys given"
        # and rejected, which is right — so send the key only when there is one.
        if issue is not None:
            body["issue"] = issue
        return self._request("POST", "/api/runs", json=body)

    def say(self, attempt_id: str, text: str, by: str) -> dict[str, Any]:
        return self._request("POST", f"/api/attempts/{attempt_id}/say", json={"text": text, "by": by})

    def automations(self) -> list[dict[str, Any]]:
        payload = self._request("GET", "/api/automations")
        return list(payload.get("automations") or []) if isinstance(payload, dict) else []

    def run_automation(self, name: str, by: str) -> dict[str, Any]:
        return self._request("POST", f"/api/automations/{name}/run", json={"by": by})

    def set_automation_enabled(self, name: str, enabled: bool, by: str) -> dict[str, Any]:
        return self._request("POST", f"/api/automations/{name}/enabled", json={"enabled": bool(enabled), "by": by})


def _load_config() -> Any:
    """The config file, for the direct-Postgres backend's `automations` table.

    `automations:` lives in the file, not in the ledger, so a CLI talking
    straight to Postgres has to read it. A missing or broken file is not fatal:
    the table comes back empty and the schedules are still there to be seen.
    """
    from fleet import config as fleet_config  # noqa: PLC0415 - avoids a cycle at import time

    try:
        return fleet_config.load()
    except (FileNotFoundError, ValueError, OSError):
        return fleet_config.Config()


def token_from_env(env: dict[str, str] | None = None) -> str | None:
    src = os.environ if env is None else env
    for name in TOKEN_ENVS:
        if src.get(name):
            return src[name]
    return None


def make_client(pg: str | None = None, url: str | None = None, *, token: str | None = None) -> FleetClient:
    """Resolve a backend: `--pg`/`FLEET_PG_URL` wins, otherwise `FLEET_URL` (spec §6b)."""
    pg_url = pg or os.environ.get(PG_URL_ENV)
    if pg_url:
        return PgClient(pg_url)
    return HttpClient(url or os.environ.get(URL_ENV) or DEFAULT_URL, token or token_from_env())


__all__ = [
    "DEFAULT_TIMEOUT",
    "DEFAULT_URL",
    "HEARTBEAT_KEY",
    "HEARTBEAT_STALE_S",
    "PG_URL_ENV",
    "TOKEN_ENVS",
    "URL_ENV",
    "FleetClient",
    "FleetError",
    "HttpClient",
    "PgClient",
    "make_client",
    "token_from_env",
]
