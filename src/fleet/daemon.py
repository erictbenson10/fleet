"""`fleetd` — migrate, serve the API, tick until told to stop (spec §9).

The daemon owns nothing important. Its whole job is to keep a reconcile loop
and an HTTP surface alive next to a database that already holds the truth, so
that `SIGKILL -9` costs exactly one lease TTL of wall time and no attempts.

Logs are JSON lines on stdout: systemd captures them, promtail ships them, and
`journalctl -o cat | jq` reads them.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import signal
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from fleet import api as api_mod
from fleet import config as config_mod
from fleet.config import Config
from fleet.db.migrate import migrate
from fleet.eventlog import EventLog
from fleet.gitea import FakeGitea, GiteaClient
from fleet.mcp_tools.gitea_ops import AGENT_LABEL
from fleet.meetings import MeetingWorker
from fleet.reconcile import ADVISORY_LABEL, HELD_LABEL, NEEDS_HUMAN_LABEL, REQUEUE_LABEL, Reconcile
from fleet.sandbox import reap_orphans
from fleet.sentinel import workdir_budget_warning
from fleet.store import Store
from fleet.workflow import load_workflow, workflow_error_message, workflows_dir

log = logging.getLogger("fleet.daemon")

#: JSON list of issues to seed a `FakeGitea` with when no Gitea token is set —
#: how `fleetd` is exercised in tests and on a dev box with no credentials.
FAKE_GITEA_ENV = "FLEET_FAKE_GITEA"

#: Every label fleet applies to issues, or whose absence breaks the dispatch
#: workflow: `from:agent` on agent-filed issues, `review:held` /
#: `review:advisory` when a run parks, `needs-human` when a merge-time rebase
#: conflicts (a pod cannot resolve it — only a human rebase can), and
#: `agent-ready`, the label a human puts on an issue to hand it to the fleet.
#: Guaranteed to exist on every configured repo at startup — one idempotent
#: POST per missing one (cornerstone/fleet#106): a repo lacking one parks with
#: `labelled=false` and no human signal, and a label cannot be created on the
#: fly while a park is happening, so the daemon creates it before the first
#: tick.
MANAGED_LABELS = (AGENT_LABEL, ADVISORY_LABEL, HELD_LABEL, NEEDS_HUMAN_LABEL, REQUEUE_LABEL, "agent-ready")


class JsonFormatter(logging.Formatter):
    """One JSON object per line: ts, level, logger, msg (+ exception when there is one)."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname.lower(),
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    # `httpx` (one INFO line per request) and `httpcore` (every connection
    # state transition, at DEBUG — ~10 lines per Gitea GET, one GET per queued
    # attempt per tick) inherit the root level, so a daemon running at debug
    # once filled the journal with 3.1 GB of `httpcore.http11` lines on the
    # gated root disk (cornerstone/fleet#178). Clamp both to WARNING whatever
    # the root level is — `fleet.*` can stay at debug — and let
    # FLEET_LOG_HTTP=1 restore only the single `httpx` INFO request line.
    httpx_level = logging.INFO if os.environ.get("FLEET_LOG_HTTP") == "1" else logging.WARNING
    logging.getLogger("httpx").setLevel(httpx_level)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def build_gitea(cfg: Config) -> Any:
    """A real client when a token is configured; otherwise an in-memory fake.

    A daemon with no Gitea credentials is a dev or test daemon — it should
    still run the whole loop, just against a world nobody else can see.
    """
    token = cfg.gitea.token()
    if token:
        return GiteaClient(cfg.gitea.url, token)
    fake = FakeGitea()
    raw = os.environ.get(FAKE_GITEA_ENV)
    if raw:
        for item in json.loads(raw):
            fake.seed_issue(
                item["repo"],
                int(item["number"]),
                item.get("title", f"issue {item['number']}"),
                body=item.get("body", ""),
                labels=list(item.get("labels", [])),
            )
    log.warning("no %s in the environment: running against an in-memory Gitea", cfg.gitea.token_env)
    return fake


async def ensure_repo_labels(gitea: Any, repos: Sequence[str], labels: Sequence[str] = MANAGED_LABELS) -> None:
    """Ensure `labels` exist on every repo; warn and continue on failure.

    A repo the token cannot write (or a Gitea that is down) must not hold the
    daemon back: the missing label then shows up as `labelled=false` at park
    time, which `fleet held` makes visible. Creating the labels is one
    idempotent POST per missing label per repo, so every startup re-checks —
    a repo added to `repos:` later is covered by the next restart.
    """
    for repo in repos:
        try:
            created = await gitea.ensure_labels(repo, labels)
        except Exception as exc:  # noqa: BLE001 - a missing label starts; the park shows it
            log.warning("could not ensure label(s) %s on %s: %s", ", ".join(labels), repo, exc)
            continue
        if created:
            log.info("ensured labels on %s: created %s", repo, ", ".join(created))


async def run(
    cfg: Config, *, once: bool = False, config_path: str | None = None, events_log: str | None = None
) -> int:
    """Migrate, start the API, tick until SIGTERM/SIGINT."""
    pg_url = config_mod.pg_url(cfg)
    await migrate(pg_url)
    store = await Store.connect(pg_url, node=cfg.node.name)
    if events_log:
        # A best-effort JSONL mirror of `fleet.events` for promtail (issue #10,
        # spec §12b): it never raises into the ledger, and when the flag is
        # absent nothing here happens at all.
        writer: EventLog | None = EventLog(events_log)
        store.on_event = writer.on_event
    else:
        writer = None
    gitea = build_gitea(cfg)
    # Every label fleet applies must exist on every repo it may land on: Gitea
    # 404s a label the repo does not have, so a park cannot label and the run
    # sits with no human signal (cornerstone/fleet#106). One idempotent POST
    # per missing label; a failure warns and starts (see ensure_repo_labels).
    await ensure_repo_labels(gitea, cfg.repo_names)
    wf_dir = workflows_dir(config_path)
    for wf_path in sorted(wf_dir.iterdir()) if wf_dir.is_dir() else []:
        if wf_path.suffix.lower() in (".yaml", ".yml", ".json"):
            try:
                load_workflow(wf_path, cfg)
            except Exception as exc:  # noqa: BLE001 - name the file and the problem, one line
                msg = workflow_error_message(exc, wf_path)
                log.error("refusing to start: invalid workflow — %s (see `fleet workflows`)", msg)
                with contextlib.suppress(Exception):
                    await store.close()
                return 1
    try:
        loop_runner = Reconcile(store, cfg, gitea=gitea, node=cfg.node.name, workflows_dir=str(wf_dir))
    except Exception as exc:  # noqa: BLE001 - anything the per-file check above cannot see
        log.error("refusing to start: %s (see `fleet workflows`)", workflow_error_message(exc, wf_dir))
        with contextlib.suppress(Exception):
            await store.close()
        return 1
    log.info("workflows loaded from %s: %s", wf_dir, ", ".join(sorted(loop_runner.workflows)) or "(none)")
    meeting_worker = None
    if cfg.meetings.enabled:
        for key in (cfg.meetings.token_env, cfg.meetings.nc_password_env, cfg.meetings.llm_key_env):
            if not os.environ.get(key):
                raise ValueError(f"meeting workflow requires {key}")
        meeting_worker = MeetingWorker(store, cfg, load_workflow(wf_dir / "meeting.yaml", cfg))
    app = api_mod.build_app(store, cfg, reconcile=loop_runner)
    runner = await api_mod.serve(app, host=cfg.api.host, port=cfg.api.port)

    # A previous daemon may have exited mid-drain; a fresh process admits again.
    await store.kv_set("draining", False)

    # A SIGKILLed fleetd leaves its pods running: they hold cpu, memory and a
    # lease-less claim on a workspace nobody is supervising. The containers are
    # disposable and the workspaces are not, so reaping them here is what makes
    # "resume recreates the container over the same host dirs" true rather than
    # aspirational — the resumed attempt gets a *fresh* pod on its old tree.
    with contextlib.suppress(Exception):
        reaped = await reap_orphans(cfg.sandbox)
        if reaped:
            log.info("reaped %d orphan pod(s) from a previous daemon: %s", len(reaped), ", ".join(reaped))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    meeting_task = asyncio.create_task(meeting_worker.run()) if meeting_worker and not once else None
    shutdown = Shutdown(loop_runner, store, cfg, stop, meeting_worker=meeting_worker, meeting_task=meeting_task)

    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, shutdown.request)

    # A dead daemon's workspaces are still on disk: `cleanup` runs only at the
    # END of a finished attempt, and a re-queued attempt takes a new id, so the
    # old trees are nobody's (cornerstone/fleet#177). Sweep before the first
    # tick, protecting whatever the ledger still calls running/admitted.
    removed = await loop_runner.sweep_workspaces(force=True)
    if removed:
        log.info("startup sweep removed %d orphan workspace dir(s)", len(removed))
    budget_warning = workdir_budget_warning(cfg.node)
    if budget_warning:
        log.warning(budget_warning)

    log.info("fleetd up node=%s api=%s:%s tick_s=%s", cfg.node.name, cfg.api.host, cfg.api.port, cfg.tick_s)
    if cfg.applications.enabled:
        loop_runner.notify_application()
    try:
        if once:
            report = await loop_runner.tick()
            log.info("tick %s", json.dumps(report.as_dict()))
        else:
            await loop_runner.run_forever(stop)
    finally:
        log.info("fleetd stopping")
        await shutdown.close()
        if meeting_task:
            meeting_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await meeting_task
        if meeting_worker:
            await meeting_worker.close()
        await loop_runner.shutdown()
        await runner.cleanup()
        with contextlib.suppress(Exception):
            await gitea.aclose()
        if writer is not None:
            writer.close()
        await store.close()
    return 0


class Shutdown:
    """Own the signal drain task so repeated signals and cleanup cannot race it."""

    def __init__(self, loop_runner: Reconcile, store: Store, cfg: Config, stop: asyncio.Event, *,
                 meeting_worker: MeetingWorker | None = None, meeting_task: asyncio.Task | None = None):
        self.loop_runner, self.store, self.cfg, self.stop = loop_runner, store, cfg, stop
        self.meeting_worker, self.meeting_task = meeting_worker, meeting_task
        self.task: asyncio.Task | None = None

    def request(self) -> None:
        # Operator/API drain state does not count as the first termination signal.
        if self.task is not None:
            log.warning("second signal: stopping immediately")
            self.loop_runner.begin_shutdown()
            self.task.cancel()
            self.stop.set()
            return
        self.loop_runner.begin_drain()
        if self.meeting_worker:
            self.meeting_worker.draining = True
        self.task = asyncio.create_task(
            drain(self.loop_runner, self.store, self.cfg, self.stop, meeting_task=self.meeting_task)
        )

    async def close(self) -> None:
        if self.task is not None:
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.task


async def drain(loop_runner: Reconcile, store: Store, cfg: Config, stop: asyncio.Event, *,
                meeting_task: asyncio.Task | None = None) -> None:
    """Stop admitting, let running attempts land, then stop (spec: drain before restart).

    An attempt that does not finish inside `drain_timeout_s` is cancelled by
    `shutdown()` and stays `running` with a lease nobody renews — the next
    daemon re-queues it at the same `n`. Draining is the polite path; the
    kill/resume path is the guarantee.
    """
    loop_runner.begin_drain()
    deadline = asyncio.get_running_loop().time() + cfg.drain_timeout_s
    # A failed ledger write must not silently strand the shutdown task. Local
    # admission is already closed; keep the wait bounded even during a DB outage.
    try:
        await asyncio.wait_for(store.kv_set("draining", True), timeout=min(5, cfg.drain_timeout_s))
    except Exception:
        log.exception("could not publish drain state; continuing local drain")
    log.info("draining: no new attempts; waiting up to %ss for %s running", cfg.drain_timeout_s,
             loop_runner.in_flight)
    def busy() -> bool:
        return bool(loop_runner.in_flight or (meeting_task is not None and not meeting_task.done()))

    while busy() and asyncio.get_running_loop().time() < deadline:
        remaining = max(0.0, deadline - asyncio.get_running_loop().time())
        tasks = [task for task in loop_runner._tasks.values() if not task.done()]
        if meeting_task is not None and not meeting_task.done():
            tasks.append(meeting_task)
        if tasks:
            await asyncio.wait(tasks, timeout=min(float(cfg.tick_s), remaining), return_when=asyncio.FIRST_COMPLETED)
        else:
            await asyncio.sleep(min(0.05, remaining))
    if loop_runner._tasks:
        log.warning("drain timeout: %s attempt(s) still running; they will be re-queued", loop_runner.in_flight)
        loop_runner.begin_shutdown()
    if meeting_task is not None and not meeting_task.done():
        log.warning("drain timeout: meeting worker will resume from its last checkpoint")
    stop.set()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="fleetd", description="fleet control plane daemon")
    parser.add_argument("--config", default=None, help="path to config.yaml (or $FLEET_CONFIG)")
    parser.add_argument("--pg", default=None, help="Postgres URL (overrides config and $FLEET_PG_URL)")
    parser.add_argument("--once", action="store_true", help="run a single reconcile tick and exit")
    parser.add_argument("--log-level", default=os.environ.get("FLEET_LOG_LEVEL", "INFO"))
    parser.add_argument(
        "--events-log",
        default=os.environ.get("FLEET_EVENTS_LOG"),
        help="PATH for the fleet.events JSONL tail promtail ships to Loki (or $FLEET_EVENTS_LOG)",
    )
    args = parser.parse_args(argv)

    setup_logging(args.log_level)
    cfg = config_mod.load(args.config)
    if args.pg:
        cfg = cfg.model_copy(update={"pg_url": args.pg})
        os.environ[config_mod.PG_URL_ENV] = args.pg
    try:
        return asyncio.run(run(cfg, once=args.once, config_path=args.config, events_log=args.events_log))
    except KeyboardInterrupt:  # pragma: no cover - a console Ctrl-C is not an error
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
