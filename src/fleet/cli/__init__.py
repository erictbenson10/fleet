"""The `fleet` command group (spec §7).

`fleet` is HTTP-first: with nothing configured it talks to `fleetd` at
`FLEET_URL`; `--pg` (or `FLEET_PG_URL`) points it at the ledger instead, which is
what runs on the fleet container, in the deploy smoke test and under pytest.
Every command shares one lazily-created client through the click context, so a
command that never talks to the daemon never opens a connection.
"""

from __future__ import annotations

import asyncio
import getpass
import os
import sys
from pathlib import Path
from typing import Any

import click

from fleet.cli import status as status_module
from fleet.cli import tui as tui_module
from fleet.cli.actions import (
    answer_cmd,
    attach_cmd,
    caps_cmd,
    digest_cmd,
    eject_cmd,
    graph_cmd,
    held_cmd,
    merit_cmd,
    pause_cmd,
    questions_cmd,
    resume_cmd,
    route_cmd,
    run_cmd,
    say_cmd,
)
from fleet.cli.automations import automations_group
from fleet.cli.client import DEFAULT_URL, PG_URL_ENV, URL_ENV, FleetClient, FleetError, make_client
from fleet.cli.crew import crew_group
from fleet.cli.doctor import dsh_doctor_cmd
from fleet.cli.gpu import gpu_group
from fleet.cli.release import latest_release, release_cut_cmd, update_cmd, update_hint
from fleet.cli.render import to_ansi
from fleet.cli.review_benchmark import review_benchmark_cmd
from fleet.versions import checkout_root, read_last_good_sha, repo_from_remote

__version__ = "0.1.0"


def default_by() -> str:
    """Who an action is recorded as. `$USER` first — the spec's default."""
    for key in ("FLEET_BY", "USER", "LOGNAME"):
        value = os.environ.get(key)
        if value:
            return value
    try:  # pragma: no cover - only when the environment has no user at all
        return getpass.getuser()
    except Exception:  # noqa: BLE001
        return "unknown"


class Context:
    """Shared CLI state: which backend to build, and who is acting."""

    def __init__(self, pg: str | None, url: str | None, by: str) -> None:
        self.pg = pg
        self.url = url
        self.by = by
        self._client: FleetClient | None = None

    def client(self) -> FleetClient:
        if self._client is None:
            self._client = make_client(self.pg, self.url)
        return self._client

    def pg_url(self) -> str:
        """The ledger URL for commands that cannot go through HTTP (`demo`, `db migrate`)."""
        pg = self.pg or os.environ.get(PG_URL_ENV)
        if not pg:
            raise click.UsageError(f"this command needs a database: pass --pg or set {PG_URL_ENV}")
        return pg

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
@click.option("--pg", default=None, envvar=PG_URL_ENV, help="Talk to Postgres directly instead of the API.")
@click.option("--url", default=None, envvar=URL_ENV, help=f"fleetd API base URL (default {DEFAULT_URL}).")
@click.option("--by", default=None, help="Who to record actions as (default $USER).")
@click.version_option(__version__, prog_name="fleet")
@click.pass_context
def cli(ctx: click.Context, pg: str | None, url: str | None, by: str | None) -> None:
    """Control plane for the Corner agent fleet."""
    ctx.obj = Context(pg, url, by or default_by())
    ctx.call_on_close(ctx.obj.close)


@cli.command("status")
@click.option("--json", "as_json", is_flag=True, help="Machine output; exits non-zero when the daemon is down.")
@click.option("--width", type=int, default=None, help="Render at a fixed width instead of the terminal's.")
@click.pass_obj
def status_cmd(obj: Context, as_json: bool, width: int | None) -> None:
    """One screen: header, pods, questions, held · parked."""
    raise SystemExit(status_module.run(obj.client(), as_json=as_json, width=width))


@cli.command("workflows")
@click.option("--config", default=None, envvar="FLEET_CONFIG", help="Path to config.yaml (or $FLEET_CONFIG).")
@click.option("--json", "as_json", is_flag=True, help="Machine output.")
@click.pass_obj
def workflows_cmd(obj: Context, config: str | None, as_json: bool) -> None:
    """List every workflow file and validate it (spec §8b); non-zero when one is invalid."""
    import json as _json

    from fleet import config as config_mod
    from fleet.workflow import load_workflow, workflow_error_message, workflows_dir

    cfg = config_mod.load(config)
    d = workflows_dir(config)
    if not d.is_dir():
        raise click.UsageError(f"no workflows directory at {d} (set FLEET_WORKFLOWS_DIR or put it next to config.yaml)")
    lines: list[str] = []
    document: list[dict[str, Any]] = []
    for path in sorted(d.iterdir()):
        if path.suffix.lower() not in (".yaml", ".yml", ".json"):
            continue
        try:
            spec = load_workflow(path, cfg)
        except Exception as exc:  # noqa: BLE001 - a broken file must name itself, not crash the command
            lines.append(f" {{r}}INVALID{{/}} {path.name} — {workflow_error_message(exc, path)}")
            document.append({"file": path.name, "status": "invalid", "error": workflow_error_message(exc, path)})
            continue
        labels = ",".join(spec.trigger.labels) or "(none)"
        lines.append(f" {{g}}OK{{/}} {path.name} — name={spec.name} trigger.labels=[{labels}]")
        document.append({"file": path.name, "status": "ok", "name": spec.name, "trigger.labels": spec.trigger.labels})
    if as_json:
        click.echo(_json.dumps({"dir": str(d), "workflows": document}, indent=2, default=str))
    else:
        for line in lines or [f" {{d}}no workflows in {d}{{/}}"]:
            click.echo(to_ansi(line))
    if any(w["status"] == "invalid" for w in document):
        raise SystemExit(1)


@cli.command("meetings")
@click.option("--retry", "retry_id", default=None, help="Retry a parked or waiting meeting from its saved stage.")
@click.pass_obj
def meetings_cmd(obj: Context, retry_id: str | None) -> None:
    """List native meeting workflows with their stage, retry state and file source."""
    import json

    import httpx

    from fleet.meetings import public_job
    from fleet.store import Store

    if obj.pg:

        async def run():
            async with await Store.connect(obj.pg) as store:
                if retry_id and not await store.retry_meeting(retry_id):
                    raise click.ClickException("meeting is not waiting for retry or parked")
                return {"meetings": [public_job(job) for job in await store.list_meetings()]}

        result = asyncio.run(run())
    else:
        token = os.environ.get("FLEET_MEETINGS_TOKEN") or os.environ.get("FLEET_ADMIN_TOKEN", "")
        try:
            with httpx.Client(
                base_url=obj.url or DEFAULT_URL, headers={"Authorization": "Bearer " + token}, timeout=30
            ) as http:
                if retry_id:
                    response = http.post(f"/api/meetings/{retry_id}/retry")
                    response.raise_for_status()
                response = http.get("/api/meetings")
                response.raise_for_status()
                result = response.json()
        except httpx.HTTPError as exc:
            raise click.ClickException(str(exc)) from None
    click.echo(json.dumps(result, indent=2, default=str))


@cli.command("watch")
@click.option("--refresh", type=float, default=5.0, show_default=True, help="Seconds between refreshes.")
@click.option("--once", is_flag=True, help="Render one frame to stdout and exit (no curses).")
@click.option("--width", type=int, default=214, show_default=True, help="Width for --once.")
@click.option("--height", type=int, default=48, show_default=True, help="Height for --once.")
@click.option(
    "--mode",
    type=click.Choice(["auto", "tiles", "rows"]),
    default="auto",
    show_default=True,
    help="Pods pane layout.",
)
@click.pass_obj
def watch_cmd(obj: Context, refresh: float, once: bool, width: int, height: int, mode: str) -> None:
    """The live panel (curses). `q` quits, `?` lists the keys."""
    client = obj.client()
    if once:
        for line in tui_module.render_once(client, width=width, height=height, refresh=refresh, mode=mode):
            click.echo(to_ansi(line))
        return
    if not sys.stdout.isatty():
        raise click.UsageError("fleet watch needs a terminal; use --once for a single frame")
    tui_module.run(client, refresh=refresh, by=obj.by)


@cli.command("demo")
@click.option("--seed", "do_seed", is_flag=True, help="Populate the database with a realistic scene.")
@click.option("--check", "do_check", is_flag=True, help="Exit 0 when a demo scene exists, 1 when it does not.")
@click.option("--force", is_flag=True, help="Reseed even if a scene is already there.")
@click.pass_obj
def demo_cmd(obj: Context, do_seed: bool, do_check: bool, force: bool) -> None:
    """Seed (or check for) the demo scene `fleet watch` is developed against."""
    from fleet.cli import demo as demo_module
    from fleet.db.migrate import migrate
    from fleet.store import Store

    if not do_seed and not do_check:
        raise click.UsageError("pass --seed or --check")
    pg = obj.pg_url()

    async def work() -> int:
        if do_seed:
            await migrate(pg)
        store = await Store.connect(pg)
        try:
            if do_check and not do_seed:
                ok = await demo_module.check(store)
                click.echo(to_ansi(" {g}demo scene present{/}" if ok else " {a}no demo scene{/}"))
                return 0 if ok else 1
            result = await demo_module.seed(store, force=force)
            if result.get("seeded"):
                click.echo(
                    to_ansi(
                        f" {{g}}seeded{{/}} {len(result['runs'])} runs · {result['attempts']} attempts · "
                        f"{result['events']} events · questions {', '.join(result['questions']).upper()}"
                    )
                )
            else:
                click.echo(to_ansi(f" {{d}}{result.get('reason', 'nothing to do')}{{/}}"))
            return 0
        finally:
            await store.close()

    raise SystemExit(asyncio.run(work()))


@cli.command("dsh-usage")
@click.argument("target", type=click.Path(exists=True, path_type=Path))
@click.option("--json", "as_json", is_flag=True, help="Machine output.")
def dsh_usage_cmd(target: Path, as_json: bool) -> None:
    """What a pod actually spent, read from its dsh session log.

    Takes a session log or a `DSH_HOME` (the newest log under it is used). Exits
    non-zero when the log carries no usage at all — which is the state that made
    every budget event on the fleet read zero.
    """
    import json as json_module

    from fleet.harness.dsh import newest_session_log, read_tokens, session_records, usage_breakdown

    log_path = target if target.is_file() else newest_session_log(target)
    if log_path is None:
        raise click.UsageError(f"no session log under {target}")
    tokens_in, tokens_out, tokens_cache = read_tokens(log_path)
    breakdown = usage_breakdown(log_path)
    records = sum(1 for _ in session_records(log_path))
    if as_json:
        click.echo(
            json_module.dumps(
                {
                    "session_log": str(log_path),
                    "records": records,
                    "usage_records": len(breakdown),
                    "tokens_in": tokens_in,
                    "tokens_out": tokens_out,
                    "tokens_cache": tokens_cache,
                    "by_type": sorted({kind for kind, _ in breakdown}),
                },
                indent=2,
            )
        )
    else:
        click.echo(to_ansi(f" {{d}}{log_path}{{/}}"))
        click.echo(to_ansi(f" {records} records · {len(breakdown)} carrying usage"))
        for kind in sorted({kind for kind, _ in breakdown}):
            click.echo(to_ansi(f"   {{d}}{kind}{{/}}"))
        total = tokens_in + tokens_out + tokens_cache
        colour = "g" if total else "r"
        click.echo(to_ansi(f" {{{colour}}}in {tokens_in:,} · out {tokens_out:,} · cache {tokens_cache:,}{{/}}"))
        if not total:
            click.echo(to_ansi(" {a}no usage in this log{/} — the pod's budget events would all be zero"))
    raise SystemExit(0 if (tokens_in or tokens_out or tokens_cache) else 1)


@cli.group("db")
def db_group() -> None:
    """Database chores."""


@db_group.command("migrate")
@click.pass_obj
def db_migrate_cmd(obj: Context) -> None:
    """Apply `db/schema.sql`. Idempotent."""
    from fleet.db.migrate import EncodingError, migrate

    pg = obj.pg_url()
    try:
        asyncio.run(migrate(pg))
    except EncodingError as exc:
        # Loud and specific: a SQL_ASCII ledger only fails much later, deep
        # inside the reconcile loop, on the first non-ASCII byte a pod writes.
        raise click.ClickException(str(exc)) from exc
    click.echo(to_ansi(f" {{g}}schema applied{{/}} to {pg.rsplit('@', 1)[-1]}"))


for command in (
    run_cmd,
    say_cmd,
    attach_cmd,
    answer_cmd,
    questions_cmd,
    eject_cmd,
    pause_cmd,
    resume_cmd,
    caps_cmd,
    route_cmd,
    held_cmd,
    graph_cmd,
    digest_cmd,
    merit_cmd,
    update_cmd,
    release_cut_cmd,
):
    cli.add_command(command)
cli.add_command(gpu_group)
cli.add_command(dsh_doctor_cmd)
cli.add_command(crew_group)

cli.add_command(review_benchmark_cmd)
# `fleet q` is `fleet questions`: the thing you type most while a pod is blocked.
cli.add_command(questions_cmd, name="questions")
cli.add_command(automations_group)


def _update_hint(argv: list[str] | None) -> str | None:
    """The one line any successful command may print when the box is behind.

    #138: `update available: <current> → <latest>`, on stderr, so `--json`
    readers on stdout never see it. Best effort by design — no checkout, no
    token, Gitea down, or no releases cut yet are all the silent path, and a
    hint must never change an exit code. The comparison is against the newest
    *release*, never `origin/master`.
    """
    if argv and any(arg in ("-h", "--help", "--version") for arg in argv):
        return None
    try:
        root = checkout_root()
        current = read_last_good_sha(root)
        if not current:
            return None
        repo = os.environ.get("FLEET_REPO") or (repo_from_remote(root) if root is not None else None)
        if not repo:
            return None
        return update_hint(current, latest_release(repo))
    except Exception:
        return None


def main(argv: list[str] | None = None) -> Any:
    """Console-script entry point; turns backend failures into a message, not a traceback."""
    try:
        try:
            cli.main(args=argv, standalone_mode=True)
            code = 0
        except SystemExit as exc:
            code = exc.code if isinstance(exc.code, int) else (1 if exc.code else 0)
        hint = _update_hint(argv) if code == 0 else None
        if hint:
            click.echo(hint, err=True)
        if code:
            raise SystemExit(code)
        return None
    except FleetError as exc:
        click.echo(to_ansi(f" {{r}}fleet:{{/}} {exc}"), err=True)
        raise SystemExit(2) from exc


__all__ = ["Context", "cli", "default_by", "main"]
