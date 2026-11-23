"""Operator controls for durable crews and workflow graphs."""
from __future__ import annotations

import asyncio
import json
from functools import wraps

import click

from fleet import config as config_mod
from fleet.crew import CrewError, queue_crew, retry_crew_task
from fleet.queue import QueueError, parse_target
from fleet.store import Store, StoreError
from fleet.workflow import load_workflows, workflows_dir


def crew_errors(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        try:
            return function(*args, **kwargs)
        except (CrewError, StoreError, QueueError) as exc:
            raise click.ClickException(str(exc)) from exc
    return wrapped


@click.group("crew")
def crew_group() -> None:
    """Queue, inspect, pause or cancel a connected group of pods (requires --pg)."""


@crew_group.command("run")
@click.argument("target")
@click.option("--workflow", required=True)
@click.option("--config", default=None, envvar="FLEET_CONFIG")
@click.pass_obj
@crew_errors
def run_cmd(obj, target: str, workflow: str, config: str | None) -> None:
    """Dispatch a validated workflow graph for owner/repo#issue."""
    repo, issue = parse_target(target)
    cfg = config_mod.load(config)
    workflows = load_workflows(workflows_dir(config), cfg)
    if workflow not in workflows:
        raise click.UsageError(f"unknown workflow {workflow}")

    async def run():
        async with await Store.connect(obj.pg_url()) as store:
            return await queue_crew(store, repo=repo, issue=issue, spec=workflows[workflow],
                                    workflows=workflows, by=obj.by)
    click.echo(json.dumps(asyncio.run(run()), indent=2))


@crew_group.command("inspect")
@click.argument("run_id")
@click.pass_obj
@crew_errors
def inspect_cmd(obj, run_id: str) -> None:
    """Show tasks, dependencies, accepted revisions, attempts, spend and blockers."""
    async def run():
        async with await Store.connect(obj.pg_url()) as store:
            return await store.crew_snapshot(run_id)
    click.echo(json.dumps(asyncio.run(run()), indent=2, default=str))


@crew_group.command("retry")
@click.argument("run_id")
@click.argument("task_id")
@click.pass_obj
@crew_errors
def retry_cmd(obj, run_id: str, task_id: str) -> None:
    """Retry a task and invalidate dependent outputs, preserving successful siblings."""
    async def run():
        async with await Store.connect(obj.pg_url()) as store:
            return await retry_crew_task(store, run_id, task_id, by=obj.by)
    click.echo(json.dumps({"invalidated": asyncio.run(run())}, indent=2))


def control_command(name: str):
    @click.command(name)
    @click.argument("run_id")
    @click.pass_obj
    @crew_errors
    def command(obj, run_id: str) -> None:
        async def run():
            async with await Store.connect(obj.pg_url()) as store:
                root = await store.crew_root(run_id)
                async with store.crew_lock(root):
                    key = f"crew.control:{root}"
                    control = await store.kv_get(key, {})
                    if control.get("cancelled") and name == "resume":
                        raise click.UsageError("cancelled crews cannot be resumed")
                    control.update(paused=name != "resume", by=obj.by)
                    if name == "cancel":
                        control["cancelled"] = True
                    await store.kv_set(key, control)
                    await store.add_event(None, "crew.control", {"run": root, **control})
                return {"crew": root, **control}
        click.echo(json.dumps(asyncio.run(run()), indent=2))
    command.help = f"{name.capitalize()} a crew, preserving completed task outputs."
    return command


for action in ("pause", "resume", "cancel"):
    crew_group.add_command(control_command(action))
