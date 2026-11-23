"""Local harness readiness; does not require a ledger or a running daemon."""

from pathlib import Path

import click

from fleet.config import load
from fleet.dsh_doctor import inspect_dsh, render_report


@click.command("dsh-doctor")
@click.option("--config", "config_path", type=click.Path(path_type=Path), default=None)
@click.option("--home", type=click.Path(path_type=Path), default=None, help="Inspect a generated pod DSH_HOME.")
@click.option("--profile", default="headless", show_default=True)
@click.option("--role", type=click.Choice(["fix", "review", "advisor"]), default="fix", show_default=True)
def dsh_doctor_cmd(config_path: Path | None, home: Path | None, profile: str, role: str) -> None:
    """Check dsh, model routing, MCP and native OTLP logs configuration locally."""
    report = inspect_dsh(load(config_path), home=home, profile=profile, role=role)
    click.echo(render_report(report))
    if not report["ok"]:
        raise click.exceptions.Exit(1)
