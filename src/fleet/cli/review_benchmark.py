"""Offline, deterministic reviewer evaluation; no model or GPU is launched."""

import json
from pathlib import Path

import click

from fleet.review_benchmark import score_benchmark


@click.command("review-benchmark")
@click.argument("cases", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@click.argument("results", type=click.Path(exists=True, dir_okay=False, path_type=Path))
def review_benchmark_cmd(cases: Path, results: Path) -> None:
    """Score labelled CASES against reviewer RESULTS (JSON); exit 1 on a quality failure."""
    try:
        report = score_benchmark(json.loads(cases.read_text()), json.loads(results.read_text()))
    except (OSError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(json.dumps(report, indent=2))
    if not report["passed"]:
        raise SystemExit(1)
