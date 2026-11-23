"""Three ways the CLI accepted an input it could not honour.

`pause RUN --all` paused the fleet and said nothing about `RUN` (#70), `route
--workflow X` took any string at all (#71), and `digest --json` put the
renderer's colour markers inside JSON string values (#72). Each one is an
input the command was *able* to reject, so each one is tested at the command
boundary with `CliRunner` rather than at the client.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner
from wp2_support import make_config

from fleet.cli import cli

WORKFLOW = (
    'name: bugfix\ntrigger:\n  labels: [bug]\nstages:\n  - id: fix\n    pod: { harness: fake, model: "${models.ic}" }\n'
)


class FakeClient:
    """Records the calls a command makes, so "did nothing" is observable."""

    def __init__(self, stats: dict[str, Any] | None = None) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.stats = stats or {}
        #: What `graph()` hands back; `fleet graph` tests set a scene here.
        self.snapshot: dict[str, Any] = {}
        self.document: dict[str, Any] = {}
        #: What `claims()` / `run_events()` hand back; the `--once` tests set these.
        self.claims_scene: list[dict[str, Any]] = []
        self.events_by_run: dict[str, list[dict[str, Any]]] = {}

    def pause(self, by: str, drain: bool = False) -> dict[str, Any]:
        self.calls.append(("pause", (by, drain)))
        return {"paused": True}

    def resume(self, by: str) -> dict[str, Any]:
        self.calls.append(("resume", (by,)))
        return {"paused": False}

    def set_policy(self, attempt_id: str, patch: dict[str, Any], by: str) -> dict[str, Any]:
        self.calls.append(("set_policy", (attempt_id, tuple(sorted(patch)), by)))
        return {"attempt": attempt_id}

    def route(self, repo: str, issue: int, patch: dict[str, Any], by: str) -> dict[str, Any]:
        self.calls.append(("route", (repo, issue, tuple(sorted(patch)), by)))
        return {"route": {"owner": patch.get("owner")}}

    def status(self) -> dict[str, Any]:
        return self.stats

    def questions(self) -> list[dict[str, Any]]:
        return list(self.stats.get("questions") or [])

    def run(self, ref: str) -> dict[str, Any]:
        self.calls.append(("run", (ref,)))
        return self.document

    def graph(self, repo: str | None = None, since: str | None = None) -> dict[str, Any]:
        self.calls.append(("graph", (repo, since)))
        return self.snapshot

    def claims(self, repo: str | None = None) -> list[dict[str, Any]]:
        self.calls.append(("claims", (repo,)))
        return [dict(c) for c in self.claims_scene]

    def run_events(self, run_id: str, kinds: Sequence[str] | None = None) -> list[dict[str, Any]]:
        self.calls.append(("run_events", (run_id,)))
        return [dict(e) for e in self.events_by_run.get(run_id, [])]

    def close(self) -> None:  # pragma: no cover - the CLI closes on exit
        pass


@pytest.fixture
def runner():
    return CliRunner()


@pytest.fixture
def client(monkeypatch):
    fake = FakeClient()
    monkeypatch.setattr("fleet.cli.make_client", lambda pg, url: fake)
    return fake


def write_config(tmp_path: Path, **overrides: Any) -> Path:
    cfg = make_config(tmp_path, **overrides)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(json.loads(cfg.model_dump_json())), encoding="utf-8")
    d = tmp_path / "workflows"
    d.mkdir(exist_ok=True)
    (d / "bugfix.yaml").write_text(WORKFLOW, encoding="utf-8")
    return path


# --------------------------------------------------------------- #70 pause/resume


@pytest.mark.parametrize("verb", ["pause", "resume"])
def test_run_and_all_together_is_a_usage_error(runner, client, verb):
    result = runner.invoke(cli, [verb, "7f3a", "--all"])
    assert result.exit_code == 2
    assert "not both" in result.output
    assert client.calls == []  # neither the run nor the fleet was touched


@pytest.mark.parametrize("verb", ["pause", "resume"])
def test_neither_run_nor_all_is_still_a_usage_error(runner, client, verb):
    result = runner.invoke(cli, [verb])
    assert result.exit_code == 2
    assert "give a RUN or --all" in result.output
    assert client.calls == []


@pytest.mark.parametrize("verb,call", [("pause", "pause"), ("resume", "resume")])
def test_all_alone_still_reaches_the_daemon(runner, client, verb, call):
    result = runner.invoke(cli, ["--by", "operator", verb, "--all"])
    assert result.exit_code == 0
    assert [c[0] for c in client.calls] == [call]


@pytest.mark.parametrize("verb", ["pause", "resume"])
def test_a_run_alone_still_sets_the_attempt_policy(runner, client, monkeypatch, verb):
    monkeypatch.setattr("fleet.cli.actions.resolve_attempt", lambda client, run: f"{run}.1")
    result = runner.invoke(cli, ["--by", "operator", verb, "7f3a"])
    assert result.exit_code == 0
    assert client.calls == [("set_policy", ("7f3a.1", ("paused",), "operator"))]


# ------------------------------------------------------------------- #71 route


def test_route_rejects_an_unknown_workflow(runner, client, tmp_path):
    config = write_config(tmp_path)
    result = runner.invoke(
        cli,
        [
            "route",
            "1420",
            "--repo",
            "cornerstone/corner",
            "--to",
            "agent",
            "--workflow",
            "nope",
            "--config",
            str(config),
        ],
    )
    assert result.exit_code == 2
    assert "unknown value 'nope'" in result.output
    assert "bugfix" in result.output  # says what this fleet does have
    assert client.calls == []


def test_route_rejects_an_unknown_change_class(runner, client, tmp_path):
    config = write_config(tmp_path)
    result = runner.invoke(
        cli,
        [
            "route",
            "1420",
            "--repo",
            "cornerstone/corner",
            "--to",
            "agent",
            "--change-class",
            "spicy",
            "--config",
            str(config),
        ],
    )
    assert result.exit_code == 2
    assert "unknown value 'spicy'" in result.output
    assert "code-shaped" in result.output
    assert client.calls == []


def test_route_accepts_the_values_this_fleet_declares(runner, client, tmp_path):
    config = write_config(tmp_path)
    result = runner.invoke(
        cli,
        [
            "--by",
            "operator",
            "route",
            "1420",
            "--repo",
            "cornerstone/corner",
            "--to",
            "human",
            "--workflow",
            "bugfix",
            "--change-class",
            "risky-diff",
            "--config",
            str(config),
        ],
    )
    assert result.exit_code == 0, result.output
    assert client.calls == [("route", ("cornerstone/corner", 1420, ("change_class", "owner", "workflow"), "operator"))]


def test_route_still_works_when_the_config_cannot_be_read(runner, client, tmp_path):
    """An unreadable config means "cannot validate", not "reject everything"."""
    missing = tmp_path / "gone.yaml"
    result = runner.invoke(
        cli,
        [
            "route",
            "1420",
            "--repo",
            "cornerstone/corner",
            "--to",
            "agent",
            "--workflow",
            "bugfix",
            "--config",
            str(missing),
        ],
    )
    assert result.exit_code == 0, result.output
    assert [c[0] for c in client.calls] == ["route"]


# ------------------------------------------------------------------ #72 digest


DIGEST_STATS = {
    "counts": {"done": 2, "parked": 1, "declined": 0},
    "funnel": {"queued": 3, "pr": 2, "approved": 1, "merged": 1},
    "failures_today": {"infra": 1},
    "budget_today": {"ic": 1234},
    "active": [{"id": "7f3a.1", "name": "a run"}],
    "held": [{"verdict": "held", "issue": 88, "name": "critic", "age_s": 60, "reason": "needs a human"}],
    "questions": [{"qid": "q1", "q_class": "approval", "summary": "ship it?"}],
    "parked": [{"attempt": "7f3a.2", "failure_class": "task", "reason": "no changes"}],
}


def _strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [s for v in value.values() for s in _strings(v)] + [k for k in value]
    if isinstance(value, list):
        return [s for v in value for s in _strings(v)]
    return []


def test_digest_json_carries_no_render_markup(runner, monkeypatch):
    monkeypatch.setattr("fleet.cli.make_client", lambda pg, url: FakeClient(DIGEST_STATS))
    result = runner.invoke(cli, ["digest", "--json"])
    assert result.exit_code == 0, result.output
    document = json.loads(result.output)
    assert not [s for s in _strings(document) if "{" in s or "}" in s]


def test_digest_json_carries_the_values_not_only_the_lines(runner, monkeypatch):
    monkeypatch.setattr("fleet.cli.make_client", lambda pg, url: FakeClient(DIGEST_STATS))
    document = json.loads(runner.invoke(cli, ["digest", "--json"]).output)
    assert document["counts"]["done"] == 2
    assert document["funnel"]["merged"] == 1
    assert document["held"][0]["issue"] == 88
    assert any("fleet digest" in line for line in document["digest"])


def test_digest_text_output_is_unchanged(runner, monkeypatch):
    monkeypatch.setattr("fleet.cli.make_client", lambda pg, url: FakeClient(DIGEST_STATS))
    result = runner.invoke(cli, ["digest"])
    assert result.exit_code == 0
    assert "fleet digest" in result.output


def test_q_is_an_alias_for_questions(runner, client):
    """`fleet q` and `fleet questions` are the same command, so the short form never drifts."""
    client.questions = lambda: []  # type: ignore[attr-defined]
    long = runner.invoke(cli, ["--url", "http://x", "questions"])
    short = runner.invoke(cli, ["--url", "http://x", "q"])
    assert long.exit_code == 0 and short.exit_code == 0, (long.output, short.output)
    assert long.output == short.output
    assert "no open questions" in short.output
