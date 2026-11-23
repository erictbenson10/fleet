"""`fleet graph --once` — the §12c runs graph: run → attempts → claimed files ·
PR · child issue, contested claims drawn distinctly.

These tests live in their own file rather than in `test_cli_graph.py` for a
reason the ledger depends on: `tests.run --against base` must go red on master
and green on the branch to record the `tests-red-green` evidence, and on master
the feature (and these tests) do not exist at all — a file that is present in
both trees would run its older, passing content on the base and record nothing.

The renderer is pure, so most of this file is a hand-built document rendered at
a fixed width and read back, plus the CLI verb pinned to exactly three ledger
reads: `stats_for_watch`, `active_claims`, `list_run_events` — no new SQL.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from click.testing import CliRunner
from test_cli_actions_validation import FakeClient
from test_cli_render import ANSI_ESCAPE

from fleet.cli import cli, demo
from fleet.cli.render import strip, vis

NOW = datetime(2026, 9, 6, 12, 0, tzinfo=UTC)


# ------------------------------------------------------- §12c the runs graph
#
# `fleet graph --once` — runs → attempts → claimed files · PR · child issue,
# over `stats_for_watch` + `active_claims` + `list_run_events`, no new SQL.


def runs_scene(**overrides: Any) -> dict[str, Any]:
    """The runs-graph document: two runs in one repo. The first parks its first
    attempt, runs its second with a pending PR, a child issue and one contested
    claim; the second holds the other end of that contested glob."""
    document: dict[str, Any] = {
        "now": NOW.isoformat(),
        "runs": [
            {
                "id": "0c52",
                "repo": "cornerstone/corner",
                "issue": 1572,
                "ref": "#1572",
                "name": "security-gates",
                "workflow": "bugfix",
                "attempts": [
                    {
                        "id": "0c52.1",
                        "run_id": "0c52",
                        "n": 1,
                        "state": "parked",
                        "failure_class": "infra",
                        "started_at": (NOW - timedelta(hours=2)).isoformat(),
                        "ended_at": (NOW - timedelta(hours=1)).isoformat(),
                        "tokens_in": 0,
                        "tokens_out": 0,
                        "tokens_cache": 0,
                    },
                    {
                        "id": "0c52.2",
                        "run_id": "0c52",
                        "n": 2,
                        "state": "running",
                        "failure_class": None,
                        "started_at": (NOW - timedelta(minutes=25)).isoformat(),
                        "ended_at": None,
                        "tokens_in": 10_000_000,
                        "tokens_out": 5_200_000,
                        "tokens_cache": 0,
                    },
                ],
                "claims": [
                    {"attempt_id": "0c52.2", "path_glob": "mcp/tools/rank_parcels.py", "contested": False},
                    {"attempt_id": "0c52.2", "path_glob": "mcp/reports/data.py", "contested": True},
                ],
                "prs": [
                    {
                        "attempt_id": "0c52.2",
                        "pr": 1568,
                        "url": "https://git.example.internal/cornerstone/corner/pulls/1568",
                        "ci_status": "pending",
                        "ci_green": 2,
                        "ci_total": 5,
                        "merged": False,
                    }
                ],
                "child_issues": [{"attempt_id": "0c52.2", "issue": 1601}],
            },
            {
                "id": "e4c3",
                "repo": "cornerstone/corner",
                "issue": 1500,
                "ref": "#1500",
                "name": "issue-1500",
                "workflow": "feature",
                "attempts": [
                    {
                        "id": "e4c3.1",
                        "run_id": "e4c3",
                        "n": 1,
                        "state": "running",
                        "failure_class": None,
                        "started_at": (NOW - timedelta(minutes=9)).isoformat(),
                        "ended_at": None,
                        "tokens_in": 0,
                        "tokens_out": 0,
                        "tokens_cache": 0,
                    }
                ],
                "claims": [{"attempt_id": "e4c3.1", "path_glob": "mcp/reports/data.py", "contested": True}],
                "prs": [],
                "child_issues": [],
            },
        ],
    }
    document.update(overrides)
    return document


def test_runs_tree_draws_run_attempts_files_pr_and_child_issues():
    from fleet.cli.graph import render_runs

    lines = [strip(line).strip() for line in render_runs(runs_scene(), 160)]
    assert lines[0] == "#1572 security-gates  cornerstone/corner · bugfix · 2 pods"
    parked = next(line for line in lines if "0c52.1" in line)
    assert "parked" in parked and "infra" in parked
    running = next(line for line in lines if "0c52.2" in line)
    assert "running" in running and "25m 00s" in running and "15.20M" in running
    # The document is the contract: the 0c52 block is everything before #1500's
    # header, so each run's files line is found inside its own block.
    second = next(i for i, line in enumerate(lines) if line.startswith("#1500"))
    first_block, second_block = lines[:second], lines[second:]
    files = next(line for line in first_block if line.lstrip("│└├─ ").startswith("files"))
    assert "mcp/tools/rank_parcels.py" in files and "mcp/reports/data.py" in files
    assert "⚠ contested with e4c3.1" in files
    assert any("PR #1568" in line and "ci pending 2/5" in line for line in first_block)
    assert any(line.lstrip("│└├─ ").startswith("child issues") and "#1601" in line for line in first_block)
    # The second run holds the other end of the contested glob.
    other_files = next(line for line in second_block if line.lstrip("│└├─ ").startswith("files"))
    assert "⚠ contested with 0c52.2" in other_files


def test_runs_tree_names_the_contested_glob_at_the_bottom():
    from fleet.cli.graph import render_runs

    lines = [strip(line) for line in render_runs(runs_scene(), 160)]
    contested = [line for line in lines if line.startswith("contested")]
    assert len(contested) == 1
    assert "mcp/reports/data.py" in contested[0] and "0c52.2 ↔ e4c3.1" in contested[0]


def test_runs_tree_is_empty_when_nothing_is_open():
    from fleet.cli.graph import render_runs

    assert [strip(line) for line in render_runs(runs_scene(runs=[]), 80)] == [" no open runs"]


@pytest.mark.parametrize("width", [60, 100, 140, 200])
def test_runs_tree_never_exceeds_the_requested_width(width):
    from fleet.cli.graph import render_runs

    assert all(vis(line) <= width for line in render_runs(runs_scene(), width))


def test_runs_tree_leaks_no_ansi_and_keeps_markers_balanced():
    """§10 item 11's bar: renderers emit markers, never escapes; to_ansi is the
    only place a colour becomes an escape, and it must return to default."""
    from fleet.cli.graph import render_runs
    from fleet.cli.render import ANSI, DEFAULT_COLOUR, to_ansi

    lines = render_runs(runs_scene(), 140)
    for line in lines:
        assert "\x1b" not in line, "a raw line never carries an escape"
        assert line.count("{") == line.count("}"), "every opened marker closes"
        rendered = to_ansi(line)
        assert ANSI_ESCAPE.sub("", rendered) == strip(line)
        assert not rendered.endswith(tuple(v for k, v in ANSI.items() if k != DEFAULT_COLOUR))


# -------------------------------------------------------------- the document join


def _runs_stats(**overrides: Any) -> dict[str, Any]:
    """`stats_for_watch()` as the runs graph reads it: `now` + `active`."""
    stats: dict[str, Any] = {
        "now": NOW.isoformat(),
        "active": [
            {
                "id": "e4c3.1",
                "run_id": "e4c3",
                "n": 1,
                "state": "running",
                "repo": "cornerstone/corner",
                "issue": 1500,
                "ref": "#1500",
                "name": "issue-1500",
                "run_workflow": "feature",
                "started_at": (NOW - timedelta(minutes=9)).isoformat(),
                "ended_at": None,
                "tokens_in": 0,
                "tokens_out": 0,
                "tokens_cache": 0,
            },
            {
                "id": "0c52.1",
                "run_id": "0c52",
                "n": 1,
                "state": "parked",
                "repo": "cornerstone/corner",
                "issue": 1572,
                "ref": "#1572",
                "name": "security-gates",
                "run_workflow": "bugfix",
                "started_at": (NOW - timedelta(hours=2)).isoformat(),
                "ended_at": (NOW - timedelta(hours=1)).isoformat(),
                "tokens_in": 0,
                "tokens_out": 0,
                "tokens_cache": 0,
            },
            {
                "id": "0c52.2",
                "run_id": "0c52",
                "n": 2,
                "state": "running",
                "repo": "cornerstone/corner",
                "issue": 1572,
                "ref": "#1572",
                "name": "security-gates",
                "run_workflow": "bugfix",
                "started_at": (NOW - timedelta(minutes=25)).isoformat(),
                "ended_at": None,
                "tokens_in": 0,
                "tokens_out": 0,
                "tokens_cache": 0,
            },
        ],
    }
    stats.update(overrides)
    return stats


def test_runs_document_joins_the_three_ledger_reads():
    from fleet.cli.graph import runs_document

    claims = [
        {"attempt_id": "0c52.2", "repo": "cornerstone/corner", "path_glob": "mcp/reports/data.py", "contested": True},
        {"attempt_id": "e4c3.1", "repo": "cornerstone/corner", "path_glob": "mcp/reports/data.py", "contested": True},
        # A claim whose attempt is not on the picture is dropped, not invented.
        {"attempt_id": "dead.1", "repo": "cornerstone/corner", "path_glob": "gone.py", "contested": False},
    ]
    events = {
        "0c52": [
            {
                "id": 3,
                "attempt_id": "0c52.2",
                "ts": NOW.isoformat(),
                "kind": "ci",
                "payload": {"pr": 1568, "status": "pending", "contexts": {"a": "success", "b": "failure"}},
            },
            {
                "id": 2,
                "attempt_id": "0c52.2",
                "ts": NOW.isoformat(),
                "kind": "push",
                "payload": {"pr": 1568, "url": "u"},
            },
            {
                "id": 1,
                "attempt_id": "0c52.2",
                "ts": NOW.isoformat(),
                "kind": "tool.call",
                "payload": {"tool": "gitea.issue.create", "issue": 1601},
            },
            # A push with only a branch names no PR: it is not a node.
            {"id": 0, "attempt_id": "0c52.1", "ts": NOW.isoformat(), "kind": "push", "payload": {"branch": "x"}},
        ],
        "e4c3": [],
    }
    document = runs_document(_runs_stats(), claims, events)
    # Deterministic order: by repo, then issue.
    assert [r["id"] for r in document["runs"]] == ["e4c3", "0c52"]
    by_id = {r["id"]: r for r in document["runs"]}
    assert by_id["0c52"]["issue"] == 1572 and by_id["0c52"]["workflow"] == "bugfix"
    assert [a["id"] for a in by_id["0c52"]["attempts"]] == ["0c52.1", "0c52.2"]
    assert [c["path_glob"] for c in by_id["0c52"]["claims"]] == ["mcp/reports/data.py"]
    assert by_id["0c52"]["prs"] == [
        {
            "attempt_id": "0c52.2",
            "pr": 1568,
            "url": "u",
            "ci_status": "pending",
            "ci_green": 1,
            "ci_total": 2,
            "merged": False,
        }
    ]
    assert by_id["0c52"]["child_issues"] == [{"attempt_id": "0c52.2", "issue": 1601}]
    assert all(c["path_glob"] != "gone.py" for r in document["runs"] for c in r["claims"])
    assert document["now"] == NOW.isoformat()


def test_runs_document_without_events_or_claims_is_runs_and_attempts_only():
    from fleet.cli.graph import runs_document

    document = runs_document(_runs_stats(), [], {})
    assert [r["id"] for r in document["runs"]] == ["e4c3", "0c52"]
    for run in document["runs"]:
        assert run["claims"] == [] and run["prs"] == [] and run["child_issues"] == []


# --------------------------------------------------------------------- the verb


def runs_fake(monkeypatch) -> FakeClient:
    fake = FakeClient()
    monkeypatch.setattr("fleet.cli.make_client", lambda pg, url: fake)
    return fake


def test_graph_once_draws_the_runs_graph_from_the_three_reads(monkeypatch):
    fake = runs_fake(monkeypatch)
    fake.stats = _runs_stats()
    fake.claims_scene = [
        {"attempt_id": "0c52.2", "path_glob": "mcp/reports/data.py", "contested": True},
        {"attempt_id": "e4c3.1", "path_glob": "mcp/reports/data.py", "contested": True},
    ]
    fake.events_by_run = {
        "0c52": [
            {"id": 1, "attempt_id": "0c52.2", "ts": NOW.isoformat(), "kind": "push", "payload": {"pr": 1568}},
            {
                "id": 2,
                "attempt_id": "0c52.2",
                "ts": NOW.isoformat(),
                "kind": "tool.call",
                "payload": {"tool": "gitea.issue.create", "issue": 1601},
            },
        ],
        "e4c3": [],
    }
    result = CliRunner().invoke(cli, ["graph", "--once", "--width", "140"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    out = result.output
    assert "#1572 security-gates" in out and "#1500 issue-1500" in out
    assert "PR #1568" in out and "#1601" in out
    assert "⚠ contested with" in out
    # The view reads exactly the three ledger methods: status (unrecorded by
    # the fake, like the panel's), claims, and one run_events per run — never
    # the fourth read (`graph`) the deployment view is built on.
    verbs = [c[0] for c in fake.calls]
    assert "graph" not in verbs and "run" not in verbs
    assert verbs.count("run_events") == 2
    assert ("claims", (None,)) in fake.calls


def test_graph_once_run_selects_a_single_run(monkeypatch):
    fake = runs_fake(monkeypatch)
    fake.stats = _runs_stats()
    args = ["graph", "--once", "--run", "0c52", "--width", "140"]
    result = CliRunner().invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert "#1572" in result.output and "#1500" not in result.output
    assert [c for c in fake.calls if c[0] == "run_events"] == [("run_events", ("0c52",))]


def test_graph_once_run_rejects_an_unknown_run(monkeypatch):
    fake = runs_fake(monkeypatch)
    fake.stats = _runs_stats()
    result = CliRunner().invoke(cli, ["graph", "--once", "--run", "nope", "--width", "140"])
    assert result.exit_code == 2
    assert "no such open run" in result.output
    assert not [c for c in fake.calls if c[0] == "run_events"]


def test_graph_once_repo_filters_runs_and_claims(monkeypatch):
    runner = CliRunner()
    fake = runs_fake(monkeypatch)
    fake.stats = _runs_stats()
    args = ["graph", "--once", "--repo", "cornerstone/corner", "--width", "140"]
    result = runner.invoke(cli, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert ("claims", ("cornerstone/corner",)) in fake.calls

    args = ["graph", "--once", "--repo", "cornerstone/nothing", "--width", "140"]
    other = runner.invoke(cli, args, catch_exceptions=False)
    assert other.exit_code == 0
    assert "no open runs" in other.output


def test_graph_once_json_is_the_document(monkeypatch):
    fake = runs_fake(monkeypatch)
    fake.stats = _runs_stats()
    result = CliRunner().invoke(cli, ["graph", "--once", "--json"], catch_exceptions=False)
    assert result.exit_code == 0
    document = json.loads(result.output)
    assert set(document) == {"now", "runs"}
    assert {r["id"] for r in document["runs"]} == {"0c52", "e4c3"}


def test_graph_once_on_an_empty_fleet_exits_zero(monkeypatch):
    fake = runs_fake(monkeypatch)
    fake.stats = {"now": NOW.isoformat(), "active": []}
    result = CliRunner().invoke(cli, ["graph", "--once"], catch_exceptions=False)
    assert result.exit_code == 0
    assert "no open runs" in result.output
    assert not [c for c in fake.calls if c[0] == "run_events"]


async def test_graph_once_renders_the_seeded_scene(store, pg_url, monkeypatch):
    """The acceptance line: `fleet demo --seed && fleet graph --once` draws the
    seeded scene, contested claim included (the #16 red relationship)."""
    await demo.seed(store)
    from fleet.cli.client import PgClient

    client = PgClient(pg_url)
    monkeypatch.setattr("fleet.cli.make_client", lambda pg, url: client)
    result = CliRunner().invoke(cli, ["graph", "--once", "--width", "140"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    out = result.output
    for ref in ("#1349", "#1385", "#1209", "#1420", "#1446"):
        assert ref in out, f"{ref} is a seeded open run"
    assert "client/src/**" in out
    contested = [line for line in out.splitlines() if "contested" in line and "client/src/**" in line]
    assert any("↔" in line for line in contested), "the contested claim is drawn distinctly"
    client.close()
