"""`fleet graph` — the tree, the DOT graph, and the snapshot they draw (spec §12c).

The renderer is pure, so most of this file is a hand-built snapshot rendered at
a fixed width and read back: the relationships the view exists to show — a file
claimed by two pods, a red PR, an open question, the issues a run filed — each
have to survive the trip from the ledger to a line of text.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner
from test_cli_actions_validation import FakeClient

from fleet.cli import cli, demo
from fleet.cli.graph import render_dot, render_gantt, render_tree
from fleet.cli.render import strip, vis
from fleet.model import EventKind, State

NOW = datetime(2026, 9, 6, 12, 0, tzinfo=UTC)


def snapshot(**overrides: Any) -> dict[str, Any]:
    """One node, two deployments (one idle), two pods fighting over one file."""
    document: dict[str, Any] = {
        "now": NOW.isoformat(),
        "nodes": [{"node": "fleet-1"}],
        "models": [
            {"name": "Qwen3.8-27B-FP8@a", "tier": "ic", "endpoint": "http://10.0.3.31:8001/v1"},
            {"name": "claude-opus-5", "tier": "review", "endpoint": "http://10.0.3.30:4000"},
        ],
        "attempts": [
            {
                "id": "caa1.2",
                "run_id": "caa1",
                "n": 2,
                "state": "running",
                "node": "fleet-1",
                "model_name": "Qwen3.8-27B-FP8@a",
                "issue": 1413,
                "name": "issue-1413",
                "started_at": (NOW - timedelta(minutes=41)).isoformat(),
                "ended_at": None,
                "tokens_in": 10_000_000,
                "tokens_out": 5_200_000,
                "tokens_cache": 0,
            },
            {
                "id": "e4c3.2",
                "run_id": "e4c3",
                "n": 2,
                "state": "queued",
                "node": "fleet-1",
                "model_name": None,
                "issue": 1500,
                "name": "issue-1500",
                "started_at": None,
                "ended_at": None,
                "tokens_in": 0,
                "tokens_out": 0,
                "tokens_cache": 0,
            },
        ],
        "claims": [
            {"attempt_id": "caa1.2", "repo": "r", "path_glob": "mcp/tools/rank_parcels.py", "contested": False},
            {"attempt_id": "caa1.2", "repo": "r", "path_glob": "mcp/reports/data.py", "contested": True},
            {"attempt_id": "e4c3.2", "repo": "r", "path_glob": "mcp/reports/data.py", "contested": True},
        ],
        "prs": [
            {
                "attempt_id": "caa1.2",
                "pr": 1568,
                "url": "https://git.example.internal/cornerstone/corner/pulls/1568",
                "ci_status": "pending",
                "ci_green": 2,
                "ci_total": 5,
                "merged": False,
            }
        ],
        "questions": [
            {
                "qid": "q41",
                "attempt_id": "caa1.2",
                "q_class": "clarify",
                "ttl_s": 14_400,
                "ts": (NOW - timedelta(hours=1)).isoformat(),
                "summary": "drawer or listings?",
            }
        ],
        "child_issues": [
            {"attempt_id": "caa1.2", "run": "caa1", "parent_issue": 1413, "issue": 1601},
            {"attempt_id": "caa1.2", "run": "caa1", "parent_issue": 1413, "issue": 1602},
        ],
    }
    document.update(overrides)
    return document


# --------------------------------------------------------------------- tree


def test_tree_draws_node_model_and_pod():
    lines = [strip(line) for line in render_tree(snapshot(), 140)]
    assert lines[0] == "fleet-1"
    assert "Qwen3.8-27B-FP8@a  ic · 10.0.3.31:8001 · 1 pod" in lines[1]
    pod = next(line for line in lines if "caa1.2" in line)
    assert "#1413 issue-1413" in pod and "running" in pod
    assert "41m 00s · 15.20M" in pod


def test_tree_lists_a_deployment_with_no_pods():
    """An idle deployment is a fact about the fleet; dropping it hides a model swap."""
    lines = [strip(line) for line in render_tree(snapshot(), 140)]
    assert any("claude-opus-5" in line and "0 pods" in line for line in lines)


def test_tree_marks_the_contested_file_on_both_pods():
    lines = [strip(line) for line in render_tree(snapshot(), 160)]
    files = [line for line in lines if line.lstrip("│└├─ ").startswith("files")]
    assert len(files) == 2
    assert any("⚠ contested with e4c3.2" in line for line in files)
    assert any("⚠ contested with caa1.2" in line for line in files)
    assert any(line.startswith("contested") and "caa1.2 ↔ e4c3.2" in line for line in lines)


def test_tree_shows_the_pr_the_question_and_the_child_issues():
    lines = [strip(line) for line in render_tree(snapshot(), 160)]
    assert any("PR #1568" in line and "ci pending 2/5" in line for line in lines)
    assert any("Q41 open" in line and "ttl 3h00" in line for line in lines)
    assert any(line.startswith("child issues") and "caa1 #1413 → #1601 #1602" in line for line in lines)


def test_tree_puts_an_unleased_pod_in_its_own_group():
    lines = [strip(line) for line in render_tree(snapshot(), 140)]
    group = next(i for i, line in enumerate(lines) if "unleased" in line)
    assert "e4c3.2" in lines[group + 1]


@pytest.mark.parametrize("width", [60, 100, 140])
def test_tree_never_exceeds_the_requested_width(width):
    assert all(vis(line) <= width for line in render_tree(snapshot(), width))


def test_empty_fleet_says_so():
    assert [strip(line) for line in render_tree(snapshot(attempts=[]), 80)] == [" no pods"]


# ---------------------------------------------------------------------- dot


def test_dot_is_valid_and_quotes_every_id():
    dot = render_dot(snapshot())
    assert dot.startswith("digraph fleet {") and dot.rstrip().endswith("}")
    assert dot.count("{") == dot.count("}")
    body = [line.strip() for line in dot.splitlines()[1:-1] if line.strip()]
    for line in body:
        assert line.endswith(";"), line
    # `@` in a deployment name and `/`/`.` in a path glob are DOT syntax unquoted.
    assert '"model:Qwen3.8-27B-FP8@a" [label="Qwen3.8-27B-FP8@a\\nic", shape=component];' in dot
    assert '"file:mcp/reports/data.py"' in dot
    edges = re.findall(r"^\s+(\S+) -> (\S+?)(?: \[[^\]]*\])?;$", dot, re.M)
    assert edges, "a graph with pods has edges"
    for edge in edges:
        assert all(re.fullmatch(r'"[^"]+"', part) for part in edge), edge


def test_dot_has_the_edges_the_tree_flattens():
    dot = render_dot(snapshot())
    assert '"node:fleet-1" -> "model:Qwen3.8-27B-FP8@a";' in dot
    assert '"model:Qwen3.8-27B-FP8@a" -> "attempt:caa1.2";' in dot
    assert '"attempt:caa1.2" -> "pr:1568";' in dot
    assert '"attempt:caa1.2" -> "question:q41";' in dot
    assert '"attempt:caa1.2" -> "issue:1601";' in dot
    # Both pods point at the contested file, and that edge is the red one.
    assert '"attempt:caa1.2" -> "file:mcp/reports/data.py" [color=red];' in dot
    assert '"attempt:e4c3.2" -> "file:mcp/reports/data.py" [color=red];' in dot
    assert '"attempt:caa1.2" -> "file:mcp/tools/rank_parcels.py";' in dot


# ----------------------------------------------------------------- snapshot


async def test_graph_snapshot_over_the_seeded_scene(store):
    """The demo scene plus a claim, a PR and a child issue, read back through the store."""
    await demo.seed(store)
    pods = {a["issue"]: a for a in (await store.graph_snapshot())["attempts"]}
    assert set(pods) == {1349, 1385, 1209, 1420, 1446}, "terminal attempts stay off the picture"

    running = pods[1349]["id"]
    await store.add_claim(running, demo.REPO, "client/src/a.tsx", contested=False)
    await store.add_event(running, EventKind.PUSH, {"pr": 1568, "url": "https://git/pulls/1568"})
    await store.add_event(running, EventKind.CI, {"pr": 1568, "status": "failure", "contexts": {"ci": "failure"}})
    await store.add_event(running, EventKind.CI, {"pr": 1568, "status": "success", "contexts": {"ci": "success"}})
    await store.add_event(
        running, EventKind.TOOL_CALL, {"tool": "gitea.issue.create", "issue": 1601, "args": {"title": "follow-up"}}
    )

    snap = await store.graph_snapshot()
    assert snap["nodes"] == [{"node": demo.NODE}]
    assert {m["name"] for m in snap["models"]} == {demo.IC_MODEL.name, demo.REVIEW_MODEL.name}
    assert {c["path_glob"] for c in snap["claims"] if c["attempt_id"] == running} == {
        "client/src/**",
        "client/src/a.tsx",
    }
    prs = [p for p in snap["prs"] if p["attempt_id"] == running]
    assert prs == [
        {
            "attempt_id": running,
            "pr": 1568,
            "url": "https://git/pulls/1568",
            "ci_status": "success",  # the newest ci event wins
            "ci_green": 1,
            "ci_total": 1,
            "merged": False,
        }
    ]
    assert snap["child_issues"] == [
        {"attempt_id": running, "run": running.split(".")[0], "parent_issue": 1349, "issue": 1601}
    ]
    assert {q["qid"] for q in snap["questions"]} == {"q40", "q41"}
    # The seeded pushes carry only a branch, so they name no PR.
    assert all(p["pr"] == 1568 for p in snap["prs"])
    assert strip(render_tree(snap, 160)[0]) == demo.NODE


async def test_graph_snapshot_filters_by_repo_and_reopens_the_window(store):
    await demo.seed(store)
    assert (await store.graph_snapshot("cornerstone/nothing"))["attempts"] == []

    ended = [a for a in await store.list_attempts() if a.state is State.PARKED]
    assert ended, "the demo scene parks one attempt"
    with_ended = await store.graph_snapshot(include_ended_since=datetime.now(UTC) - timedelta(hours=24))
    assert ended[0].id in {a["id"] for a in with_ended["attempts"]}
    assert ended[0].id not in {a["id"] for a in (await store.graph_snapshot())["attempts"]}


async def test_graph_endpoint_matches_the_store(store, pg_url, monkeypatch):
    """`--pg` and the renderer agree: the CLI draws exactly what the ledger returns."""
    await demo.seed(store)
    from fleet.cli.client import PgClient

    client = PgClient(pg_url)
    try:
        assert {a["id"] for a in client.graph()["attempts"]} == {
            a["id"] for a in (await store.graph_snapshot())["attempts"]
        }
    finally:
        client.close()


# --------------------------------------------------------------------- verb


@pytest.fixture
def fake(monkeypatch):
    client = FakeClient()
    client.snapshot = snapshot()
    monkeypatch.setattr("fleet.cli.make_client", lambda pg, url: client)
    return client


def test_gantt_draws_a_bar_for_each_timed_attempt() -> None:
    doc = {
        "now": NOW.isoformat(),
        "run": {"id": "caa1", "repo": "cornerstone/corner", "issue": 1413, "name": "issue-1413", "workflow": "bugfix"},
        "attempts": [
            {
                "n": 1,
                "state": "done",
                "started_at": (NOW - timedelta(minutes=40)).isoformat(),
                "ended_at": (NOW - timedelta(minutes=20)).isoformat(),
            },
            {
                "n": 2,
                "state": "running",
                "started_at": (NOW - timedelta(minutes=10)).isoformat(),
                "ended_at": None,
            },
        ],
    }
    lines = [strip(line) for line in render_gantt(doc, 80)]
    assert any("attempt 1" in line and "done" in line for line in lines)
    assert any("attempt 2" in line and "running" in line for line in lines)
    assert any("█" in line for line in lines)


def test_graph_json_is_the_raw_snapshot(fake):
    result = CliRunner().invoke(cli, ["graph", "--fleet", "--json"], catch_exceptions=False)
    assert result.exit_code == 0
    assert json.loads(result.output)["attempts"][0]["id"] == "caa1.2"
    assert fake.calls == [("graph", (None, None))]


def test_graph_dot_emits_dot(fake):
    result = CliRunner().invoke(cli, ["graph", "--dot"], catch_exceptions=False)
    assert result.exit_code == 0
    assert result.output.startswith("digraph fleet {")
    assert '"attempt:caa1.2" -> "pr:1568";' in result.output


def test_graph_all_asks_for_a_24h_window(fake):
    result = CliRunner().invoke(cli, ["graph", "--all", "--repo", "cornerstone/corner", "--width", "100"])
    assert result.exit_code == 0
    (verb, (repo, since)) = fake.calls[0]
    assert verb == "graph" and repo == "cornerstone/corner"
    age = datetime.now(UTC) - datetime.fromisoformat(since)
    assert timedelta(hours=23, minutes=59) < age < timedelta(hours=24, minutes=1)


def test_graph_on_an_empty_fleet_exits_zero(fake):
    fake.snapshot = snapshot(attempts=[])
    result = CliRunner().invoke(cli, ["graph", "--fleet"], catch_exceptions=False)
    assert result.exit_code == 0
    assert "no pods" in result.output


# --------------------------------------------------------------------- cosmo


def test_cosmo_document_has_every_relationship_as_an_edge_between_known_nodes():
    from fleet.cli.graph import cosmo_document

    doc = cosmo_document(snapshot())
    ids = [n["id"] for n in doc["nodes"]]
    assert len(ids) == len(set(ids)), "node ids are unique"
    assert all(len(n["id"]) <= 13 and len(n["value"]) <= 13 for n in doc["nodes"]), "Cosmo cuts 14+ down to 12"
    by_id = {n["id"]: n["value"] for n in doc["nodes"]}
    assert by_id["caa1.2"].startswith("#1413")
    assert "PR 1568" in by_id and by_id["PR 1568"].startswith("ci ")
    assert any(v == "⚠ contested" for v in by_id.values()), "a contested file is a node"
    for e in doc["edges"]:
        assert e["source"] in by_id and e["target"] in by_id, e
    edges = {(e["source"], e["target"]) for e in doc["edges"]}
    assert ("caa1.2", "PR 1568") in edges
    assert any(t == "caa1.2" for s, t in edges), "the pod hangs off its deployment"


def test_cosmo_document_of_an_empty_fleet_still_lists_the_deployments():
    from fleet.cli.graph import cosmo_document

    doc = cosmo_document(snapshot(attempts=[], claims=[], prs=[], questions=[], child_issues=[]))
    assert all("0 pod" in n["value"] for n in doc["nodes"] if n["value"] != "node")


def test_graph_opens_cosmo_on_the_document_when_it_is_installed(fake, monkeypatch, tmp_path):
    monkeypatch.setattr("fleet.cli.actions.sys", terminal_streams(True, True))
    launched: list[list[str]] = []
    monkeypatch.setattr("fleet.cli.actions.find_cosmo", lambda: "/usr/local/bin/cosmo")
    monkeypatch.setattr("fleet.cli.actions.os.execv", lambda path, argv: launched.append(argv))
    result = CliRunner().invoke(cli, ["graph", "--fleet", "--theme", "aura"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    (argv,) = launched
    assert argv[:2] == ["/usr/local/bin/cosmo", "--file"] and argv[3:] == ["--colorscheme", "aura"]
    doc = json.loads(open(argv[2]).read())
    assert {n["id"] for n in doc["nodes"]} >= {"caa1.2", "PR 1568"}


def test_graph_falls_back_to_the_tree_and_says_why_when_cosmo_is_missing(fake, monkeypatch):
    monkeypatch.setattr("fleet.cli.actions.sys", terminal_streams(True, True))
    monkeypatch.setattr("fleet.cli.actions.find_cosmo", lambda: None)
    result = CliRunner().invoke(cli, ["graph", "--fleet", "--width", "120"], catch_exceptions=False)
    assert result.exit_code == 0
    assert "caa1.2" in result.output and "cosmo is not installed" in result.output
    explicit = CliRunner().invoke(cli, ["graph", "--fleet", "--tree", "--width", "120"], catch_exceptions=False)
    assert "caa1.2" in explicit.output and "not installed" not in explicit.output


def terminal_streams(stdin_tty: bool, stdout_tty: bool) -> SimpleNamespace:
    return SimpleNamespace(
        stdin=SimpleNamespace(isatty=lambda: stdin_tty),
        stdout=SimpleNamespace(isatty=lambda: stdout_tty),
    )


@pytest.mark.parametrize("stdin_tty,stdout_tty", [(False, True), (True, False), (False, False)])
@pytest.mark.parametrize("job_view", [False, True])
def test_graph_uses_text_when_input_or_output_is_not_a_terminal(fake, monkeypatch, stdin_tty, stdout_tty, job_view):
    monkeypatch.setattr("fleet.cli.actions.sys", terminal_streams(stdin_tty, stdout_tty))
    monkeypatch.setattr("fleet.cli.actions.find_cosmo", lambda: "/usr/local/bin/cosmo")
    monkeypatch.setattr(
        "fleet.cli.actions.os.execv", lambda *args: pytest.fail("Cosmo requires an interactive terminal")
    )
    if job_view:
        fake.document = job()
    result = CliRunner().invoke(cli, ["graph", "#1572" if job_view else "--fleet"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert ("attempt 2" if job_view else "caa1.2") in result.output
    assert "not installed" not in result.output


def test_graph_cosmo_json_prints_the_document(fake):
    result = CliRunner().invoke(cli, ["graph", "--fleet", "--cosmo-json"], catch_exceptions=False)
    assert result.exit_code == 0
    doc = json.loads(result.output)
    assert set(doc) == {"nodes", "edges"}


def test_cosmo_document_keeps_two_deployments_apart_when_their_names_only_differ_in_the_tail():
    """Live bug: `Qwen3.8-27B-FP8@a` and `@b` both cut to `Qwen3.8-27B-F…`, folded into one
    node, and the card with the pod on it read `0 pods`."""
    from fleet.cli.graph import cosmo_document

    snap = snapshot()
    snap["models"] = [
        {"name": "Qwen3.8-27B-FP8@a", "tier": "ic", "endpoint": "http://10.0.3.31:8001/v1"},
        {"name": "Qwen3.8-27B-FP8@b", "tier": "ic", "endpoint": "http://10.0.3.32:8002/v1"},
    ]
    for attempt in snap["attempts"]:
        attempt["model_name"] = "Qwen3.8-27B-FP8@b"
    doc = cosmo_document(snap)
    values = {n["id"]: n["value"] for n in doc["nodes"]}
    a = next(i for i in values if i.endswith("P8@a"))
    b = next(i for i in values if i.endswith("P8@b"))
    assert a != b and len(a) <= 13 and len(b) <= 13
    assert values[a] == "ic 0 pods" and values[b].startswith("ic ") and "0 pod" not in values[b]
    ids = {n["id"] for n in doc["nodes"]}
    assert all(e["source"] in ids and e["target"] in ids for e in doc["edges"])
    assert ("caa1.2" in ids) and any(e["source"] == b and e["target"] == "caa1.2" for e in doc["edges"])


# ------------------------------------------------------------------ one job's flow


def job(**overrides: Any) -> dict[str, Any]:
    """A bugfix run on its second attempt: the first parked on infra, the second is
    blocked on a question and has filed a child issue; nothing pushed yet."""
    document: dict[str, Any] = {
        "now": NOW.isoformat(),
        "run": {
            "id": "0c52",
            "repo": "cornerstone/corner",
            "issue": 1572,
            "workflow": "bugfix",
            "name": "security-gates-lints-pre-existing",
            "state": "needs_answer",
        },
        "route": {"repo": "cornerstone/corner", "issue": 1572, "workflow": "bugfix", "change_class": "code-shaped"},
        "attempts": [
            {
                "id": "0c52.1",
                "run_id": "0c52",
                "n": 1,
                "state": "parked",
                "failure_class": "infra",
                "started_at": (NOW - timedelta(hours=2)).isoformat(),
                "ended_at": (NOW - timedelta(hours=1)).isoformat(),
            },
            {
                "id": "0c52.2",
                "run_id": "0c52",
                "n": 2,
                "state": "needs_answer",
                "failure_class": None,
                "started_at": (NOW - timedelta(minutes=25)).isoformat(),
                "ended_at": None,
            },
        ],
        "events": [
            {
                "id": 1,
                "attempt_id": "0c52.1",
                "ts": (NOW - timedelta(hours=2)).isoformat(),
                "kind": "attempt.start",
                "payload": {},
            },
            {
                "id": 2,
                "attempt_id": "0c52.2",
                "ts": (NOW - timedelta(minutes=20)).isoformat(),
                "kind": "question",
                "payload": {"qid": "q6b3fe7", "q_class": "clarify"},
            },
        ],
        "prs": [],
        "questions": [
            {
                "qid": "q6b3fe7",
                "attempt_id": "0c52.2",
                "q_class": "clarify",
                "ttl_s": 14400,
                "ts": (NOW - timedelta(minutes=20)).isoformat(),
                "summary": "Which reading?",
            }
        ],
        "child_issues": [{"attempt_id": "0c52.2", "run": "0c52", "parent_issue": 1572, "issue": 1577}],
    }
    document.update(overrides)
    return document


def test_flow_document_is_the_stage_spine_with_attempts_standing_in_for_fix():
    from fleet.cli.graph import STAGES, flow_document

    doc = flow_document(job())
    ids = [n["id"] for n in doc["nodes"]]
    assert ids[:3] == ["triage", "attempt 1", "attempt 2"]
    assert ids[-7:] == list(STAGES[2:])
    values = {n["id"]: n["value"] for n in doc["nodes"]}
    assert values["triage"] == "✓ code-shaped"
    assert values["attempt 1"] == "✗parked infra"  # 14 → the space after the mark goes, not the word
    assert values["attempt 2"].startswith("● blocked")
    assert values["Q6B3FE7"] == "● other"  # Cosmo keeps the category whole in its 13-column budget.
    assert values["#1577"] == "child issue"
    assert values["verify"] == "○" and values["close"] == "○"
    edges = {(e["source"], e["target"]) for e in doc["edges"]}
    assert ("triage", "attempt 1") in edges and ("attempt 1", "attempt 2") in edges
    assert ("attempt 2", "Q6B3FE7") in edges and ("attempt 2", "#1577") in edges
    assert ("attempt 2", "verify") in edges and ("review", "merge") in edges
    assert all(len(n["id"]) <= 13 and len(n["value"]) <= 13 for n in doc["nodes"])


def test_flow_document_reads_pushed_ci_review_and_merge_off_the_ledger():
    from fleet.cli.graph import flow_document

    done = job(
        prs=[
            {"attempt_id": "0c52.2", "pr": 1568, "ci_status": "success", "ci_green": 5, "ci_total": 5, "merged": True}
        ],
        events=[
            {
                "id": 1,
                "attempt_id": "0c52.2",
                "ts": NOW.isoformat(),
                "kind": "evidence",
                "payload": {"type": "tests-red-green", "ok": True},
            },
            {"id": 2, "attempt_id": "0c52.2", "ts": NOW.isoformat(), "kind": "verdict", "payload": {"verdict": "held"}},
            {
                "id": 3,
                "attempt_id": "0c52.2",
                "ts": NOW.isoformat(),
                "kind": "verdict",
                "payload": {"verdict": "approved"},
            },
            {"id": 4, "attempt_id": "0c52.2", "ts": NOW.isoformat(), "kind": "merge", "payload": {"pr": 1568}},
            {"id": 5, "attempt_id": "0c52.2", "ts": NOW.isoformat(), "kind": "answer", "payload": {"qid": "q6b3fe7"}},
        ],
        questions=[],
    )
    done["run"]["state"] = "done"
    done["attempts"][1]["state"] = "done"
    values = {n["id"]: n["value"] for n in flow_document(done)["nodes"]}
    assert values["verify"] == "✓ red→green"
    assert values["push"] == "✓ PR #1568"
    assert values["ci"] == "✓ success 5/5"
    assert values["review"] == "✓ approved"
    assert values["merge"] == "✓ merged"
    assert values["close"] == "✓ closed"
    assert values["attempt 2"] == "✓ done"


def test_flow_document_marks_the_current_stage_from_the_run_state():
    from fleet.cli.graph import flow_document

    waiting = job(
        prs=[
            {"attempt_id": "0c52.2", "pr": 1568, "ci_status": "pending", "ci_green": 2, "ci_total": 5, "merged": False}
        ],
        questions=[],
    )
    waiting["run"]["state"] = "ci_wait"
    waiting["attempts"][1]["state"] = "ci_wait"
    values = {n["id"]: n["value"] for n in flow_document(waiting)["nodes"]}
    assert values["push"] == "✓ PR #1568"
    assert values["ci"] == "● pending 2/5"
    assert values["review"] == "○"
    assert values["verify"] == "✓"  # a stage behind the current one is done even without its own event


def test_render_flow_is_a_progress_tree_with_attempts_under_fix():
    """The text form is a progress tree (fleet#229): the head counts stages, every
    row is `mark word · detail`, attempts and their questions hang off `fix` with
    box connectors, the first unreached stage names what it waits on, and the
    unreached tail folds into one row."""
    from fleet.cli.graph import render_flow

    lines = [strip(line) for line in render_flow(job(), 120)]
    assert lines[0].startswith(" #1572 security-gates-lints-pre-existing")
    assert lines[0].endswith("needs_answer · 1 of 9 stages")
    assert lines[1] == " ├─ triage   ✓ done · code-shaped"
    assert lines[2] == " ├─ fix      ● attempt 2"
    assert lines[3] == " │  ├─ 0c52.1   ✗ parked · infra"
    assert lines[4].startswith(" │  └─ 0c52.2   ● blocked 25m")
    assert lines[5].startswith(" │     ├─ Q6B3FE7  ● other → human · ttl 3h40") and '"Which reading?"' in lines[5]
    assert lines[6].startswith(" │     └─ #1577    child issue")
    assert lines[7] == " ├─ verify   ○ waiting on 0c52.2"
    assert lines[8] == " └─ push · ci · review · merge · smoke · close   ○ not reached"
    assert len(lines) == 9
    assert all(vis(line) <= 120 for line in lines)


def test_render_flow_further_along_counts_done_stages_and_waits_on_ci():
    from fleet.cli.graph import render_flow

    doc = job(
        run={
            "id": "7f3a",
            "repo": "cornerstone/corner",
            "issue": 1568,
            "workflow": "bugfix",
            "name": "x",
            "state": "ci_wait",
        },
        attempts=[
            {
                "id": "7f3a.1",
                "run_id": "7f3a",
                "n": 1,
                "state": "done",
                "started_at": (NOW - timedelta(hours=3)).isoformat(),
                "ended_at": (NOW - timedelta(minutes=55)).isoformat(),
            }
        ],
        events=[
            {
                "id": 1,
                "attempt_id": "7f3a.1",
                "ts": NOW.isoformat(),
                "kind": "evidence",
                "payload": {"type": "tests-red-green", "ok": True},
            }
        ],
        prs=[{"pr": 1568, "ci_status": "pending", "ci_green": 2, "ci_total": 5}],
        questions=[],
        child_issues=[],
    )
    lines = [strip(line) for line in render_flow(doc, 120)]
    assert lines[0].endswith("ci_wait · 4 of 9 stages")
    assert lines[2] == " ├─ fix      ✓ done · 1 attempt"
    assert lines[3] == " │  └─ 7f3a.1   ✓ done · 2h05"
    assert lines[4] == " ├─ verify   ✓ done · red→green"
    assert lines[5] == " ├─ push     ✓ done · PR #1568"
    assert lines[6] == " ├─ ci       ● pending · 2/5 checks"
    assert lines[7] == " ├─ review   ○ waiting on ci"
    assert lines[8] == " └─ merge · smoke · close   ○ not reached"


def test_render_flow_parked_run_has_no_waiting_on_and_folds_every_unreached_stage():
    from fleet.cli.graph import render_flow

    doc = job(
        run={
            "id": "0c52",
            "repo": "cornerstone/corner",
            "issue": 1572,
            "workflow": "bugfix",
            "name": "x",
            "state": "parked",
        }
    )
    lines = [strip(line) for line in render_flow(doc, 120)]
    assert lines[2] == " ├─ fix      ✗ parked"
    assert not any("waiting on" in line for line in lines)
    assert lines[-1] == " └─ verify · push · ci · review · merge · smoke · close   ○ not reached"


def test_render_flow_done_run_is_nine_of_nine_with_no_folded_tail():
    from fleet.cli.graph import render_flow

    doc = job(
        run={
            "id": "9d1e",
            "repo": "cornerstone/corner",
            "issue": 1500,
            "workflow": "bugfix",
            "name": "x",
            "state": "done",
        },
        attempts=[
            {
                "id": "9d1e.1",
                "run_id": "9d1e",
                "n": 1,
                "state": "done",
                "started_at": (NOW - timedelta(hours=5)).isoformat(),
                "ended_at": (NOW - timedelta(hours=4)).isoformat(),
            }
        ],
        events=[
            {
                "id": 1,
                "attempt_id": "9d1e.1",
                "ts": NOW.isoformat(),
                "kind": "evidence",
                "payload": {"type": "tests-red-green", "ok": True},
            },
            {
                "id": 2,
                "attempt_id": "9d1e.1",
                "ts": NOW.isoformat(),
                "kind": "verdict",
                "payload": {"verdict": "approved"},
            },
            {"id": 3, "attempt_id": "9d1e.1", "ts": NOW.isoformat(), "kind": "merge", "payload": {}},
        ],
        prs=[{"pr": 1501, "ci_status": "success", "ci_green": 5, "ci_total": 5, "merged": True}],
        questions=[],
        child_issues=[],
    )
    lines = [strip(line) for line in render_flow(doc, 120)]
    assert lines[0].endswith("done · 9 of 9 stages")
    assert lines[6] == " ├─ ci       ✓ success · 5/5 checks"
    assert lines[7] == " ├─ review   ✓ approved"
    assert lines[-1] == " └─ close    ✓ closed"
    assert not any("not reached" in line for line in lines)


async def test_run_document_over_the_seeded_scene_resolves_ids_and_issues(store):
    await demo.seed(store)
    blocked = await store.run_document("#1209")
    assert blocked is not None
    assert blocked["run"]["issue"] == 1209 and blocked["run"]["state"] == "needs_answer"
    assert [a["n"] for a in blocked["attempts"]] == [1]
    assert blocked["questions"] and blocked["questions"][0]["attempt_id"] == blocked["attempts"][0]["id"]
    assert all(e["kind"] not in ("budget", "lease") for e in blocked["events"])
    by_id = await store.run_document(blocked["run"]["id"])
    assert by_id is not None and by_id["run"]["id"] == blocked["run"]["id"]
    by_repo = await store.run_document("cornerstone/corner#1209")
    assert by_repo is not None and by_repo["run"]["id"] == blocked["run"]["id"]
    assert await store.run_document("#999999") is None
    assert await store.run_document("zzzz") is None


async def test_pg_client_run_resolves_like_the_store_and_refuses_unknown_refs(store, pg_url):
    await demo.seed(store)
    from fleet.cli.client import FleetError, PgClient

    client = PgClient(pg_url)
    try:
        assert client.run("#1209")["run"]["issue"] == 1209
        with pytest.raises(FleetError):
            client.run("nope")
    finally:
        client.close()


def test_graph_with_a_job_opens_cosmo_on_that_jobs_flow(fake, monkeypatch):
    monkeypatch.setattr("fleet.cli.actions.sys", terminal_streams(True, True))
    fake.document = job()
    launched: list[list[str]] = []
    monkeypatch.setattr("fleet.cli.actions.find_cosmo", lambda: "/usr/local/bin/cosmo")
    monkeypatch.setattr("fleet.cli.actions.os.execv", lambda path, argv: launched.append(argv))
    result = CliRunner().invoke(cli, ["graph", "#1572"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert fake.calls == [("run", ("#1572",))]
    doc = json.loads(open(launched[0][2]).read())
    assert [n["id"] for n in doc["nodes"]][:3] == ["triage", "attempt 1", "attempt 2"]
    text = CliRunner().invoke(cli, ["graph", "0c52", "--tree", "--width", "100"], catch_exceptions=False)
    assert "attempt 2" in text.output and "Q6B3FE7" in text.output


def test_graph_without_a_job_lists_the_open_runs_to_pick_from(fake):
    fake.stats = {
        "active": [{"id": "0c52.2", "run_id": "0c52", "issue": 1572, "name": "security-gates", "state": "needs_answer"}]
    }
    result = CliRunner().invoke(cli, ["graph"], catch_exceptions=False)
    assert result.exit_code == 0
    assert "0c52" in result.output and "#1572" in result.output and "fleet graph <run|#issue>" in result.output
    assert fake.calls == []
