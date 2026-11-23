"""WP4: `fleet status` and the action verbs, driven through click's CliRunner.

`status --json` is a deploy gate (spec §11b), so its shape and its exit codes are
asserted here rather than eyeballed.  The action verbs are covered in the same
file because they are the same surface: one CLI process, one `--pg` client, one
event written with `by`.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC, datetime, timedelta

import pytest
from click.testing import CliRunner

from fleet.cli import cli, demo
from fleet.cli.actions import ResolveError, apply_caps, digest_text, resolve_attempt
from fleet.cli.client import HEARTBEAT_KEY, PgClient
from fleet.cli.render import vis
from fleet.cli.status import render_text, status_document
from fleet.model import EventKind


@pytest.fixture
async def seeded(store):
    await demo.seed(store)
    return store


@pytest.fixture
def runner():
    return CliRunner()


def invoke(runner: CliRunner, pg_url: str, *args: str):
    return runner.invoke(cli, ["--pg", pg_url, "--by", "operator", *args], catch_exceptions=False)


# ------------------------------------------------------------------- --json


async def test_status_json_shape_and_exit_code(seeded, pg_url, runner):
    result = invoke(runner, pg_url, "status", "--json")
    assert result.exit_code == 0
    document = json.loads(result.output)
    assert document["ok"] is True
    assert document["daemon"] == "up"
    assert isinstance(document["tick_age_s"], int)
    assert set(document["status"]) >= {"active", "counts", "events", "held", "parked", "questions", "tokens_per_min"}
    assert len(document["status"]["active"]) == 5


async def test_status_json_exits_non_zero_when_the_daemon_is_down(seeded, pg_url, runner, store):
    await store.kv_set(HEARTBEAT_KEY, {"ts": (datetime.now(UTC) - timedelta(hours=1)).isoformat()})
    result = invoke(runner, pg_url, "status", "--json")
    assert result.exit_code == 1
    document = json.loads(result.output)
    assert document["ok"] is False and document["daemon"] == "down"
    assert document["status"]["active"], "the ledger is still readable when the daemon is down"


async def test_status_json_exit_follows_the_tick_age(seeded, pg_url, runner, store):
    # The deploy smoke greps this exit code: a 5s-old tick is alive, a 61s-old one is dead.
    await store.kv_set(
        HEARTBEAT_KEY, {"ts": (datetime.now(UTC) - timedelta(seconds=5)).isoformat(), "node": "test-node"}
    )
    up = invoke(runner, pg_url, "status", "--json")
    assert up.exit_code == 0
    assert json.loads(up.output)["daemon"] == "up"

    await store.kv_set(
        HEARTBEAT_KEY, {"ts": (datetime.now(UTC) - timedelta(seconds=61)).isoformat(), "node": "test-node"}
    )
    down = invoke(runner, pg_url, "status", "--json")
    assert down.exit_code == 1
    assert json.loads(down.output)["daemon"] == "down"


async def test_status_json_flags_an_exhausted_budget(pg_url, runner, store, tmp_path, monkeypatch):
    """cornerstone/fleet#105: a fleet the budget gate is holding is not ok —
    the exhausted tier is in the JSON and a disabled alert channel is visible.
    (A fresh ledger, not the demo scene, so the spend is exactly ours.)"""
    import yaml as _yaml

    from fleet.config import Config
    from fleet.model import ModelRef, Tier

    await store.kv_set(HEARTBEAT_KEY, {"ts": datetime.now(UTC).isoformat(), "node": "test-node"})
    cfg = Config.model_validate(
        {
            "pg_url": "postgresql://unused",
            "node": {"name": "test-node", "disk_max": 0.8, "workdir": str(tmp_path), "keep_workspaces": 3},
            "budgets": {"day": {"ic_tokens": 1_000, "review_tokens": 0}},
        }
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(_yaml.safe_dump(cfg.model_dump(mode="json")), encoding="utf-8")
    monkeypatch.setenv("FLEET_CONFIG", str(config_file))

    await store.upsert_model(ModelRef(name="m-ic", endpoint="http://x/v1", tier=Tier.IC, ctx_tokens=262144))
    run = await store.create_run("cornerstone/corner", 991, "bugfix")
    att = await store.create_attempt(run.id, model_name="m-ic")
    await store.add_tokens(att.id, 5_000, 0, 0)

    result = invoke(runner, pg_url, "status", "--json")
    assert result.exit_code == 1
    document = json.loads(result.output)
    assert document["ok"] is False
    assert "budget" in document["reason"]
    ic = next(b for b in document["status"]["budget"] if b["tier"] == "ic")
    assert ic == {"tier": "ic", "spent": 5_000, "ceiling": 1_000, "exhausted": True}
    assert document["status"]["alerts"] == "disabled"

    human = invoke(runner, pg_url, "status")
    assert human.exit_code == 1
    assert "ic daily token budget exhausted (5,000 / 1,000)" in human.output
    assert "alerts: disabled" in human.output


def test_status_json_reports_an_unreachable_backend(runner):
    result = runner.invoke(
        cli, ["--pg", "postgresql://nobody@127.0.0.1:1/none", "status", "--json"], catch_exceptions=False
    )
    assert result.exit_code == 1
    document = json.loads(result.output)
    assert document["ok"] is False and document["error"]


# --------------------------------------------------------------------- text


async def test_status_text_is_row_mode_and_fits_the_width(seeded, pg_url, runner):
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    plain = [line for line in result.output.splitlines()]
    assert any("dead-package-report-button" in line for line in plain)
    assert any("●" in line for line in plain)  # running bullet
    assert any("↓" in line for line in plain)  # token column
    assert any("Q41" in line for line in plain)
    assert any("parked" in line for line in plain)


async def test_render_text_never_exceeds_the_width(seeded, pg_url):
    client = PgClient(pg_url)
    try:
        document = status_document(client)
    finally:
        client.close()
    for width in (100, 120, 214):
        for line in render_text(document["status"], document, width):
            assert vis(line) <= width, f"{width}: {line!r}"


async def test_status_names_the_unworked_backlog(seeded, pg_url, runner, store):
    """#235 — a trigger-labelled backlog with no open run says so in the first
    lines, not buried in the ledger."""
    await store.kv_set("tick-report", {"routed": 0, "runs_created": 0, "unworked": 55})
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    lines = [line for line in result.output.splitlines() if line.strip()]
    assert any("55 trigger-labelled open issues have no open run" in line for line in lines[:5]), lines[:5]


async def test_status_says_nothing_about_unworked_when_the_backlog_is_clear(seeded, pg_url, runner, store):
    await store.kv_set("tick-report", {"routed": 0, "runs_created": 0, "unworked": 0})
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    assert "no open run" not in result.output


async def test_status_prints_the_admission_stall(seeded, pg_url, runner, store):
    """#176 — a fleet that admits nothing for minutes says why, in the first lines."""
    await store.kv_set(
        "admission",
        {
            "ts": "2026-09-06T17:40:00+00:00",
            "withheld": 27,
            "reason": "disk 83% over limit 80%",
            "reasons": {"disk 83% over limit 80%": 27},
            "streak": 3,
        },
    )
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    lines = [line for line in result.output.splitlines() if line.strip()]
    assert any("nothing admitted: disk 83% over limit 80%" in line for line in lines[:5]), lines[:5]


async def test_status_says_nothing_about_admission_until_the_stall_outlives_two_ticks(seeded, pg_url, runner, store):
    await store.kv_set(
        "admission",
        {
            "ts": "2026-09-06T17:40:00+00:00",
            "withheld": 27,
            "reason": "disk 83% over limit 80%",
            "reasons": {"disk 83% over limit 80%": 27},
            "streak": 2,
        },
    )
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    assert "nothing admitted" not in result.output


# ------------------------------------------------------------------ actions


async def test_answer_command_closes_the_question(seeded, pg_url, runner, store):
    result = invoke(runner, pg_url, "answer", "Q41", "drawer")
    assert result.exit_code == 0 and "answered" in result.output
    assert {q.qid for q in await store.list_open_questions()} == {"q40"}
    answers = [e for e in await store.list_events(kind="answer") if e.payload["qid"] == "q41"]
    assert answers[0].payload["by"] == "operator"


async def test_eject_command_takes_a_run_id(seeded, pg_url, runner, store):
    run_id = (await store.list_runs())[0].id
    attempt = await store.latest_attempt(run_id)
    result = invoke(runner, pg_url, "eject", run_id, "wrong issue")
    assert result.exit_code == 0 and "ejected" in result.output
    assert (await store.get_attempt(attempt.id)).state == "declined"


async def test_pause_run_and_pause_all(seeded, pg_url, runner, store):
    running = (await store.list_attempts(["running"]))[0]
    assert invoke(runner, pg_url, "pause", running.run_id).exit_code == 0
    assert (await store.get_policy(running.id)).paused is True
    assert invoke(runner, pg_url, "resume", running.run_id).exit_code == 0
    assert (await store.get_policy(running.id)).paused is False

    assert invoke(runner, pg_url, "pause", "--all").exit_code == 0
    assert await store.kv_get("paused") is True
    assert invoke(runner, pg_url, "resume", "--all").exit_code == 0
    assert await store.kv_get("paused") is False


async def test_pause_without_a_target_is_a_usage_error(seeded, pg_url, runner):
    result = runner.invoke(cli, ["--pg", pg_url, "pause"])
    assert result.exit_code == 2 and "RUN or --all" in result.output


async def test_pause_all_drain_sets_both_switches(seeded, pg_url, runner, store):
    result = invoke(runner, pg_url, "pause", "--all", "--drain")
    assert result.exit_code == 0 and "draining" in result.output
    assert await store.kv_get("paused") is True
    assert await store.kv_get("draining") is True
    assert invoke(runner, pg_url, "resume", "--all").exit_code == 0
    assert await store.kv_get("paused") is False
    assert await store.kv_get("draining") is False


async def test_pause_all_without_drain_keeps_the_drain_switch_off(seeded, pg_url, runner, store):
    assert invoke(runner, pg_url, "pause", "--all").exit_code == 0
    assert await store.kv_get("paused") is True
    assert await store.kv_get("draining") is False
    assert invoke(runner, pg_url, "resume", "--all").exit_code == 0


async def test_pause_drain_without_all_is_a_usage_error(seeded, pg_url, runner, store):
    result = runner.invoke(cli, ["--pg", pg_url, "pause", "no-such-run", "--drain"])
    assert result.exit_code == 2 and "--drain is only valid with --all" in result.output


async def test_status_shows_the_running_version_line(seeded, pg_url, runner, store, tmp_path, monkeypatch):
    # #138: "is the fix I merged actually running?" must be answerable from `fleet status`.
    sha = "9b38c05" * 6
    monkeypatch.setenv("FLEET_CHECKOUT", str(tmp_path))
    (tmp_path / ".last-good-sha").write_text(sha)
    result = invoke(runner, pg_url, "status")
    assert result.exit_code == 0
    assert sha[:7] in result.output
    assert "last-good" in result.output


async def test_status_header_shows_draining_alongside_paused(seeded, pg_url, runner, store):
    await store.kv_set("paused", True)
    await store.kv_set("draining", True)
    result = invoke(runner, pg_url, "status", "--width", "214")
    assert result.exit_code == 0
    ansi = re.compile(r"\x1b\[[0-9;]*m")
    plain = [ansi.sub("", line) for line in result.output.splitlines()]
    header = next(line for line in plain if "fleet" in line)
    assert "PAUSED · DRAINING" in header


async def test_status_header_shows_draining_when_not_paused(seeded, pg_url, runner, store):
    await store.kv_set("draining", True)
    result = invoke(runner, pg_url, "status", "--width", "214")
    assert result.exit_code == 0
    ansi = re.compile(r"\x1b\[[0-9;]*m")
    plain = [ansi.sub("", line) for line in result.output.splitlines()]
    header = next(line for line in plain if "fleet" in line)
    assert "DRAINING" in header and "PAUSED" not in header


async def test_status_surfaces_blank_provenance_evidence(seeded, pg_url, runner, store):
    """#243: blank-provenance evidence must be countable and visible, not a mystery hold."""
    attempt = (await store.list_attempts(["running"]))[0]
    blank = {"clean": True, "base_sha": "", "head_sha": "", "tree_sha": "", "environment": "0" * 64}
    await store.add_event(
        attempt.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": True, "provenance": blank}
    )
    with PgClient(pg_url) as client:
        assert client.status()["evidence_unbound_24h"] >= 1
    # A bound record must not be counted.
    real = {
        "clean": True,
        "base_sha": "a" * 40,
        "head_sha": "b" * 40,
        "tree_sha": "c" * 40,
        "environment": "d" * 40,
    }
    await store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "build-log", "ok": True, "provenance": real})
    with PgClient(pg_url) as client:
        assert client.status()["evidence_unbound_24h"] == 1
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    assert "blank provenance" in result.output


async def test_status_names_artifacts_that_passed_with_gate_warnings(seeded, pg_url, runner, store):
    """#304: a gate that ran but could not check is amber on the status screen, not a bool in a payload."""
    attempt = (await store.list_attempts(["running"]))[0]
    await store.add_event(
        attempt.id,
        EventKind.ARTIFACT,
        {
            "path": "/a",
            "delivered": True,
            "gates": [
                {"name": "schema", "ok": True, "detail": "1 facts", "warned": False},
                {"name": "evidence-in-text", "ok": True, "detail": "no pages/ text layer", "warned": True},
            ],
        },
    )
    with PgClient(pg_url) as client:
        assert [r["gates"] for r in client.status()["gate_warnings"]] == [["evidence-in-text"]]
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    assert "could not do its whole job" in result.output
    assert "evidence-in-text" in result.output


async def test_caps_command_shows_then_edits(seeded, pg_url, runner, store):
    running = (await store.list_attempts(["running"]))[0]
    shown = invoke(runner, pg_url, "caps", running.run_id)
    assert "git.push" in shown.output
    edited = invoke(runner, pg_url, "caps", running.run_id, "-git.push", "+build.run")
    assert edited.exit_code == 0
    tools = (await store.get_policy(running.id)).tools
    assert "git.push" not in tools and "build.run" in tools


async def test_caps_rejects_an_unknown_tool(seeded, pg_url, runner, store):
    running = (await store.list_attempts(["running"]))[0]
    with pytest.raises(ResolveError):
        invoke(runner, pg_url, "caps", running.run_id, "+rm.-rf")


def test_apply_caps_semantics():
    assert apply_caps(["git.diff"], ["+tests.run"]) == ["git.diff", "tests.run"]
    assert apply_caps(["git.diff", "tests.run"], ["-git.diff"]) == ["tests.run"]
    # An empty allowlist means "allow all", so the first removal starts from everything.
    assert "git.push" in apply_caps([], ["-ask"])
    assert "ask" not in apply_caps([], ["-ask"])


async def test_route_command_flips_the_owner(seeded, pg_url, runner, store):
    result = invoke(runner, pg_url, "route", "1420", "--repo", demo.REPO, "--to", "human")
    assert result.exit_code == 0
    route = await store.get_route(demo.REPO, 1420)
    assert route.owner == "human" and route.decided_by == "human:operator"


async def test_held_command_lists_holds_and_parked(seeded, pg_url, runner):
    result = invoke(runner, pg_url, "held")
    assert result.exit_code == 0
    assert "review:held" in result.output and "parked" in result.output
    payload = json.loads(invoke(runner, pg_url, "held", "--json").output)
    # #140: the machine contract separates what needs a human from what is history.
    # The scene's held verdict sits on the run's latest attempt; its advisory and
    # every superseded park do not.
    assert [h["verdict"] for h in payload["needs_human"]["held"]] == ["held"]
    assert [h["verdict"] for h in payload["recent_outcomes"]["held"]] == ["advisory"]
    assert len(payload["needs_human"]["parked"]) == 0  # held is counted once, under held
    assert len(payload["recent_outcomes"]["parked"]) == 1


async def test_held_json_exposes_the_priority_the_panel_renders(seeded, pg_url, runner):
    """#141: `fleet held --json` carries the same priority the panel sorts by."""
    payload = json.loads(invoke(runner, pg_url, "held", "--json").output)
    payload = {kind: [*payload["needs_human"][kind], *payload["recent_outcomes"][kind]]
               for kind in ("held", "parked")}
    assert payload["held"] and payload["parked"]
    for row in [*payload["held"], *payload["parked"]]:
        assert isinstance(row["priority"], int) and 0 <= row["priority"] <= 11
        assert row["tier"] in ("blocking", "landable", "informational")
    for group in (payload["held"], payload["parked"]):
        assert [r["priority"] for r in group] == sorted((r["priority"] for r in group), reverse=True)


async def test_held_flags_a_park_whose_label_could_not_land(seeded, pg_url, runner, store):
    """#106: a park whose Gitea label did not land (labelled=false) must say so in
    `fleet held` — otherwise the issue sits with no label and no human signal."""
    from fleet.model import FailureClass, State
    from fleet.reconcile import HELD_LABEL, PARKED_EVENT

    run = await store.create_run(demo.REPO, 1500, "bugfix", title="Park without a label")
    attempt = await store.create_attempt(
        run.id, 1, branch="fix/issue-1500-park-without-a-label", harness="dsh", node="fleet-1"
    )
    await store.update_attempt_state(
        attempt.id, State.PARKED, failure_class=FailureClass.TASK, reason="smoke failed: nothing to smoke"
    )
    await store.add_event(
        attempt.id,
        PARKED_EVENT,
        {
            "attempt": attempt.id,
            "run": run.id,
            "repo": demo.REPO,
            "issue": 1500,
            "reason": "smoke failed: nothing to smoke",
            "failure_class": "task",
            "label": HELD_LABEL,
            "labelled": False,
        },
    )

    result = invoke(runner, pg_url, "held")
    assert result.exit_code == 0
    assert "labelled=false" in result.output

    payload = json.loads(invoke(runner, pg_url, "held", "--json").output)
    mine = [p for p in payload["needs_human"]["parked"] if p["attempt"] == attempt.id]
    assert len(mine) == 1
    assert mine[0]["labelled"] is False and mine[0]["label"] == HELD_LABEL
    # The demo's parked attempt has no `parked` event: it must not be flagged.
    others = [p for p in payload["recent_outcomes"]["parked"] if p["attempt"] != attempt.id]
    assert others and all(p.get("labelled") is None for p in others)


async def test_digest_reads_from_the_same_status_data(seeded, pg_url, runner):
    result = invoke(runner, pg_url, "digest")
    assert result.exit_code == 0
    assert "fleet digest" in result.output
    assert "needs a human" in result.output
    assert "Q41" in result.output


def test_digest_text_of_an_empty_fleet():
    lines = digest_text({})
    assert any("nothing needs a human" in line for line in lines)


async def test_resolve_attempt_accepts_id_run_and_name(seeded, pg_url, store):
    client = PgClient(pg_url)
    try:
        running = (await store.list_attempts(["running"]))[0]
        run = await store.get_run(running.run_id)
        assert resolve_attempt(client, running.id) == running.id
        assert resolve_attempt(client, running.run_id) == running.id
        assert resolve_attempt(client, run.name) == running.id
        with pytest.raises(ResolveError):
            resolve_attempt(client, "nosuchrun")
    finally:
        client.close()


# --------------------------------------------------------------------- demo


async def test_demo_check_command(store, pg_url, runner):
    # `demo` and `db migrate` own an event loop of their own, so they are invoked
    # off the test's loop exactly as a shell would run them.
    assert (await asyncio.to_thread(invoke, runner, pg_url, "demo", "--check")).exit_code == 1
    assert (await asyncio.to_thread(invoke, runner, pg_url, "demo", "--seed")).exit_code == 0
    assert (await asyncio.to_thread(invoke, runner, pg_url, "demo", "--check")).exit_code == 0


def test_demo_without_a_flag_is_a_usage_error(pg_url, runner):
    result = runner.invoke(cli, ["--pg", pg_url, "demo"])
    assert result.exit_code == 2 and "--seed or --check" in result.output


def test_db_migrate_is_idempotent(pg_url, runner):
    assert invoke(runner, pg_url, "db", "migrate").exit_code == 0
    assert invoke(runner, pg_url, "db", "migrate").exit_code == 0


def test_commands_needing_a_database_say_so(runner, monkeypatch):
    monkeypatch.delenv("FLEET_PG_URL", raising=False)
    result = runner.invoke(cli, ["demo", "--check"])
    assert result.exit_code == 2 and "needs a database" in result.output


# ------------------------------------------------------- waiting-on-you first


async def test_status_leads_with_what_is_waiting_on_a_human(seeded, pg_url, runner):
    """`fleet status` is read as scrollback: the ask has to be in the first line."""
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    lines = [line for line in result.output.splitlines() if line.strip()]
    assert "blocked" in lines[0], lines[:3]
    assert "\x1b[" in lines[0] and "31m" in lines[0], "the banner is red"
    # …and it is above the pods rows, not buried under them.
    pods_at = next(i for i, line in enumerate(lines) if "dead-package-report-button" in line)
    assert lines.index(lines[0]) < pods_at


async def test_status_says_nothing_when_nothing_is_waiting(seeded, pg_url, store, runner):
    for question in await store.list_open_questions():
        await store.answer_question(question.qid, "ok", by="test")
    result = invoke(runner, pg_url, "status", "--width", "120")
    assert result.exit_code == 0
    first = next(line for line in result.output.splitlines() if line.strip())
    assert "question" not in first


def test_questions_prints_every_option_whole_and_answer_takes_a_number(seeded, pg_url, runner):
    """cornerstone/fleet#187 — the pane clips; the command does not, and the
    answer is a keypress-sized number that lands as the sentence the pod offered."""
    # The bare command is pods with their questions nested, no options.
    listed = invoke(runner, pg_url, "q", "--width", "100")
    assert listed.exit_code == 0, listed.output
    assert "#1209" in listed.output and "ttl" in listed.output
    assert "1)" not in listed.output
    assert "fleet q QID" in listed.output and "answers" in listed.output

    # One qid (any case) is that question whole; `--all` is every one whole.
    with PgClient(pg_url) as client:
        first = client.questions()[0]["qid"]
    one = invoke(runner, pg_url, "q", first.upper(), "--width", "100")
    assert one.exit_code == 0, one.output
    assert "1)" in one.output and "2)" in one.output
    assert "fleet q" in one.output
    everything = invoke(runner, pg_url, "questions", "--all", "--width", "100")
    assert everything.output.count("fleet q") >= 2
    missing = invoke(runner, pg_url, "q", "qnope")
    assert missing.exit_code != 0 and "no open question QNOPE" in missing.output

    with PgClient(pg_url) as client:
        questions = client.questions()
    qid = questions[0]["qid"]
    options = questions[0]["options"]
    answered = invoke(runner, pg_url, "q", qid.upper(), "2")
    assert answered.exit_code == 0, answered.output
    assert options[1] in answered.output

    # A number that is not an option is refused, not sent as the text "9".
    other = questions[1]["qid"]
    refused = invoke(runner, pg_url, "answer", other, "9")
    assert refused.exit_code != 0
    assert "option" in refused.output

    # Free text still goes through as written.
    freetext = invoke(runner, pg_url, "answer", other, "neither", "—", "ask", "the customer")
    assert freetext.exit_code == 0, freetext.output
    assert "neither — ask the customer" in freetext.output
