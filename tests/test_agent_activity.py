"""Selected-run telemetry uses real session files, not guessed worker counts."""
import json

from fleet.agent_activity import read_agents
from fleet.cli.client import PgClient
from fleet.model import EventKind


def _log(home, name, depth, title):
    path = home / "sessions" / name / "session.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [{"type": "session", "id": name, "delegationDepth": depth},
            {"type": "session/title", "data": {"title": title}},
            {"type": "tool/call", "data": {"name": "tests.run"}}]
    path.write_text("\n".join(json.dumps(row) for row in rows))
    return path


def test_sessions_keep_depth_and_titles_and_refresh_when_log_grows(tmp_path):
    workspace = tmp_path / "abc.1"
    home = tmp_path / "abc.1.dsh"
    _log(home, "root", 0, "Conductor")
    child = _log(home, "child", 1, "Check regression")
    _log(tmp_path / "other.1.dsh", "unrelated", 1, "Other run")
    events = [{"payload": {"stage": "workspace", "path": str(workspace)}}]
    result = read_agents(events)
    assert result["available"] and not result["incomplete"]
    assert {row["id"] for row in result["sessions"]} == {"root", "child"}
    selected = next(row for row in result["sessions"] if row["depth"] == 1)
    assert selected["title"] == "Check regression"
    assert selected["activity"] == "Called tests.run"
    with child.open("a") as stream:
        stream.write('\n{"type":"turn/end","data":{}}')
    updated = read_agents(events)
    assert next(row for row in updated["sessions"] if row["depth"] == 1)["activity"] == "Turn finished"


def test_missing_logs_are_unavailable_not_zero_subagents(tmp_path):
    assert read_agents([]) == {"available": False, "sessions": [], "incomplete": False}
    assert not read_agents([{"payload": {"stage": "workspace", "path": str(tmp_path / "gone")}}])["available"]


async def test_pg_attempt_detail_includes_selected_session_telemetry(store, pg_url, tmp_path):
    run = await store.create_run(repo="cornerstone/corner", issue=123, workflow="bugfix")
    attempt = await store.create_attempt(run.id)
    workspace = tmp_path / attempt.id
    _log(tmp_path / (attempt.id + ".dsh"), "child", 1, "Investigate")
    await store.add_event(attempt.id, EventKind.ATTEMPT_START,
                      {"stage": "workspace", "path": str(workspace)})
    client = PgClient(pg_url)
    try:
        doc = client.attempt(attempt.id)
    finally:
        client.close()
    assert doc["agents"]["sessions"][0]["title"] == "Investigate"
