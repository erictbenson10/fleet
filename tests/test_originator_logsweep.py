"""`logsweep` (AUTOMATIONS.md §5.2): clustering, the rubric, correlation, masking.

Every fixture line below is a **real corn3r-ingest line** pulled from prod Loki on
2026-09-04, with the user identifiers replaced by fixed dummies. Testing the
normaliser against invented log lines would test the normaliser against my own
imagination; these are the shapes it actually has to survive.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta

import pytest

from fleet import config as fleet_config
from fleet.config import AutomationConfig
from fleet.gitea import FakeGitea
from fleet.loki import FakeLoki, LokiUnreachable
from fleet.originators.base import OriginateContext
from fleet.originators.logsweep import (
    DEFAULTS,
    Cluster,
    LogSweep,
    above_noise_floor,
    cluster,
    mask,
    normalise,
    parse_entry,
    priority,
    read_known_issues,
)

NOW = datetime(2026, 9, 5, 6, 0, tzinfo=UTC)
CLIENT = "corner-client.service"
MCP = "corner-mcp.service"
DAGSTER = "dagster-daemon.service"
DAGSTER_INGEST = "dagster-code-ingest.service"

USER_SHA = "df3d3aafe963b96b345677141fb6f36cb6ed4a43f5fded81613b5c14dc296e22"

# --- real prod shapes -------------------------------------------------------


def client_5xx(request_id: str, user: str = USER_SHA) -> str:
    """corner-client's unhandled-error line (the `g.mail_address` bug, 2026-09-04)."""
    return (
        '{"ts":"2026-09-04T20:55:27.572Z","level":"error","component":"client","tag":"request",'
        '"msg":"Unhandled error in GET /api/me/campaigns/[id]/reach: error: column g.mail_address does not exist",'
        f'"request_id":"{request_id}","route":"/api/me/campaigns/[id]/reach","method":"GET","feature":"campaigns",'
        f'"user_id":"{user}","username":"customer","status":500,"duration_ms":20}}'
    )


def client_health() -> str:
    return (
        '{"ts":"2026-09-05T05:37:04.727Z","level":"info","component":"client","tag":"request",'
        '"msg":"GET /api/mcp/health 500","request_id":"f0af5c4da928","route":"/api/mcp/health","method":"GET",'
        '"feature":"chat","user_id":null,"username":null,"status":500,"duration_ms":12}'
    )


def mcp_traceback(request_id: str, line_no: int = 2211) -> str:
    """corner-mcp ships its traceback inside the JSON `exc` field."""
    exc = (
        "Traceback (most recent call last):\\n"
        f'  File \\"/opt/corner/mcp/llm/agent.py\\", line {line_no}, in run_agent\\n'
        "    return await _run_agent_loop(state, request, thread_id, mode)\\n"
        '  File \\"/opt/corner/mcp/llm/json_llm.py\\", line 318, in complete_text\\n'
        "    resp = await client.chat.completions.create(\\n"
        "openai.RateLimitError: Error code: 429"
    )
    return (
        '{"ts": "2026-09-03T21:18:47.115+00:00", "level": "error", "component": "mcp", "logger": "llm.agent", '
        f'"msg": "[{request_id}] Exception in run_agent", "exc": "{exc}"}}'
    )


DAGSTER_EXC = (
    "grpc._channel._InactiveRpcError: <_InactiveRpcError of RPC that terminated with: "
    "failed to connect to all addresses; last error: UNKNOWN: ipv4:127.0.0.1:4266"
)


# --- helpers ----------------------------------------------------------------


def make_ctx(
    loki: FakeLoki,
    *,
    gitea: FakeGitea | None = None,
    params: dict | None = None,
    repo: str = "cornerstone/corner",
) -> OriginateContext:
    automation = AutomationConfig(
        name="logsweep",
        originator="logsweep",
        repo=repo,
        cron="15 */2 * * *",
        params=params or {},
    )
    return OriginateContext(
        automation=automation,
        cfg=fleet_config.Config(),
        store=None,  # logsweep never touches the store; the loop owns the ledger
        gitea=gitea if gitea is not None else FakeGitea(),
        now=NOW,
        since=NOW - timedelta(hours=2),
        log=logging.getLogger("test.logsweep"),
    )


def seed(loki: FakeLoki, line: str, *, unit: str, minutes_ago: float = 5) -> None:
    loki.seed(NOW - timedelta(minutes=minutes_ago), line, unit=unit, host="corn3r-ingest")


def samples_from(loki: FakeLoki) -> list:
    return [s for s in (parse_entry(e, health_routes=DEFAULTS["health_routes"]) for e in loki.entries) if s is not None]


# --- normalising & clustering ----------------------------------------------


def test_two_lines_differing_only_in_ids_cluster_together():
    """The whole point: request_id and user_id must not fork a cluster."""
    loki = FakeLoki()
    seed(loki, client_5xx("bb4866738c7c"), unit=CLIENT)
    seed(loki, client_5xx("1c9ffe691e8f", user="a" * 64), unit=CLIENT)
    seed(loki, client_5xx("9c8ed30b9d84"), unit=CLIENT)

    clusters = cluster(samples_from(loki), sample_lines=5)

    assert len(clusters) == 1
    assert clusters[0].count == 3
    assert clusters[0].is_5xx
    assert clusters[0].routes["/api/me/campaigns/[id]/reach"] == 3


def test_traceback_clusters_by_exception_type_and_last_frame():
    """Same exception, same last frame, different line numbers -> one cluster."""
    loki = FakeLoki()
    seed(loki, mcp_traceback("8070f187"), unit=MCP)
    seed(loki, mcp_traceback("43b70ace", line_no=2240), unit=MCP)

    clusters = cluster(samples_from(loki), sample_lines=5)

    assert len(clusters) == 1
    only = clusters[0]
    assert only.count == 2
    assert only.is_traceback
    assert only.exc_type == "openai.RateLimitError"
    assert only.key.endswith("json_llm.py:complete_text")
    assert "agent.py:run_agent" in only.frames


def test_different_last_frame_is_a_different_cluster():
    loki = FakeLoki()
    seed(loki, mcp_traceback("8070f187"), unit=MCP)
    other = mcp_traceback("43b70ace").replace("json_llm.py", "http_llm.py")
    seed(loki, other, unit=MCP)

    assert len(cluster(samples_from(loki), sample_lines=5)) == 2


def test_normalise_strips_ansi_timestamps_and_long_numbers():
    raw = "\x1b[32m2026-09-04 22:24:34 -0700\x1b[0m - dagster - ipv4:127.0.0.1:4266 took 12.5ms"
    out = normalise(raw)
    assert "\x1b" not in out
    assert "<ts>" in out
    assert "4266" not in out
    assert "12.5" not in out
    assert "<ip>" in out
    # three digits and under survive: they are usually status codes
    assert normalise("returned 502 after 3 tries") == "returned 502 after 3 tries"


def test_health_routes_are_never_swept():
    loki = FakeLoki()
    seed(loki, client_health(), unit=CLIENT)
    seed(loki, client_health(), unit=CLIENT)
    assert samples_from(loki) == []


def test_traceback_scaffolding_lines_are_dropped():
    """journald ships these on their own; a cluster of them says nothing."""
    loki = FakeLoki()
    seed(loki, "Traceback (most recent call last):", unit=DAGSTER)
    seed(loki, "The above exception was caused by the following exception:", unit=DAGSTER)
    assert samples_from(loki) == []


@pytest.mark.parametrize(
    "line",
    [
        '  File "/opt/corner/.venv/lib/python3.11/site-packages/dagster/_grpc/client.py", '
        "line 188, in _raise_grpc_exception",
        "    raise DagsterUserCodeUnreachableError(",
        "    raise _InactiveRpcError(state)  # pytype: disable=not-instantiable",
        "    self._raise_grpc_exception(",
        "    self._raise_grpc_exception(state)",
        "\tcls.report_exception(state)",
    ],
)
def test_standalone_python_traceback_source_does_not_file_a_bug(line):
    """The four occurrences on Sep 13 must not yield five separate bug jobs."""
    loki = FakeLoki()
    for _ in range(4):
        seed(loki, line, unit=DAGSTER)
    assert samples_from(loki) == []


@pytest.mark.parametrize(
    "line",
    [
        DAGSTER_EXC,
        "dagster._core.errors.DagsterUserCodeUnreachableError: connection refused",
        '\tdetails = "failed to connect to all addresses; error: Connection refused (111)"',
        "    raise the alarm: error rate increased",
        "    self.request() failed: connection error",
        "self.report_exception(state)",
        '  File "bad.py", line 1, in f\nValueError: actionable failure',
    ],
)
def test_traceback_scaffolding_filter_preserves_actionable_error_lines(line):
    loki = FakeLoki()
    seed(loki, line, unit=DAGSTER)
    assert len(samples_from(loki)) == 1


# --- dagster run failures (corner #2359-#2363) -----------------------------
#
# The five real line shapes from the 2026-09-15 find-buyers incident, one per
# filed issue, masked exactly as the issue bodies carry them: one Dagster run
# failure, emitted as differently-shaped lines by the daemon (JSON with a
# structured `dagster_event` payload), the sensor (plain JSON with `job` and
# `error` fields) and journald (the `<ts> - dagster - ERROR -` prefix).


def dagster_pipeline_failure(run_id: str = "38404b9a-b913-4eda-b509-0d950889abad") -> str:
    """#2359 — the JSON PIPELINE_FAILURE with its structured `dagster_event` payload."""
    return json.dumps(
        {
            "ts": "2026-09-16T03:11:27.767+00:00",
            "level": "error",
            "component": "ingest",
            "logger": "dagster",
            "msg": (
                f"campaign_candidate_checks_job - {run_id} - 3436639 - RUN_FAILURE - "
                "Execution of run for \"campaign_candidate_checks_job\" failed. "
                "Steps failed: ['campaign_candidate_checks']."
            ),
            "dagster_event": [
                "PIPELINE_FAILURE",
                "campaign_candidate_checks_job",
                None,
                None,
                None,
                {},
                [
                    None,
                    "RunFailureReason.STEP_FAILURE",
                    [
                        "STEP_FAILURE",
                        "campaign_candidate_checks_job",
                        [["campaign_candidate_checks", None], "campaign_candidate_checks"],
                        ["campaign_candidate_checks", None],
                        "COMPUTE",
                        {
                            "run_id": run_id,
                            "job_name": "campaign_candidate_checks_job",
                            "step_key": "campaign_candidate_checks",
                            "op_name": "campaign_candidate_checks",
                            "resource_name": "None",
                            "resource_fn_name": "None",
                        },
                        [
                            [
                                "Exceeded max_retries of 1\n",
                                [
                                    "  File \"/opt/corner/.venv/lib/python3.11/site-packages/"
                                    "dagster/_core/execution/plan/execute_plan.py\", "
                                    "line 247, in dagster_event_to_status"
                                ],
                            ]
                        ],
                    ],
                ],
            ],
        }
    )


def dagster_step_failure_traceback(run_id: str = "38404b9a-b913-4eda-b509-0d950889abad") -> str:
    """#2360 — the JSON STEP_FAILURE whose traceback sits inside `msg` (no payload)."""
    return json.dumps(
        {
            "ts": "2026-09-16T03:11:27.153+00:00",
            "level": "error",
            "component": "ingest",
            "logger": "dagster",
            "msg": (
                f"campaign_candidate_checks_job - {run_id} - 3438049 - campaign_candidate_checks - "
                "STEP_FAILURE - Execution of step \"campaign_candidate_checks\" failed.\n\n"
                "Exceeded max_retries of 1:\n\n"
                'psycopg2.errors.InvalidTextRepresentation: invalid input syntax for type uuid: ""\n'
                "LINE 13:        AND ('' = '' OR c.campaign_id = ''::uuid)\n"
                "                                                ^\n\n\nStack Trace:\n"
                "  File \"/opt/corner/.venv/lib/python3.11/site-packages/"
                "dagster/_core/execution/plan/utils.py\", line 57, in op_execution_error_boundary\n"
                "    yield\n"
                "  File \"/opt/corner/ingest/ingest/assets/campaign_candidate_checks.py\", "
                "line 283, in campaign_candidate_checks\n"
                "    rows = fetch_unchecked(conn, config.campaign_id, config.limit)"
            ),
        }
    )


def dagster_sensor_run_failed(run_id: str = "38404b9a-b913-4eda-b509-0d950889abad") -> str:
    """#2361 — the sensor's `{"msg": "dagster run failed", "job": …, "error": …}` line."""
    return json.dumps(
        {
            "ts": "2026-09-16T03:12:13.092+00:00",
            "level": "error",
            "component": "ingest",
            "logger": "ingest.sensors",
            "msg": "dagster run failed",
            "job": "campaign_candidate_checks_job",
            "run_id": run_id,
            "error": (
                "Execution of run for \"campaign_candidate_checks_job\" failed. "
                "Steps failed: ['campaign_candidate_checks']."
            ),
        }
    )


def dagster_plain_run_failure(run_id: str = "38404b9a-b913-4eda-b509-0d950889abad") -> str:
    """#2362 — journald's `<ts> - dagster - ERROR -` copy of the RUN_FAILURE line."""
    return (
        "2026-09-15 20:11:27 -0700 - dagster - ERROR - campaign_candidate_checks_job - "
        f"{run_id} - 3436639 - RUN_FAILURE - Execution of run for "
        "\"campaign_candidate_checks_job\" failed. Steps failed: ['campaign_candidate_checks']."
    )


def dagster_plain_step_failure(run_id: str = "38404b9a-b913-4eda-b509-0d950889abad") -> str:
    """#2363 — journald's `<ts> - dagster - ERROR -` copy of the STEP_FAILURE line."""
    return (
        "2026-09-15 20:11:27 -0700 - dagster - ERROR - campaign_candidate_checks_job - "
        f"{run_id} - 3438049 - campaign_candidate_checks - STEP_FAILURE - Execution of step "
        "\"campaign_candidate_checks\" failed."
    )


def test_five_real_dagster_line_shapes_cluster_to_one_issue():
    """corner #2359-#2363: one run failure used to file five issues, one per message shape."""
    loki = FakeLoki()
    for line in (
        dagster_pipeline_failure(),
        dagster_step_failure_traceback(),
        dagster_sensor_run_failed(),
        dagster_plain_run_failure(),
        dagster_plain_step_failure(),
    ):
        seed(loki, line, unit=DAGSTER_INGEST)

    clusters = cluster(samples_from(loki), sample_lines=5)

    assert len(clusters) == 1
    (only,) = clusters
    assert only.unit == DAGSTER_INGEST
    assert only.count == 5
    assert only.key == "dagster-code-ingest.service|dagster|campaign_candidate_checks_job|campaign_candidate_checks"
    assert only.area_label == "area:pipeline"


@pytest.mark.asyncio
async def test_five_real_dagster_line_shapes_file_exactly_one_proposal():
    loki = FakeLoki()
    for line in (
        dagster_pipeline_failure(),
        dagster_step_failure_traceback(),
        dagster_sensor_run_failed(),
        dagster_plain_run_failure(),
        dagster_plain_step_failure(),
    ):
        seed(loki, line, unit=DAGSTER_INGEST)

    proposals = await LogSweep(loki=loki).produce(make_ctx(loki))

    assert len(proposals) == 1
    (proposal,) = proposals
    # The one issue carries every shape in its sample lines — that is what a
    # fixer needs to see.
    assert "RUN_FAILURE" in proposal.body
    assert "STEP_FAILURE" in proposal.body
    assert "dagster run failed" in proposal.body
    assert "area:pipeline" in proposal.labels


def test_dagster_run_failure_folds_into_a_step_cluster_from_the_same_window():
    """A RUN_FAILURE whose steps are covered by a STEP_FAILURE sample joins it."""
    loki = FakeLoki()
    seed(loki, dagster_plain_run_failure(), unit=DAGSTER_INGEST)
    seed(loki, dagster_plain_step_failure(), unit=DAGSTER_INGEST)

    (only,) = cluster(samples_from(loki), sample_lines=5)
    assert only.key == "dagster-code-ingest.service|dagster|campaign_candidate_checks_job|campaign_candidate_checks"
    assert only.count == 2


def test_dagster_run_failures_with_no_step_failure_line_are_still_one_issue():
    """Only run-level shapes in the window: one cluster, keyed on the failed step."""
    loki = FakeLoki()
    seed(loki, dagster_pipeline_failure(), unit=DAGSTER_INGEST)
    seed(loki, dagster_plain_run_failure(), unit=DAGSTER_INGEST)
    seed(loki, dagster_sensor_run_failed(), unit=DAGSTER_INGEST)

    (only,) = cluster(samples_from(loki), sample_lines=5)
    assert only.count == 3
    assert only.key == "dagster-code-ingest.service|dagster|campaign_candidate_checks_job|campaign_candidate_checks"


def test_two_differing_dagster_jobs_are_two_clusters():
    loki = FakeLoki()
    seed(loki, dagster_plain_run_failure(), unit=DAGSTER_INGEST)
    other_job = dagster_plain_run_failure().replace("campaign_candidate_checks_job", "other_ingest_job")
    other_job = other_job.replace("campaign_candidate_checks", "other_checks")
    seed(loki, other_job, unit=DAGSTER_INGEST)

    assert len(cluster(samples_from(loki), sample_lines=5)) == 2


def test_dagster_failure_on_a_non_dagster_unit_keeps_its_ordinary_key():
    """The journald shape only re-keys dagster.* units; everything else is untouched."""
    loki = FakeLoki()
    seed(loki, dagster_plain_run_failure(), unit=CLIENT)

    (sample,) = samples_from(loki)
    assert sample.dagster_job is None
    assert sample.key.startswith(f"{CLIENT}|raw|<ts> - dagster - ERROR")


def test_non_ingest_json_lines_keep_their_field_keys():
    """`component=ingest` is the gate; a client line mentioning a job keeps its old key."""
    loki = FakeLoki()
    line = json.dumps(
        {
            "ts": "2026-09-16T03:12:13.092+00:00",
            "level": "error",
            "component": "client",
            "msg": "job - 38404b9a-b913-4eda-b509-0d950889abad - 1 - RUN_FAILURE - Execution of run failed",
            "status": 500,
            "route": "/api/jobs",
        }
    )
    seed(loki, line, unit=CLIENT)

    (sample,) = samples_from(loki)
    assert sample.dagster_job is None
    assert sample.is_5xx
    assert sample.key.startswith(f"{CLIENT}|5xx|500|/api/jobs|")


# --- the rubric -------------------------------------------------------------


def _cluster(**kw) -> Cluster:
    base = {"key": "k", "unit": CLIENT, "signature": "s", "count": 1}
    base.update(kw)
    return Cluster(**base)


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({"is_5xx": True, "count": 1}, "critical"),
        ({"is_traceback": True, "count": 10}, "critical"),
        ({"is_traceback": True, "count": 9}, "high"),
        ({"is_traceback": True, "count": 1}, "high"),
        ({"count": 5}, "high"),
        ({"count": 4}, "medium"),
        ({"count": 3}, "medium"),
    ],
)
def test_priority_rubric_boundaries(kwargs, expected):
    assert priority(_cluster(**kwargs), params=DEFAULTS) == expected


def test_noise_floor_drops_rate_only_clusters_under_three():
    assert not above_noise_floor(_cluster(count=2), params=DEFAULTS)
    assert above_noise_floor(_cluster(count=3), params=DEFAULTS)


def test_noise_floor_never_drops_a_traceback_or_a_5xx():
    assert above_noise_floor(_cluster(count=1, is_traceback=True), params=DEFAULTS)
    assert above_noise_floor(_cluster(count=1, is_5xx=True), params=DEFAULTS)


def test_noise_floor_is_a_param():
    assert not above_noise_floor(_cluster(count=4), params={**DEFAULTS, "noise_floor": 5})


# --- masking ----------------------------------------------------------------


def test_mask_removes_user_identifiers_and_secrets():
    line = client_5xx("bb4866738c7c")
    out = mask(line)
    assert USER_SHA not in out
    assert '"username": "***"' in out or '"username":"***"' in out.replace(" ", "")
    assert "customer" not in out


def test_mask_removes_bearer_tokens_jwts_and_dsn_passwords():
    assert "Bearer ***" in mask("Authorization: Bearer abcdef0123456789xyz")
    assert "***jwt***" in mask("token eyJhbGciOi.eyJzdWIiOjEyMw.SflKxwRJSM")
    assert mask("postgresql://fleet:hunter2@db:5432/fleet") == "postgresql://***:***@db:5432/fleet"
    assert "hunter2" not in mask('{"password": "hunter2"}')


@pytest.mark.asyncio
async def test_sample_lines_in_the_body_are_masked():
    loki = FakeLoki()
    for rid in ("bb4866738c7c", "1c9ffe691e8f"):
        seed(loki, client_5xx(rid), unit=CLIENT)

    proposals = await LogSweep(loki=loki).produce(make_ctx(loki))

    assert len(proposals) == 1
    assert USER_SHA not in proposals[0].body
    assert "customer" not in proposals[0].body


# --- proposals --------------------------------------------------------------


@pytest.mark.asyncio
async def test_proposal_carries_priority_area_and_reproduce_query():
    loki = FakeLoki()
    seed(loki, client_5xx("bb4866738c7c"), unit=CLIENT)

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki))

    assert proposal.labels == ["bug", "source:telemetry", "priority:critical", "area:client"]
    assert proposal.repo == "cornerstone/corner"
    assert proposal.on_duplicate == "bump"
    assert proposal.comment is None
    assert "g.mail_address" in proposal.title
    assert "```logql" in proposal.body
    assert 'unit=~"corner-client.service' in proposal.body
    assert "**count in window**: 1" in proposal.body


@pytest.mark.asyncio
async def test_area_label_follows_the_unit():
    loki = FakeLoki()
    seed(loki, mcp_traceback("8070f187"), unit=MCP)
    seed(loki, DAGSTER_EXC, unit=DAGSTER)

    proposals = await LogSweep(loki=loki).produce(make_ctx(loki))
    areas = {p.labels[-1] for p in proposals}

    assert areas == {"area:mcp", "area:pipeline"}


@pytest.mark.asyncio
async def test_cap_is_ten_proposals_highest_count_first():
    loki = FakeLoki()
    # 14 distinct traceback clusters; the 14th is the busiest.
    for n in range(14):
        for _ in range(n + 1):
            seed(loki, mcp_traceback("8070f187").replace("json_llm.py", f"mod{n}.py"), unit=MCP)

    proposals = await LogSweep(loki=loki).produce(make_ctx(loki))

    assert len(proposals) == 10
    assert "mod13.py" in proposals[0].body
    assert "mod0.py" not in "\n".join(p.body for p in proposals)


@pytest.mark.asyncio
async def test_cap_is_a_param():
    loki = FakeLoki()
    for n in range(5):
        seed(loki, mcp_traceback("8070f187").replace("json_llm.py", f"mod{n}.py"), unit=MCP)

    proposals = await LogSweep(loki=loki).produce(make_ctx(loki, params={"max_proposals": 2}))
    assert len(proposals) == 2


@pytest.mark.asyncio
async def test_nothing_above_the_noise_floor_files_nothing():
    loki = FakeLoki()
    seed(loki, '{"ts":"2026-09-05T05:00:00Z","level":"warn","msg":"slow query 1200ms"}', unit=CLIENT)

    assert await LogSweep(loki=loki).produce(make_ctx(loki)) == []


# --- correlation ------------------------------------------------------------


def _origin_key_for(loki: FakeLoki) -> str:
    return cluster(samples_from(loki), sample_lines=5)[0].origin_key


@pytest.mark.asyncio
async def test_existing_open_issue_with_the_same_origin_key_bumps_instead_of_filing_new():
    loki = FakeLoki()
    for rid in ("bb4866738c7c", "1c9ffe691e8f", "9c8ed30b9d84"):
        seed(loki, client_5xx(rid), unit=CLIENT)
    key = _origin_key_for(loki)

    gitea = FakeGitea()
    gitea.seed_issue(
        "cornerstone/corner",
        412,
        "client: Unhandled error ...",
        body=f"prior sweep\n<!-- fleet:origin logsweep {key} -->",
        labels=["bug", "source:telemetry"],
    )

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki, gitea=gitea))

    assert proposal.key == key
    assert proposal.on_duplicate == "comment"
    assert proposal.comment.startswith("+3 in the last 2h")


@pytest.mark.asyncio
async def test_an_unrelated_open_issue_does_not_suppress_a_new_proposal():
    loki = FakeLoki()
    seed(loki, client_5xx("bb4866738c7c"), unit=CLIENT)

    gitea = FakeGitea()
    gitea.seed_issue(
        "cornerstone/corner",
        400,
        "something else",
        body="<!-- fleet:origin logsweep deadbeefdeadbeef -->",
        labels=["bug", "source:telemetry"],
    )

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki, gitea=gitea))
    assert proposal.on_duplicate == "bump"


@pytest.mark.asyncio
async def test_a_shared_stack_frame_adds_a_related_line():
    loki = FakeLoki()
    seed(loki, mcp_traceback("8070f187"), unit=MCP)

    gitea = FakeGitea()
    gitea.seed_issue(
        "cornerstone/corner",
        377,
        "mcp: RateLimitError elsewhere",
        body="<!-- fleet:origin logsweep 0123456789abcdef -->\n<!-- logsweep:frames agent.py:run_agent,x.py:y -->",
        labels=["bug", "source:telemetry"],
    )

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki, gitea=gitea))
    assert "- related: #377" in proposal.body


@pytest.mark.asyncio
async def test_no_shared_frame_means_no_related_line():
    loki = FakeLoki()
    seed(loki, mcp_traceback("8070f187"), unit=MCP)

    gitea = FakeGitea()
    gitea.seed_issue(
        "cornerstone/corner",
        377,
        "unrelated",
        body="<!-- logsweep:frames totally.py:different -->",
        labels=["bug", "source:telemetry"],
    )

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki, gitea=gitea))
    assert "related:" not in proposal.body


def test_read_known_issues_ignores_another_originators_marker():
    class _Issue:
        def __init__(self, number, body):
            self.number = number
            self.body = body

    known = read_known_issues([_Issue(9, "<!-- fleet:origin ci_failure abc123 -->")])
    assert known[0].origin_key is None


@pytest.mark.asyncio
async def test_a_gitea_outage_degrades_correlation_but_still_files():
    loki = FakeLoki()
    seed(loki, client_5xx("bb4866738c7c"), unit=CLIENT)
    gitea = FakeGitea()
    gitea.fail("list_issues")

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki, gitea=gitea))
    assert proposal.on_duplicate == "bump"


@pytest.mark.asyncio
async def test_first_seen_inside_the_deploy_window_names_the_sha():
    class _Run:
        def __init__(self, name, finished_at, head_sha):
            self.name = name
            self.finished_at = finished_at
            self.head_sha = head_sha

    class _GiteaWithActions(FakeGitea):
        async def list_action_runs(self, repo, *, status="success", since=None):
            return [
                _Run("deploy-prod", (NOW - timedelta(minutes=30)).isoformat(), "5a517bbdeadbeef"),
                _Run("client-ci", (NOW - timedelta(minutes=10)).isoformat(), "ffffffffffffff"),
            ]

    loki = FakeLoki()
    seed(loki, client_5xx("bb4866738c7c"), unit=CLIENT, minutes_ago=20)

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki, gitea=_GiteaWithActions()))
    assert "5a517bbdeadb" in proposal.body


@pytest.mark.asyncio
async def test_no_actions_api_means_no_deploy_line_and_no_crash():
    loki = FakeLoki()
    seed(loki, client_5xx("bb4866738c7c"), unit=CLIENT)

    (proposal,) = await LogSweep(loki=loki).produce(make_ctx(loki))
    assert "deploy window" not in proposal.body


# --- failure modes ----------------------------------------------------------


@pytest.mark.asyncio
async def test_unreachable_loki_files_nothing_and_logs_a_reason(caplog):
    loki = FakeLoki()
    seed(loki, client_5xx("bb4866738c7c"), unit=CLIENT)
    loki.fail(LokiUnreachable("http://10.0.1.10:3101: ConnectError: [Errno 111] refused"))

    with caplog.at_level(logging.WARNING, logger="test.logsweep"):
        proposals = await LogSweep(loki=loki).produce(make_ctx(loki))

    assert proposals == []
    assert any("loki unreachable" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_an_unexpected_loki_error_is_also_contained(caplog):
    """One automation raising must not take the tick down (§2.5)."""
    loki = FakeLoki()
    loki.fail(RuntimeError("boom"))

    with caplog.at_level(logging.WARNING, logger="test.logsweep"):
        assert await LogSweep(loki=loki).produce(make_ctx(loki)) == []
    assert any("sweep failed" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_the_window_asked_of_loki_is_the_params_window():
    loki = FakeLoki()
    await LogSweep(loki=loki).produce(make_ctx(loki, params={"window_h": 6}))

    (asked,) = loki.queries
    assert asked["end"] == NOW
    assert asked["start"] == NOW - timedelta(hours=6)
    assert asked["limit"] == DEFAULTS["line_limit"]


@pytest.mark.asyncio
async def test_the_query_is_overridable_by_params():
    loki = FakeLoki()
    await LogSweep(loki=loki).produce(make_ctx(loki, params={"query": '{unit="x"}'}))
    assert loki.queries[0]["query"] == '{unit="x"}'


def test_the_default_query_is_the_spec_query():
    assert DEFAULTS["query"] == (
        '{host="corn3r-ingest", unit=~"corner-client.service|corner-mcp.service|dagster.*"} '
        r'|~ "(?i)error|traceback|exception|status=5\\d\\d"'
    )


def test_origin_key_is_stable_across_firings():
    a = Cluster(key="corner-mcp.service|tb|ValueError|x.py:f", unit=MCP, signature="s")
    b = Cluster(key="corner-mcp.service|tb|ValueError|x.py:f", unit=MCP, signature="different summary")
    assert a.origin_key == b.origin_key
    assert len(a.origin_key) == 16


def test_the_registry_loads_logsweep_by_its_config_name():
    """`automations[].originator: logsweep` has to resolve without an import table."""
    from fleet.originators import load_originator

    assert load_originator("logsweep").name == "logsweep"


def test_the_shipped_config_example_declares_the_automation():
    from pathlib import Path

    from fleet.config import load

    cfg = load(Path(__file__).resolve().parents[1] / "config.example.yaml")
    sweep = cfg.automation("logsweep")

    assert sweep is not None
    assert sweep.cron == "15 */2 * * *"
    assert sweep.enabled is False, "the example must not file issues into corner on a fresh node"
    assert sweep.repo == "cornerstone/corner"
    assert cfg.telemetry.loki_url == "http://10.0.1.10:3101"


def test_the_origin_marker_logsweep_reads_is_the_one_the_loop_writes():
    """Two files have to agree on one string; assert it rather than hope."""
    from fleet.originators.logsweep import ORIGIN_MARKER
    from fleet.reconcile import ORIGIN_MARKER as LOOP_MARKER

    written = LOOP_MARKER.format(originator="logsweep", key="0123456789abcdef")
    hit = ORIGIN_MARKER.search(f"body text\n{written}\nmore")

    assert hit is not None
    assert hit.group(1) == "logsweep"
    assert hit.group(2) == "0123456789abcdef"
