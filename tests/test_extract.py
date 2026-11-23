"""The `extract` workflow kind: subject-keyed runs on the `runner` harness (#222).

These run the real thing. The "fake" here is not the harness — it is the
*entrypoint*: two tiny python modules committed into the test origin, which the
real `RunnerHarness` executes with `python -m` in the real checkout the real
sentinel provisioned, under the real admission path. Only the model is absent,
and the render/extract entrypoints do not need one.

That is deliberate. Everything this workflow adds — a run with no issue, a pod
with no agent, gates over bytes instead of asserted evidence — is exactly the
sort of thing a mocked harness would let pass while production tripped over the
first NULL.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest
from aiohttp.test_utils import TestClient, TestServer
from wp2_support import REPO, git, make_attempt, make_config, make_reconcile, seed_model

from fleet.api import RECONCILE_KEY, build_app
from fleet.gates import GATES, Artifact, run_gates
from fleet.gitea import FakeGitea
from fleet.harness.runner import EntryStage, RunnerHarness, artifacts_dir
from fleet.model import EventKind, State, run_ref
from fleet.queue import QueueError, queue_subject_runs
from fleet.reconcile import HELD_LABEL, REQUEUE_EVENT
from fleet.workflow import load_workflow

TOKEN = "test-admin-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}

SUBJECT = {"kind": "document", "ref": "sha256:" + "c2" * 32, "source": "pprbd", "uri": "s3://plans/c2.pdf"}

#: A `render` entrypoint: one page of text, written where the gates look for it.
RENDER_PY = """
import argparse, pathlib
ap = argparse.ArgumentParser()
ap.add_argument("--subject", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
pages = pathlib.Path(a.out) / "pages"
pages.mkdir(parents=True, exist_ok=True)
(pages / "1.txt").write_text("ELECTRICAL\\nSERVICE: 200A 208V\\nCONSTRUCTION TYPE V-B\\n", encoding="utf-8")
print("rendered", a.subject)
"""

#: An `extract` entrypoint: facts that cite the page render just wrote.
EXTRACT_PY = """
import argparse, json, os, pathlib
ap = argparse.ArgumentParser()
ap.add_argument("--subject", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
out = pathlib.Path(a.out)
(out / "facts.json").write_text(json.dumps({
    "subject": {"ref": a.subject},
    "env": {k: os.environ.get(k, "") for k in
            ("MODEL_ENDPOINT", "MODEL_NAME", "EFFORT", "FLEET_RUN_ID", "FLEET_STAGE",
             "FLEET_PAGE_CONCURRENCY", "FLEET_PAGE_CTX")},
    "facts": [
        {"field": "service_amps", "value": 200, "page_ref": "1", "evidence": "SERVICE: 200A 208V"},
        {"field": "service_volts", "value": 208, "page_ref": "1", "evidence": "SERVICE: 200A 208V"},
        {"field": "construction_type", "value": "V-B", "page_ref": "1", "evidence": "CONSTRUCTION TYPE V-B"},
    ],
}), encoding="utf-8")
print("extracted", a.subject)
"""

#: A `render` entrypoint that writes no page text: the regression #304's
#: warning is about — the hallucination gate has nothing to check against.
NO_PAGES_RENDER_PY = (
    "import argparse\n"
    "ap = argparse.ArgumentParser()\n"
    'ap.add_argument("--subject", required=True)\n'
    'ap.add_argument("--out", required=True)\n'
    "a = ap.parse_args()\n"
    'print("rendered", a.subject)\n'
)

#: An entrypoint that fails the way a real one does: a traceback on stderr.
BOOM_PY = """
import sys
print("about to fail", file=sys.stderr)
raise SystemExit(3)
"""

#: An `extract` entrypoint that, like a real one against vLLM, accumulates the
#: model usage it actually spent and writes it back for the runner to read.
#: fleet cannot see the vLLM calls the entrypoint makes; this file is the one
#: channel from the pod back to the ledger (#305).
EXTRACT_WITH_USAGE_PY = """
import argparse, json, pathlib
ap = argparse.ArgumentParser()
ap.add_argument("--subject", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
out = pathlib.Path(a.out)
(out / "facts.json").write_text(json.dumps({
    "subject": {"ref": a.subject},
    "facts": [
        {"field": "service_amps", "value": 200, "page_ref": "1", "evidence": "SERVICE: 200A 208V"},
    ],
}), encoding="utf-8")
(out / "usage.json").write_text(json.dumps(
    {"tokens_in": 1234, "tokens_out": 56, "tokens_cache": 12}), encoding="utf-8")
print("extracted", a.subject)
"""

WORKFLOW = """
name: plan-extract
executor: extract
trigger: { submit: true }
stages:
  - id: render
    pod: { harness: runner, entry: plan_fake.render }
  - id: extract
    attempts: 2
    pod: { harness: runner, entry: plan_fake.extract, model: "${models.extract}", effort: low }
  - id: validate
    gates: [schema, evidence-in-text, plausible-ranges, no-derived-numbers, citations-complete]
  - id: deliver
    by: submitter
"""


def make_extract_origin(tmp_path: Path, *, extract_body: str = EXTRACT_PY, render_body: str = RENDER_PY) -> Path:
    """A bare origin carrying the `plan_fake` entrypoint package.

    `python -m plan_fake.render` resolves out of the checkout because the runner
    runs with the workspace as its cwd — which is the whole packaging contract
    corner #1745 is written against: nothing is installed on the node.
    """
    origin = tmp_path / "origins" / f"{REPO}.git"
    origin.parent.mkdir(parents=True, exist_ok=True)
    git("init", "--bare", "-b", "master", str(origin), cwd=tmp_path)
    seed = tmp_path / "extract-seed"
    seed.mkdir()
    git("init", "-b", "master", ".", cwd=seed)
    git("config", "user.email", "seed@fleet.test", cwd=seed)
    git("config", "user.name", "seed", cwd=seed)
    pkg = seed / "plan_fake"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "render.py").write_text(render_body, encoding="utf-8")
    (pkg / "extract.py").write_text(extract_body, encoding="utf-8")
    git("add", "-A", cwd=seed)
    git("commit", "-m", "entrypoints", cwd=seed)
    git("remote", "add", "origin", str(origin), cwd=seed)
    git("push", "-u", "origin", "master", cwd=seed)
    return origin


#: A code workflow beside the extract one, so "a subject on a code workflow" is
#: rejected for being the wrong *kind* rather than for not existing.
CODE_WORKFLOW = """
name: bugfix
trigger: { labels: [bug] }
stages:
  - id: fix
  - id: verify
  - id: push
"""


def write_workflows(tmp_path: Path, body: str = WORKFLOW) -> Path:
    d = tmp_path / "workflows"
    d.mkdir(exist_ok=True)
    (d / "extract.yaml").write_text(body, encoding="utf-8")
    (d / "bugfix.yaml").write_text(CODE_WORKFLOW, encoding="utf-8")
    return d


def extract_config(tmp_path: Path, **overrides: Any):
    cfg = make_config(
        tmp_path,
        models={"ic": "test-ic", "review": "test-review", "extract": "test-ic"},
        # The interpreter running the tests, so the entrypoints are executable
        # on a machine with no `python3` on PATH.
        harness={"ic": "fake", "runner": {"python": sys.executable}},
        # An extract lease is per concurrent page call, so it is deliberately
        # smaller than a fix pod's — the test below asserts the difference.
        model_plane={"ctx_reserve": {"triage": 1000, "fix": 2000, "review": 2000, "extract": 500}},
        change_classes={"data-shaped": {"evidence": ["facts.json", "pages/"], "owner": "agent"}},
        **overrides,
    )
    return cfg


@pytest.fixture
async def world(store, tmp_path):
    """A loop with the extract workflow loaded and a document ready to submit."""
    make_extract_origin(tmp_path)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    return loop, cfg


# ------------------------------------------------------------------ end to end


async def test_a_submitted_subject_runs_to_a_delivered_artifact(world, store) -> None:
    """The acceptance path of #222, minus the model: submit → render → extract →
    gates → deliver, and the artifact readable from the run afterwards."""
    loop, cfg = world
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    assert queued["queued"] == 1
    run_id = queued["runs"][0]["run"]

    run = await store.get_run(run_id)
    assert run.issue is None, "a submitted run is keyed by its subject, not by an issue"
    assert run.subject["ref"] == SUBJECT["ref"]
    assert run.ref.startswith("document:sha256:")

    await loop.admit_queued()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    attempt = next(a for a in attempts if a.run_id == run_id)
    assert attempt.state is State.DONE, attempt.reason
    # The merit-ledger keys an extract configuration is scored on later.
    assert attempt.prompt_version == "plan_fake.extract"
    assert attempt.effort == "low"

    doc = await store.run_document(run_id)
    artifact = doc["artifact"]
    assert artifact["delivered"] is True
    assert artifact["subject"]["ref"] == SUBJECT["ref"]

    facts = json.loads((Path(artifact["path"]) / "facts.json").read_text(encoding="utf-8"))
    assert [f["field"] for f in facts["facts"]] == ["service_amps", "service_volts", "construction_type"]
    # The lease reaches the entrypoint through the environment and nowhere else.
    assert facts["env"]["MODEL_NAME"] == "test-ic"
    assert facts["env"]["MODEL_ENDPOINT"].startswith("http")
    assert facts["env"]["EFFORT"] == "low"
    assert facts["env"]["FLEET_RUN_ID"] == run_id
    assert facts["env"]["FLEET_STAGE"] == "extract"
    # A page is the unit of model work, so the entrypoint is told the width and
    # the per-call context fleet actually reserved for it (corner #1702).
    assert int(facts["env"]["FLEET_PAGE_CONCURRENCY"]) == 1 + cfg.model_plane.subagent_headroom
    assert int(facts["env"]["FLEET_PAGE_CTX"]) == cfg.model_plane.reserve_for("extract")

    gate_events = [
        e for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.ARTIFACT, limit=10) if e.payload
    ]
    ran = [g["name"] for e in gate_events for g in e.payload.get("gates", [])]
    assert ran == ["schema", "evidence-in-text", "plausible-ranges", "no-derived-numbers", "citations-complete"]


async def test_an_extract_lease_reserves_per_page_call_not_per_document(world, store) -> None:
    """#222 + corner #1702: sizing an extract lease like a fix pod would let six
    documents occupy a card's whole KV pool for calls that use a twentieth of it."""
    loop, cfg = world
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    await loop.admit_queued()
    await loop.wait_idle()
    attempt = next(a for a in await store.list_attempts() if a.run_id == queued["runs"][0]["run"])
    assert attempt.ctx_reserve == loop.reservation("extract")
    assert attempt.ctx_reserve < loop.reservation("fix")


async def test_extract_admission_passes_the_workflow_budget_to_the_sentinel(world, monkeypatch):
    from fleet.sentinel import Sentinel
    from fleet.workflow import WorkflowBudget

    loop, _ = world
    loop.workflows["plan-extract"].pod_budget = WorkflowBudget(wall_s=10800)
    seen = []
    original = Sentinel.run_attempt

    async def capture(self, *args, **kwargs):
        seen.append(kwargs.get("budget"))
        return await original(self, *args, **kwargs)

    monkeypatch.setattr(Sentinel, "run_attempt", capture)
    await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    await loop.admit_queued()
    await loop.wait_idle()
    assert seen and seen[0].wall_s == 10800


async def test_a_batch_is_one_run_per_subject_under_one_batch_id(world, store) -> None:
    loop, _ = world
    subjects = [{"kind": "document", "ref": f"sha256:{i:064x}", "source": "pprbd"} for i in range(3)]
    result = await loop.queue_subjects(REPO, subjects, workflow="plan-extract", by="test")

    assert result["queued"] == 3
    runs = [await store.get_run(r["run"]) for r in result["runs"]]
    assert {r.batch_id for r in runs} == {result["batch"]}
    assert [r.subject["ref"] for r in runs] == [s["ref"] for s in subjects]
    # Distinct branches: `attempts_active_branch` is unique, so a shared branch
    # name would let one extract attempt block every other one on the node.
    attempts = [a for a in await store.list_attempts() if a.run_id in {r.id for r in runs}]
    assert len({a.branch for a in attempts}) == 3


async def test_many_subject_runs_coexist_on_one_repo(world, store) -> None:
    """`runs_open_per_issue` is a partial unique index on (repo, issue). NULLs are
    distinct in Postgres, which is what lets a 200-document batch exist at all —
    asserted because a NOT NULL or a coalesce here would cap a batch at one."""
    loop, _ = world
    await loop.queue_subjects(REPO, [SUBJECT, {"ref": "sha256:beef"}], workflow="plan-extract", by="test")
    open_runs = [r for r in await store.list_runs(open_only=True) if r.issue is None]
    assert len(open_runs) == 2


# --------------------------------------------------------------- the trigger


async def test_the_label_scan_never_dispatches_a_submit_workflow(world, store) -> None:
    """A submit workflow has no door in through labels. Before #222's guard, a
    workflow declaring no labels simply claimed none — this asserts the stronger
    property: it is skipped, and `labels.trigger` says nothing about it."""
    loop, _ = world
    assert "plan-extract" not in loop.trigger_labels().values()
    assert loop.trigger_labels() == {"bug": "bugfix"}

    created = await loop.label_diff()
    assert created == []


async def test_a_submit_workflow_that_also_claims_labels_is_warned_about(
    store, tmp_path, caplog: pytest.LogCaptureFixture
) -> None:
    make_extract_origin(tmp_path)
    body = WORKFLOW.replace("trigger: { submit: true }", "trigger: { submit: true, labels: [bug] }")
    cfg = extract_config(tmp_path)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path, body)))
    with caplog.at_level("WARNING"):
        assert loop.trigger_labels()["bug"] == "bugfix"  # not routed to the submit workflow
    assert any("trigger.submit AND trigger.labels" in r.message for r in caplog.records)


# -------------------------------------------------------------- the API edge


@pytest.fixture
async def client(store, tmp_path):
    make_extract_origin(tmp_path)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    app = build_app(store, cfg, token=TOKEN, reconcile=loop)
    async with TestClient(TestServer(app)) as c:
        yield c


async def test_post_runs_accepts_one_subject_and_a_batch(client) -> None:
    one = await client.post("/api/runs", headers=AUTH, json={"workflow": "plan-extract", "subject": SUBJECT})
    assert one.status == 201
    body = await one.json()
    assert body["queued"] == 1 and body["repo"] == REPO  # repo defaulted from config

    many = await client.post(
        "/api/runs",
        headers=AUTH,
        json={"workflow": "plan-extract", "subjects": ["sha256:aa", "sha256:bb"], "repo": REPO},
    )
    assert many.status == 201
    batch = await many.json()
    assert batch["queued"] == 2
    assert batch["batch"] != body["batch"]


async def test_post_runs_rejects_a_run_with_neither_key_or_with_both(client) -> None:
    """The two shapes a submitter gets wrong. Both used to be `int(None)` → 500."""
    neither = await client.post("/api/runs", headers=AUTH, json={"repo": REPO, "workflow": "plan-extract"})
    assert neither.status == 400
    assert "subject" in (await neither.json())["error"]

    both = await client.post(
        "/api/runs", headers=AUTH, json={"repo": REPO, "workflow": "plan-extract", "issue": 5, "subject": SUBJECT}
    )
    assert both.status == 400
    assert "never by both" in (await both.json())["error"]


async def test_post_runs_rejects_a_malformed_subject_before_queueing_anything(client, store) -> None:
    """One bad entry in a 200-subject batch is a 400 the submitter can fix, not
    136 queued runs and an error."""
    resp = await client.post(
        "/api/runs",
        headers=AUTH,
        json={"workflow": "plan-extract", "subjects": [SUBJECT, {"kind": "document"}]},
    )
    assert resp.status == 400
    assert "subject 1" in (await resp.json())["error"]
    assert await store.list_runs(open_only=False) == []


async def test_post_runs_rejects_a_subject_on_a_code_workflow(client) -> None:
    resp = await client.post("/api/runs", headers=AUTH, json={"workflow": "bugfix", "subject": SUBJECT})
    assert resp.status == 400
    assert "extract workflow" in (await resp.json())["error"]


async def test_get_run_serves_the_artifact_to_the_submitter(client, store) -> None:
    posted = await (
        await client.post("/api/runs", headers=AUTH, json={"workflow": "plan-extract", "subject": SUBJECT})
    ).json()
    run_id = posted["runs"][0]["run"]
    loop = client.app[RECONCILE_KEY]
    await loop.admit_queued()
    await loop.wait_idle()

    doc = await (await client.get(f"/api/runs/{run_id}")).json()
    assert doc["ref"].startswith("document:sha256:")
    assert doc["run"]["batch_id"] == posted["batch"]
    assert doc["artifact"]["delivered"] is True
    assert Path(doc["artifact"]["path"], "facts.json").exists()


async def test_the_artifact_files_are_served_to_the_submitter(client, store) -> None:
    """corner #1745: the submitter is on another container and cannot read
    `artifact.path`; the daemon serves the artifact's own members, and nothing
    else in the workspace."""
    posted = await (
        await client.post("/api/runs", headers=AUTH, json={"workflow": "plan-extract", "subject": SUBJECT})
    ).json()
    run_id = posted["runs"][0]["run"]
    loop = client.app[RECONCILE_KEY]
    await loop.admit_queued()
    await loop.wait_idle()
    doc = await (await client.get(f"/api/runs/{run_id}")).json()
    root = Path(doc["artifact"]["path"])
    (root / "pages").mkdir(exist_ok=True)
    (root / "pages" / "3.txt").write_text("SERVICE: 200A", encoding="utf-8")
    (root.parent / "secret.txt").write_text("not yours", encoding="utf-8")

    resp = await client.get(f"/api/runs/{run_id}/artifact/facts.json")
    assert resp.status == 200 and resp.headers["Content-Type"].startswith("application/json")
    assert json.loads(await resp.text()) == json.loads((root / "facts.json").read_text(encoding="utf-8"))

    resp = await client.get(f"/api/runs/{run_id}/artifact/pages/3.txt")
    assert resp.status == 200 and await resp.text() == "SERVICE: 200A"

    # Not a member: a traversal, a sibling of the artifact, an unlisted name.
    for name in ("../secret.txt", "pages/../../secret.txt", "secret.txt", "pages/x.txt", "runner.log.bak"):
        assert (await client.get(f"/api/runs/{run_id}/artifact/{name}")).status == 404, name
    assert (await client.get(f"/api/runs/{run_id}/artifact/scoreboard.json")).status == 404  # no labels: absent
    assert (await client.get("/api/runs/nope/artifact/facts.json")).status == 404


async def test_an_extract_run_is_admitted_ahead_of_older_code_runs(world, store) -> None:
    """corner #1745, the operator 2026-09-10: a 16K, minutes-long data job does not
    queue behind a hundred bugfix attempts. Order only — a cods run still
    comes first, and nothing here widens eligibility."""
    loop, _cfg = world
    older = await store.create_run(REPO, 1, "bugfix", run_id="0001", overrides={"by": "test"})
    older_attempt = await store.create_attempt(older.id, 1, branch="fix/issue-1", harness="fake")
    cods = await store.create_run("cornerstone/cods", 2, "bugfix", run_id="cccc", overrides={"by": "test"})
    cods_attempt = await store.create_attempt(cods.id, 1, branch="fix/issue-2", harness="fake")
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    extract_attempt = queued["runs"][0]["attempt"]

    ordered = [attempt.id for attempt, _run in await loop._prioritized_attempts(State.QUEUED)]
    assert ordered == [cods_attempt.id, extract_attempt, older_attempt.id]


async def test_the_subject_is_fetched_host_side_and_verified(tmp_path) -> None:
    """corner #1745: a pod cannot reach the object store (the sandbox drops the
    lab on purpose), so fleetd fetches an http(s) `uri` itself, checks the
    bytes against the `sha256:` ref, and hands the pod a file path."""
    import hashlib

    from aiohttp import web

    from fleet.harness.runner import SUBJECT_DIRNAME, SubjectFetchError

    payload = b"%PDF-1.4 the plan set"
    digest = hashlib.sha256(payload).hexdigest()

    async def serve(request: web.Request) -> web.Response:
        return web.Response(body=payload, content_type="application/pdf")

    app = web.Application()
    app.router.add_get("/plans/c2.pdf", serve)
    async with TestServer(app) as server:
        uri = str(server.make_url("/plans/c2.pdf?X-Amz-Signature=presigned"))

        harness = RunnerHarness([], subject={"ref": f"sha256:{digest}", "uri": uri}, run_id="r", attempt_id="r.1")
        out = tmp_path / "artifacts"
        fetched = await harness.fetch_subject(out)
        assert fetched == out / SUBJECT_DIRNAME / digest and fetched.read_bytes() == payload
        stage = EntryStage(id="render", entry="plan_fake.render")
        env = harness.env_for(stage, ModelRefStub())
        assert env["FLEET_SUBJECT_FILE"] == str(fetched)
        assert "FLEET_SUBJECT_FILE" in RunnerHarness.env_allow

        # The wrong bytes for the ref are refused, and nothing is left on disk.
        wrong = RunnerHarness([], subject={"ref": "sha256:" + "0" * 64, "uri": uri})
        with pytest.raises(SubjectFetchError, match="resolved to sha256"):
            await wrong.fetch_subject(tmp_path / "wrong")
        assert not (tmp_path / "wrong" / SUBJECT_DIRNAME / ("0" * 64)).exists()

    # No http(s) uri: nothing fetched, the entrypoint keeps its own routes.
    local = RunnerHarness([], subject={"ref": f"sha256:{digest}", "uri": "s3://plans/c2.pdf"})
    assert await local.fetch_subject(tmp_path / "local") is None and local.subject_file is None


class ModelRefStub:
    endpoint = "http://model.test"
    served_name = "test-model"


def test_credential_shaped_env_values_never_reach_the_runner_log() -> None:
    """runner.log is served to the submitter; run 00a2's first line carried
    FLEET_MODEL_API_KEY in clear."""
    from fleet.harness.runner import redact_argv

    cmd = [
        "docker",
        "exec",
        "--user",
        "999:991",
        "--env",
        "FLEET_MODEL_API_KEY=sk-live-secret",
        "--env",
        "MODEL_ENDPOINT=http://10.0.3.32:8002/v1",
        "--env",
        "FLEET_SUBJECT_URI=http://minio/x?AWSAccessKeyId=minioadmin&Signature=abc",
        "--env",
        "FLEET_PAGE_CTX=65536",
        "pod",
        "uv",
        "run",
        "python",
        "-m",
        "plan_fake.render",
        "--subject",
        "sha256:aa",
    ]
    redacted = redact_argv(cmd)
    assert "FLEET_MODEL_API_KEY=***" in redacted
    assert "sk-live-secret" not in " ".join(redacted)
    assert "MODEL_ENDPOINT=http://10.0.3.32:8002/v1" in redacted
    assert "FLEET_PAGE_CTX=65536" in redacted, "a token COUNT is not a credential"
    assert redacted[-2:] == ["--subject", "sha256:aa"]


async def test_the_artifact_directory_is_handed_to_the_pod_before_any_stage_runs(tmp_path) -> None:
    """fleetd makes the artifact dir (and the fetched subject) as root; the pod
    writes as `agent`. Run 00a2 (2026-09-10) died on `mkdir pages/`: EACCES."""
    from fleet.harness.runner import RunnerHarness
    from fleet.model import Limits

    calls: list[str] = []

    class RecordingSandbox:
        id = ""

        async def start(self) -> None:
            calls.append("start")

        def wrap(self, argv, *, cwd, env):
            calls.append("wrap")
            return list(argv), env, cwd

        async def handover(self) -> None:
            calls.append("handover")

        async def logs(self, lines: int = 40) -> str:
            return ""

        async def stop(self, *, failed: bool = False) -> None:
            calls.append("stop")

    async def beat() -> None:
        pass

    harness = RunnerHarness([], subject={"ref": "sha256:" + "d" * 64}, run_id="r", attempt_id="r.1")
    result = await harness.run(
        workdir=tmp_path,
        task_path=tmp_path / "task.md",
        dsh_home=None,
        model=ModelRefStub(),  # type: ignore[arg-type]
        mcp_cmd=[],
        limits=Limits(),
        on_heartbeat=beat,
        sandbox=RecordingSandbox(),  # type: ignore[arg-type]
    )
    assert calls[:1] == ["handover"], "handover runs before the first stage, whatever else the loop does"
    assert result.exit_code == 0 and "no facts.json" in result.summary


# ------------------------------------------------------------- failure paths


async def test_a_failing_entrypoint_fails_the_attempt_with_its_output(store, tmp_path) -> None:
    """Non-zero exit is the whole verdict for a runner pod. The reason has to
    carry the stage and the code, because there is no model message to fall back
    on and `dsh rc=1`-with-nothing-in-it is the failure mode that hid an hour of
    crashes on 2026-09-04."""
    make_extract_origin(tmp_path, extract_body=BOOM_PY)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")

    await loop.admit_queued()
    await loop.wait_idle()

    attempt = next(a for a in await store.list_attempts() if a.run_id == queued["runs"][0]["run"])
    assert attempt.state is not State.DONE
    assert "extract (plan_fake.extract) exited 3" in (attempt.reason or "")
    failures = await store.list_events(attempt_id=attempt.id, kind=EventKind.FAILURE, limit=5)
    assert failures and "about to fail" in json.dumps(failures[-1].payload)


async def test_a_gate_failure_holds_the_run_and_delivers_nothing(store, tmp_path) -> None:
    """The point of the gates: an uncited fact never reaches the submitter."""
    uncited = EXTRACT_PY.replace('"page_ref": "1", "evidence": "SERVICE: 200A 208V"', '"page_ref": "", "evidence": ""')
    make_extract_origin(tmp_path, extract_body=uncited)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")

    await loop.admit_queued()
    await loop.wait_idle()

    run_id = queued["runs"][0]["run"]
    attempt = next(a for a in await store.list_attempts() if a.run_id == run_id)
    assert attempt.state is State.PARKED
    assert "gate citations-complete failed" in (attempt.reason or "")
    doc = await store.run_document(run_id)
    assert doc["artifact"]["delivered"] is False


async def test_a_gate_park_names_every_failed_gate(store, tmp_path) -> None:
    """#304 — the park reason a human (or corner's `extraction_error`) reads has
    to carry every finding, not just the first one that fired."""
    bad = EXTRACT_PY.replace(
        '{"field": "service_amps", "value": 200, "page_ref": "1", "evidence": "SERVICE: 200A 208V"}',
        '{"field": "service_amps", "value": 200000, "page_ref": "1", "evidence": "SERVICE: 999A"}',
    )
    make_extract_origin(tmp_path, extract_body=bad)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")

    await loop.admit_queued()
    await loop.wait_idle()

    run_id = queued["runs"][0]["run"]
    attempt = next(a for a in await store.list_attempts() if a.run_id == run_id)
    assert attempt.state is State.PARKED
    reason = attempt.reason or ""
    # The one fact fails three gates; all three are named, in declared order.
    assert "gates failed" in reason
    assert reason.index("evidence-in-text") < reason.index("plausible-ranges") < reason.index("no-derived-numbers")
    # The artifact event carries the full result list, not a truncated one.
    events = [
        e
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.ARTIFACT, limit=10)
        if e.payload.get("gates")
    ]
    assert events, "the validate stage records its gates on the artifact event"
    # The workflow's declared order — every gate ran, none was cut off early.
    assert [g["name"] for g in events[-1].payload["gates"]] == [
        "schema",
        "evidence-in-text",
        "plausible-ranges",
        "no-derived-numbers",
        "citations-complete",
    ]


async def test_a_validate_warning_is_recorded_on_the_artifact_event(store, tmp_path) -> None:
    """#304 — `warned` used to be recorded and never used. A render that writes
    no page text degrades the hallucination gate to a no-op; the artifact event
    now counts it in `gate_warnings`, and `stats_for_watch` surfaces it."""
    make_extract_origin(tmp_path, render_body=NO_PAGES_RENDER_PY)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")

    await loop.admit_queued()
    await loop.wait_idle()

    run_id = queued["runs"][0]["run"]
    attempt = next(a for a in await store.list_attempts() if a.run_id == run_id)
    events = [
        e
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.ARTIFACT, limit=10)
        if e.payload.get("gates")
    ]
    assert events, "the validate stage records its gates on the artifact event"
    payload = events[-1].payload
    # The gate still passes — no page text is not evidence of a bad extraction —
    # but the no-op is named on the event instead of sitting in a bool.
    assert payload["gate_warnings"] == ["evidence-in-text"]
    assert any(g["name"] == "evidence-in-text" and g["ok"] and g["warned"] for g in payload["gates"])
    # ...and it reaches `fleet status`'s data.
    assert any(row["gates"] == ["evidence-in-text"] for row in (await store.stats_for_watch())["gate_warnings"])


async def test_a_gate_failure_classifies_the_park(store, tmp_path) -> None:
    """#305: a parked extract run was invisible to failure-class dashboards and
    merit scoring because the gate park never classified it (`failure_class` was
    NULL on every parked row). A gate park is a failure — it parks *for* a named
    check — so it is classified `gate:<name>`, and the name says which gate the
    artifact could not pass."""
    uncited = EXTRACT_PY.replace('"page_ref": "1", "evidence": "SERVICE: 200A 208V"', '"page_ref": "", "evidence": ""')
    make_extract_origin(tmp_path, extract_body=uncited)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")

    await loop.admit_queued()
    await loop.wait_idle()

    attempt = next(a for a in await store.list_attempts() if a.run_id == queued["runs"][0]["run"])
    assert attempt.state is State.PARKED
    # The attempt row is read back through the `Attempt` model: a `gate:` class
    # must survive that, which is why the field is a string, not the closed enum.
    assert attempt.failure_class == "gate:citations-complete"


async def test_an_extract_run_attributes_the_pods_vllm_usage_to_the_attempt(store, tmp_path) -> None:
    """#305: `tokens_in`/`tokens_out` were 0 on every extract attempt because the
    runner harness could not see the vLLM calls its entrypoint made. The entrypoint
    writes the usage it actually spent to `<artifact>/usage.json`; the runner reads
    it back and the sentinel's `_finish` lands it on the attempt row, so the
    `models.extract` A/B knob and spend reporting finally have something to measure."""
    make_extract_origin(tmp_path, extract_body=EXTRACT_WITH_USAGE_PY)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")

    await loop.admit_queued()
    await loop.wait_idle()

    attempt = next(a for a in await store.list_attempts() if a.run_id == queued["runs"][0]["run"])
    assert attempt.state is State.DONE, attempt.reason
    assert (attempt.tokens_in, attempt.tokens_out, attempt.tokens_cache) == (1234, 56, 12)


async def test_an_entrypoint_that_writes_nothing_is_not_a_success(store, tmp_path) -> None:
    """Exit 0 is necessary and not sufficient: a run with no facts.json is one the
    submitter would poll forever."""
    make_extract_origin(tmp_path, extract_body='print("did nothing")\n')
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")

    await loop.admit_queued()
    await loop.wait_idle()

    attempt = next(a for a in await store.list_attempts() if a.run_id == queued["runs"][0]["run"])
    assert attempt.state is not State.DONE
    assert "facts.json" in (attempt.reason or "")


async def test_queue_subject_runs_rejects_an_empty_batch(store) -> None:
    with pytest.raises(QueueError, match="no subjects"):
        await queue_subject_runs(store, repo=REPO, workflow="plan-extract", subjects=[])


# ---------------------------------------------------------------- the gates


def write_artifact(path: Path, facts: list[dict[str, Any]], *, page_text: str | None = None) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / "facts.json").write_text(json.dumps({"facts": facts}), encoding="utf-8")
    if page_text is not None:
        (path / "pages").mkdir(exist_ok=True)
        (path / "pages" / "1.txt").write_text(page_text, encoding="utf-8")
    return path


def test_schema_gate_names_what_is_wrong(tmp_path) -> None:
    missing = run_gates(["schema"], tmp_path / "nothing")
    assert not missing[0].ok and "missing" in missing[0].detail

    empty = write_artifact(tmp_path / "empty", [])
    assert not run_gates(["schema"], empty)[0].ok

    partial = write_artifact(tmp_path / "partial", [{"field": "service_amps"}])
    result = run_gates(["schema"], partial)
    assert not result[0].ok and "no value" in result[0].detail


def test_a_failing_schema_still_runs_the_rest(tmp_path) -> None:
    """#304 — every named gate runs, so a park reports every finding.

    The old short-circuit claimed five 'there are no facts' failures would bury
    the schema finding; they do not. On an empty facts list the other gates
    *pass*, `warned` where they could not check, and `schema` remains the only
    failure — the one the park's reason is built from.
    """
    results = run_gates(list(GATES), write_artifact(tmp_path / "a", []))
    assert [r.name for r in results] == list(GATES), "a failing gate must not stop the others"
    assert [r.name for r in results if not r.ok] == ["schema"]
    # The gates that read the empty facts list say so instead of passing silent.
    warned = {r.name for r in results if r.warned}
    assert {"evidence-in-text", "plausible-ranges", "no-derived-numbers"} <= warned


def test_run_gates_reports_every_finding_not_just_the_first(tmp_path) -> None:
    """#304, run 2333 — `evidence-in-text` failed and the rest never ran, so a
    park named one of five findings. Every named gate runs now.

    One fact that is not on its page, out of range, and whose number is not in
    its own evidence: three gates fail, and the results carry all three.
    """
    art = write_artifact(
        tmp_path / "a",
        [{"field": "service_amps", "value": 200000, "page_ref": "1", "evidence": "SERVICE: 400A"}],
        page_text="SERVICE: 200A\n",
    )
    results = run_gates(list(GATES), art)
    assert [r.name for r in results] == list(GATES), "a failing gate must not stop the others"
    assert [r.name for r in results if not r.ok] == ["evidence-in-text", "plausible-ranges", "no-derived-numbers"]
    assert [r.name for r in results if r.ok] == ["schema", "citations-complete"]


def test_evidence_in_text_catches_a_quote_that_is_not_on_the_page(tmp_path) -> None:
    good = write_artifact(
        tmp_path / "good",
        [{"field": "service_amps", "value": 200, "page_ref": "1", "evidence": "SERVICE: 200A"}],
        page_text="ELECTRICAL\nSERVICE:\n200A\n",
    )
    # Wrapped across a newline on the page: the citation is correct and must pass.
    assert run_gates(["evidence-in-text"], good)[0].ok

    bad = write_artifact(
        tmp_path / "bad",
        [{"field": "service_amps", "value": 400, "page_ref": "1", "evidence": "SERVICE: 400A"}],
        page_text="SERVICE: 200A\n",
    )
    result = run_gates(["evidence-in-text"], bad)[0]
    assert not result.ok and "not on the cited page" in result.detail


def test_evidence_in_text_warns_rather_than_fails_without_a_text_layer(tmp_path) -> None:
    """An entrypoint that does not write page text yet is not evidence of a bad
    extraction — but the operator has to be able to see that nothing was checked."""
    art = write_artifact(
        tmp_path / "a", [{"field": "service_amps", "value": 200, "page_ref": "1", "evidence": "SERVICE: 200A"}]
    )
    result = run_gates(["evidence-in-text"], art)[0]
    assert result.ok and result.warned and "text layer" in result.detail


def test_plausible_ranges_catches_an_order_of_magnitude(tmp_path) -> None:
    bad = write_artifact(tmp_path / "a", [{"field": "service_amps", "value": 200000, "evidence": "200000"}])
    result = run_gates(["plausible-ranges"], bad)[0]
    assert not result.ok and "outside" in result.detail

    unknown = write_artifact(tmp_path / "b", [{"field": "roof_colour", "value": 99999, "evidence": "99999"}])
    assert run_gates(["plausible-ranges"], unknown)[0].ok, "an unlisted field is not this gate's business"


def test_no_derived_numbers_catches_a_computed_value(tmp_path) -> None:
    derived = write_artifact(
        tmp_path / "a",
        [{"field": "building_sqft", "value": 2400, "page_ref": "1", "evidence": "40' x 60' footprint"}],
    )
    result = run_gates(["no-derived-numbers"], derived)[0]
    assert not result.ok and "not in its evidence" in result.detail

    quoted = write_artifact(
        tmp_path / "b",
        [{"field": "building_sqft", "value": "2,400", "page_ref": "1", "evidence": "AREA: 2,400 SF"}],
    )
    assert run_gates(["no-derived-numbers"], quoted)[0].ok


def test_an_unknown_gate_fails_loudly(tmp_path) -> None:
    """A check that silently does not run is worse than no check at all."""
    art = write_artifact(tmp_path / "a", [{"field": "f", "value": 1, "evidence": "1"}])
    result = run_gates(["schema", "not-a-gate"], art)[-1]
    assert not result.ok and "unknown gate" in result.detail


@pytest.mark.parametrize(
    ("value", "evidence", "expected"),
    [
        (16, "The actual height of this building is 16.0 feet.", True),
        (16.0, "HEIGHT: 16 feet", True),
        ("16.2500", "HEIGHT: 16.25 feet", True),
        ("2,400.00", "AREA: 2400 SF", True),
        (16, "HEIGHT: 16.1 feet", False),
        (16, "HEIGHT: 160 feet", False),
        (2400, "40' x 60' footprint", False),
        (9007199254740993, "AREA: 9007199254740992", False),
        ("1.00000000000000000000000000001", "VALUE: 1.00000000000000000000000000002", False),
    ],
)
def test_numeric_evidence_uses_exact_decimal_values(tmp_path, value, evidence, expected) -> None:
    art = write_artifact(
        tmp_path / "numeric",
        [{"field": "building_height_ft", "value": value, "page_ref": "31", "evidence": evidence}],
        page_text=evidence,
    )
    result = run_gates(["no-derived-numbers"], art)[0]
    assert result.ok is expected


def test_a_malformed_facts_file_is_a_finding_not_an_exception(tmp_path) -> None:
    path = tmp_path / "a"
    path.mkdir()
    (path / "facts.json").write_text("{not json", encoding="utf-8")
    art = Artifact.load(path)
    assert art.present and "not readable JSON" in art.error
    assert not run_gates(["schema"], path)[0].ok


# ------------------------------------------------------- the harness contract


def test_the_runner_builds_the_documented_command_line() -> None:
    harness = RunnerHarness([EntryStage("render", "pkg.render")], subject={"ref": "sha256:abc"}, python="/py")
    assert harness.argv(EntryStage("render", "pkg.render"), Path("/out")) == [
        "/py",
        "-m",
        "pkg.render",
        "--subject",
        "sha256:abc",
        "--out",
        "/out",
    ]


def test_a_configured_bin_replaces_the_interpreter() -> None:
    """`uv run python -m …` is how an entrypoint with dependencies the node lacks
    gets run; a `bin` appended after `-m` would have produced `python -m uv`."""
    harness = RunnerHarness([EntryStage("x", "pkg.x")], bin="uv run python")
    assert harness.argv(EntryStage("x", "pkg.x"), Path("/o"))[:4] == ["uv", "run", "python", "-m"]


def test_the_artifact_lives_inside_the_workspace() -> None:
    """A sandboxed pod sees only the workspace and the dsh home as bind mounts, so
    an artifact anywhere else does not exist from where the entrypoint runs."""
    assert artifacts_dir(Path("/var/lib/fleet/work/7f3a.1")) == Path("/var/lib/fleet/work/7f3a.1/.fleet-artifacts")


def test_read_usage_sums_the_entrypoints_usage_file(tmp_path) -> None:
    """#305: the only channel from a runner pod back to the ledger is a file it
    writes. `read_usage` reads it leniently — the entrypoint may write the flat
    total fleet names, the raw vLLM/OpenAI usage object it accumulated, or one
    object per page — and a missing or corrupt file is simply "no spend reported",
    never an attempt failure."""
    from fleet.harness.runner import read_usage

    def write(body) -> None:
        (tmp_path / "usage.json").write_text(json.dumps(body))

    # The flat total fleet defines.
    write({"tokens_in": 1234, "tokens_out": 56, "tokens_cache": 12})
    assert read_usage(tmp_path) == (1234, 56, 12)

    # The raw vLLM/OpenAI usage object (the shape a completed call actually returns).
    write({"prompt_tokens": 100, "completion_tokens": 40, "cached_tokens": 5})
    assert read_usage(tmp_path) == (100, 40, 5)

    # One object per page: the unit of model work is a page, so an entrypoint that
    # does not itself accumulate a total writes the list and fleet sums it.
    write(
        [
            {"prompt_tokens": 100, "completion_tokens": 40},
            {"prompt_tokens": 50, "completion_tokens": 20, "cached_tokens": 7},
        ]
    )
    assert read_usage(tmp_path) == (150, 60, 7)

    # Usage nested under a `usage` key, as an OpenAI response body.
    write({"id": "cmpl-1", "usage": {"prompt_tokens": 9, "completion_tokens": 3}})
    assert read_usage(tmp_path) == (9, 3, 0)

    # No file, an empty file, and a corrupt file all read as zero, not an error.
    assert read_usage(tmp_path / "nothing") == (0, 0, 0)
    (tmp_path / "usage.json").write_text("")
    assert read_usage(tmp_path) == (0, 0, 0)
    (tmp_path / "usage.json").write_text("{not json")
    assert read_usage(tmp_path) == (0, 0, 0)


async def test_the_runner_reads_usage_out_of_the_artifact(tmp_path) -> None:
    """#305 harness level: `HarnessResult.tokens_*` carries the entrypoint's usage,
    which is what the sentinel's `_finish` bills to the attempt — for any outcome,
    not only a delivered one (the end-to-end test covers the ledger row)."""
    from fleet.model import Limits, Outcome

    work = tmp_path / "work"
    pkg = work / "pkg_usage"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "extract.py").write_text(EXTRACT_WITH_USAGE_PY, encoding="utf-8")

    async def beat() -> None:
        pass

    harness = RunnerHarness(
        [EntryStage(id="extract", entry="pkg_usage.extract")],
        subject={"ref": "sha256:" + "e" * 64},
        run_id="r",
        attempt_id="r.1",
        python=sys.executable,
    )
    result = await harness.run(
        workdir=work,
        task_path=work / "task.md",
        dsh_home=None,
        model=ModelRefStub(),  # type: ignore[arg-type]
        mcp_cmd=[],
        limits=Limits(),
        on_heartbeat=beat,
    )
    assert result.exit_code == 0 and result.outcome is Outcome.DONE
    assert (result.tokens_in, result.tokens_out, result.tokens_cache) == (1234, 56, 12)


def test_the_shipped_extract_workflow_loads_and_is_submit_only(tmp_path) -> None:
    """`workflows/extract.yaml` is a real file the daemon loads at startup: a typo
    in it is a daemon that refuses to boot, not a workflow that quietly does not."""
    from fleet.config import load as load_config

    cfg = load_config("config.example.yaml")
    wf = load_workflow("workflows/extract.yaml", cfg)
    assert wf.name == "plan-extract" and wf.executor == "extract" and wf.submit_only
    assert [s.id for s in wf.entry_stages()] == ["render", "extract"]
    assert wf.last_entry_stage_id() == "extract"
    assert set(wf.stage("validate").gates) <= set(GATES), "every declared gate must exist"


# ------------------------------------------------------------- the surfaces


async def test_the_panels_name_a_subject_run_by_its_subject(world, store) -> None:
    """`#None` on the panel would be the first thing anyone saw of this feature.
    The store puts `ref` on every projection; the renderers print that."""
    from fleet.cli.graph import render_flow, render_tree
    from fleet.cli.tui import pods_pane

    loop, _ = world
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    # An ordinary issue-keyed run alongside it: this feature must not change how
    # the runs that were already there read. `##1420` on every bugfix tile is
    # what happened the first time (`Pod.issue` carried the number and `tile`
    # added the `#`; the producer started passing a ref).
    await make_attempt(store, issue=1420)

    stats = await store.stats_for_watch()
    refs = {row["ref"] for row in stats["active"]}
    assert refs == {"#1420", run_ref(None, SUBJECT)}
    # `mode="tiles"`: the tile is where the sigil is printed, and the compact
    # list mode at this width shows neither ref at all.
    pane = "\n".join(pods_pane(stats, 130, 20, mode="tiles"))
    assert "#None" not in pane and "##" not in pane
    assert "#1420" in pane and "document:sha256:" in pane

    snapshot = await store.graph_snapshot()
    assert {a["ref"] for a in snapshot["attempts"]} == refs
    tree = "\n".join(render_tree(snapshot, width=110))
    assert "#None" not in tree and "##" not in tree
    assert "sha256:" in tree and "#1420" in tree

    # `render_flow` reads the serialized run, which is why `Run.ref` is a
    # computed field rather than a property.
    flow = "\n".join(render_flow(await store.run_document(queued["runs"][0]["run"]), 110))
    assert "#None" not in flow and "sha256:" in flow


# ------------------------------------------------------- the pod's environment


def runner_env(**over: Any) -> dict[str, str]:
    """The environment one runner stage builds, as the harness really builds it."""
    from fleet.model import ModelRef, Tier

    harness = RunnerHarness(
        [EntryStage("extract", "pkg.extract", effort="low")],
        subject={"ref": "sha256:abc", "uri": "s3://plans/abc.pdf", "source": "pprbd"},
        run_id="7f3a",
        attempt_id="7f3a.1",
        page_concurrency=5,
        page_ctx_tokens=16384,
        env=over,
    )
    stage = EntryStage("extract", "pkg.extract", effort="low")
    model = ModelRef(name="Qwen@a", group_name="Qwen", endpoint="http://vllm:8001/v1", tier=Tier.IC)
    return harness.env_for(stage, model)


def test_the_runner_declares_every_variable_it_passes() -> None:
    """`env_allow` and `env_for` must agree, or the pod silently loses whichever
    one the newer of them added."""
    assert set(RunnerHarness.env_allow) <= set(runner_env())


def test_the_sandbox_passes_the_runners_whole_contract_into_the_pod() -> None:
    """The defect this test exists for: `RunnerHarness` runs *inside* the pod, and
    the pod's environment is deny-by-default. Ten of these eleven were dropped by
    `ENV_ALLOW`, so on CT 100 the entrypoint would have seen no model endpoint,
    no subject URI and no page budget — while `sandbox.mode: none` (dev and every
    test until this one) worked perfectly."""
    from fleet.config import SandboxConfig
    from fleet.sandbox import DockerSandbox

    box = DockerSandbox(
        SandboxConfig(mode="docker"),
        attempt_id="7f3a.1",
        workspace=Path("/w"),
        dsh_home=Path("/w.dsh"),
        uid=999,
        gid=991,
        env_allow=RunnerHarness.env_allow,
    )
    box.id = "deadbeef"  # `wrap` refuses an unstarted sandbox; no docker needed
    argv, _client_env, _cwd = box.wrap(["python", "-m", "pkg.extract"], cwd=Path("/w"), env=runner_env())
    passed = dict(pair.split("=", 1) for flag, pair in zip(argv, argv[1:], strict=False) if flag == "--env")
    assert set(RunnerHarness.env_allow) <= set(passed)
    assert passed["MODEL_ENDPOINT"] == "http://vllm:8001/v1"
    assert passed["MODEL_NAME"] == "Qwen", "the served name, not the deployment row"
    assert passed["EFFORT"] == "low"
    assert passed["FLEET_PAGE_CONCURRENCY"] == "5"


def test_a_harness_may_widen_the_allowlist_but_never_past_a_credential() -> None:
    """`env_allow` is a harness declaration, so it must not become a way to post a
    token into a pod: `ENV_DENY_SUBSTRINGS` is checked after the widened list."""
    from fleet.sandbox import filter_env

    env = {"MODEL_ENDPOINT": "http://e", "MODEL_API_KEY": "sk-live", "GITEA_TOKEN": "t"}
    out = filter_env(env, ("MODEL_ENDPOINT", "MODEL_API_KEY", "GITEA_TOKEN"))
    assert out == {"MODEL_ENDPOINT": "http://e"}


def test_an_agent_pod_does_not_inherit_the_runners_widening() -> None:
    """The reason `env_allow` is per-harness rather than a global list: these names
    are generic, and a dsh pod has no business seeing whatever fleetd's own
    environment holds under them."""
    from fleet.sandbox import filter_env

    assert filter_env({"MODEL_ENDPOINT": "http://e", "EFFORT": "xhigh"}) == {}


async def test_the_entrypoint_reads_its_contract_through_a_filtered_environment(store, tmp_path) -> None:
    """End to end through the sandbox's real filter: the entrypoint records what it
    was given, and what it was given is what the pod would have received."""
    from fleet.sandbox import filter_env

    class FilteringSandbox:
        """`DockerSandbox.wrap`'s filtering, run on this node instead of in docker.

        Docker is not available in CI, but the part that broke is not docker —
        it is `filter_env`, which this uses unchanged.
        """

        id = ""
        name = "filtering"

        def __init__(self, env_allow: tuple[str, ...]) -> None:
            self.env_allow = env_allow

        def wrap(self, cmd, *, cwd, env):
            inner = filter_env(env, self.env_allow)
            # A python that cannot find its own stdlib is not a test of anything.
            inner.setdefault("PATH", "/usr/bin:/bin")
            return list(cmd), inner, cwd

        async def start(self):
            return None

        async def stop(self, *, failed: bool = False):
            return None

        async def logs(self, lines: int = 40) -> str:
            return ""

    make_extract_origin(tmp_path)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    original = loop.extract_harness_factory

    def boxed(run, attempt, wf):
        harness = original(run, attempt, wf)
        harness.forced_sandbox = FilteringSandbox(harness.env_allow)
        return harness

    loop.extract_harness_factory = boxed
    # The sentinel builds the sandbox from config; `sandbox.mode: none` in tests,
    # so the harness is handed a NullSandbox. Swap in the filtering one at the
    # point the harness would receive it.
    real_run = RunnerHarness.run

    async def run_with_box(self, **kwargs):
        kwargs["sandbox"] = getattr(self, "forced_sandbox", None) or kwargs.get("sandbox")
        return await real_run(self, **kwargs)

    RunnerHarness.run = run_with_box  # type: ignore[method-assign]
    try:
        queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
        await loop.admit_queued()
        await loop.wait_idle()
    finally:
        RunnerHarness.run = real_run  # type: ignore[method-assign]

    run_id = queued["runs"][0]["run"]
    attempt = next(a for a in await store.list_attempts() if a.run_id == run_id)
    assert attempt.state is State.DONE, attempt.reason
    doc = await store.run_document(run_id)
    seen = json.loads((Path(doc["artifact"]["path"]) / "facts.json").read_text(encoding="utf-8"))["env"]
    assert seen["MODEL_NAME"] == "test-ic"
    assert seen["MODEL_ENDPOINT"].startswith("http")
    assert seen["EFFORT"] == "low"
    assert seen["FLEET_RUN_ID"] == run_id
    assert seen["FLEET_STAGE"] == "extract"
    assert seen["FLEET_PAGE_CONCURRENCY"] and seen["FLEET_PAGE_CTX"]


# --------------------------------------------------- the data-shaped evidence


def test_data_shaped_evidence_has_a_floor_in_code() -> None:
    """The deploy hazard: `required_evidence` answers [] for a class config does not
    name, and the deployed config.yaml is a file nobody edits when a new class
    ships — so `deliver`'s check would have passed everything on CT 100."""
    from fleet.config import Config

    assert Config().required_evidence("data-shaped") == ["facts.json", "pages/"]
    assert Config().required_evidence("code-shaped") == []  # unchanged: config owns that one


@pytest.mark.parametrize(
    ("present", "missing"),
    [
        # `facts.json` alone is a tautology — the harness already refuses to
        # succeed without it — so `pages/` is the requirement that has teeth.
        (["pages"], "facts.json"),
        (["facts.json"], "pages/"),
    ],
)
async def test_deliver_refuses_an_incomplete_artifact(world, store, present, missing) -> None:
    """`deliver` is the last gate before a submitter is told to collect, and it
    checks the bytes rather than trusting that an earlier stage did.

    A missing `pages/` is the one that matters: `evidence-in-text` is the
    hallucination gate and it passes *with a warning* when there is no text
    layer, so without this check a run whose render produced nothing would
    deliver green with the only gate that catches an invented value skipped."""
    loop, _ = world
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    run_id = queued["runs"][0]["run"]
    run = await store.get_run(run_id)
    attempt = next(a for a in await store.list_attempts() if a.run_id == run_id)

    artifact = Path(loop.cfg.node.workdir) / attempt.id / ".fleet-artifacts"
    artifact.mkdir(parents=True, exist_ok=True)
    for name in present:
        if name.endswith(".json"):
            (artifact / name).write_text('{"facts": []}', encoding="utf-8")
        else:
            (artifact / name).mkdir(exist_ok=True)

    stage = loop.workflow_for(run).stage("deliver")
    assert await loop._stage_deliver(run, attempt, stage, None, None) is False
    refreshed = await store.get_attempt(attempt.id)
    assert refreshed.state is State.PARKED
    assert f"data-shaped evidence missing from the artifact: {missing}" in (refreshed.reason or "")


# ------------------------------------------------- re-queueing a held park (#303)
#
# The four `plan-extract` runs the Opus audit found parked on 2026-09-11 had
# `issue = NULL` by design (#223, "there is no issue to close"), and the only
# path out of a `review:held` park — `requeue_parked` — reads its triggers from
# the run's issue and PR: a hold comment, or the `fleet:fix` label. A subject
# keyed to a document has neither, so `_requeue_trigger` silently returned
# `None` every tick and the run sat parked forever. The path back must be one
# that does not need an issue: the operator's API.


@pytest.fixture
async def parked_client(store, tmp_path):
    """A `plan-extract` run parked on a held gate, behind the real API edge."""
    make_extract_origin(tmp_path)
    cfg = extract_config(tmp_path)
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=str(write_workflows(tmp_path)))
    app = build_app(store, cfg, token=TOKEN, reconcile=loop)
    async with TestClient(TestServer(app)) as c:
        yield c, loop


async def _park_a_subject_run(loop, store) -> tuple[str, str]:
    """Queue one extract run and park it the way `_stage_validate` does."""
    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    run_id = queued["runs"][0]["run"]
    attempt_id = queued["runs"][0]["attempt"]
    run = await store.get_run(run_id)
    attempt = await store.get_attempt(attempt_id)
    await loop._park(run, attempt, "gate schema failed: no facts.json", None, label=HELD_LABEL)
    return run_id, attempt_id


async def test_a_parked_subject_run_re_queues_from_the_api(parked_client, store) -> None:
    """#303: the held park has no issue to comment on — the API is the path back."""
    client, loop = parked_client
    run_id, attempt_id = await _park_a_subject_run(loop, store)

    # The scan still has no surface for this park. That is by design, not a bug:
    # it reads triggers from an issue that does not exist.
    assert await loop.requeue_parked() == 0
    assert len(await store.list_attempts(run_id=run_id)) == 1

    resp = await client.post(
        f"/api/runs/{run_id}/requeue",
        headers=AUTH,
        json={"by": "ops", "findings": "the gate misread page 1; the service is 200A"},
    )
    assert resp.status == 202
    body = await resp.json()
    assert body["ok"] is True and body["key"] == "api:1"

    run = await store.get_run(run_id)
    assert run.state is State.QUEUED
    parked = await store.get_attempt(attempt_id)
    attempts = await store.list_attempts(run_id=run_id)
    assert [a.n for a in attempts] == [1, 2]
    assert attempts[-1].state is State.QUEUED
    assert attempts[-1].branch == parked.branch
    assert attempts[-1].harness == parked.harness

    events = await store.list_run_events(run_id, kind=REQUEUE_EVENT)
    assert len(events) == 1
    assert events[0].payload == {
        "attempt": attempts[-1].id,
        "run": run_id,
        "source": "human",
        "key": "api:1",
        "by": "ops",
        "where": "api",
        "findings": "the gate misread page 1; the service is 200A",
    }


async def test_one_api_request_buys_exactly_one_attempt(parked_client, store) -> None:
    """The same one-key-one-attempt invariant as a hold comment: a second POST on
    the same park is a 409, not a second pod. A re-park is a different attempt
    and therefore a different request."""
    client, loop = parked_client
    run_id, _ = await _park_a_subject_run(loop, store)

    assert (await client.post(f"/api/runs/{run_id}/requeue", headers=AUTH, json={})).status == 202
    again = await client.post(f"/api/runs/{run_id}/requeue", headers=AUTH, json={})
    assert again.status == 409
    # The run is running again, not parked — the first request is what spent it.
    assert "not parked" in (await again.json())["error"]
    assert [a.n for a in await store.list_attempts(run_id=run_id)] == [1, 2]

    # Re-park attempt 2: a new park, a new key, a new request.
    run = await store.get_run(run_id)
    attempt = (await store.list_attempts(run_id=run_id))[-1]
    await loop._park(run, attempt, "held again", None, label=HELD_LABEL)
    assert (await client.post(f"/api/runs/{run_id}/requeue", headers=AUTH, json={})).status == 202
    assert [a.n for a in await store.list_attempts(run_id=run_id)] == [1, 2, 3]


async def test_the_requeue_api_is_admin_only_and_shape_checked(parked_client, store) -> None:
    """Writes stay behind the bearer token; the failure modes are the shapes an
    operator can act on, not 500s."""
    client, loop = parked_client
    run_id, _ = await _park_a_subject_run(loop, store)

    unauthed = await client.post(f"/api/runs/{run_id}/requeue", json={})
    assert unauthed.status == 401

    missing = await client.post("/api/runs/no-such-run/requeue", headers=AUTH, json={})
    assert missing.status == 404

    queued = await loop.queue_subjects(REPO, [SUBJECT], workflow="plan-extract", by="test")
    not_parked = await client.post(f"/api/runs/{queued['runs'][0]['run']}/requeue", headers=AUTH, json={})
    assert not_parked.status == 409
    assert "not parked" in (await not_parked.json())["error"]

    too_long = await client.post(f"/api/runs/{run_id}/requeue", headers=AUTH, json={"findings": "x" * 8001})
    assert too_long.status == 400
    # The 400 did not spend the request: the park is still re-queueable.
    assert (await client.post(f"/api/runs/{run_id}/requeue", headers=AUTH, json={})).status == 202
    assert (await store.run_document(run_id))["artifact"] is None
