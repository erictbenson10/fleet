"""Admission tests. Acceptance §10.3: a lookup that *raises* withholds, and the
reason says so; a probe that cannot run withholds as a truthful, *cached* no —
never a grant (fleet#359)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from fleet.admit import Lookups, admit, node_gate
from fleet.config import Config
from fleet.model import Attempt, ModelRef, Policy, Route, State, Tier
from fleet.store import Store

MODEL = ModelRef(name="Qwen3.8-27B-FP8", endpoint="http://vllm:8002/v1", tier=Tier.IC, ctx_tokens=262144)


def _config(**over) -> Config:
    cfg = Config.model_validate(
        {
            "pg_url": "postgresql://unused",
            "node": {"name": "fleet-1", "disk_max": 0.8, "workdir": "/tmp", "keep_workspaces": 3},
            "model_plane": {
                "kv_pool_tokens": {MODEL.name: 3_160_000},
                "max_seqs": 256,
                "ctx_reserve": {"triage": 131072, "fix": 262144, "review": 262144},
                "probe_interval_s": 120,
            },
            "labels": {"trigger": ["bug"], "skip": ["ui", "blocked"], "risk": []},
            "budgets": {"day": {"ic_tokens": 40_000_000, "review_tokens": 6_000_000}},
        }
    )
    return cfg.model_copy(update=over) if over else cfg


def _lookups(**over) -> Lookups:
    base = {"probe": lambda _m: True, "disk": lambda: 0.10}
    base.update(over)
    return Lookups(**base)


async def _queued(store: Store, issue: int = 1, *, owner: str = "agent") -> Attempt:
    await store.upsert_model(MODEL)
    await store.upsert_route(
        Route(
            repo="cornerstone/corner",
            issue=issue,
            labels_seen=["bug"],
            workflow="bugfix",
            change_class="code-shaped",
            owner=owner,
            required_evidence=["tests-red-green", "build-log"],
            decided_by="triage:rules",
        )
    )
    run = await store.create_run("cornerstone/corner", issue, "bugfix")
    return await store.create_attempt(run.id, branch=f"fix/issue-{issue}")


async def test_happy_path_reserves_the_stage_window(store: Store):
    att = await _queued(store)
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups())
    assert adm.ok and adm.reason == ""
    assert adm.ctx_reserve == 262144

    triage = await admit(store, _config(), att, model=MODEL, stage="triage", lookups=_lookups())
    assert triage.ctx_reserve == 131072


# ------------------------------------------------------------------ acceptance 3


async def test_probe_that_raises_withholds_and_records_the_no(store: Store):
    """§10.3 — an unreachable model plane is 'we do not know', never a grant.

    The no is *truthful*: a probe we could not run is recorded like any probe
    result, so the same unreachable plane costs one probe per interval instead
    of one slow timeout per eligible check (fleet#359)."""

    def boom(_model):
        raise ConnectionError("connection refused")

    att = await _queued(store, 2)
    cfg = _config()
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=boom))
    assert adm.ok is False
    assert adm.reason == f"model probe failed: {MODEL.name}"
    row = await store.get_model(MODEL.name)
    assert row.probe_ok is False and row.probed_at is not None
    # and the cached no holds for the rest of the interval
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=boom))
    assert adm.ok is False


async def test_probe_that_answers_no_is_a_plain_refusal(store: Store):
    att = await _queued(store, 3)
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups(probe=lambda _m: False))
    assert adm.ok is False
    assert adm.reason == f"model probe failed: {MODEL.name}"
    assert not adm.reason.startswith("lookup failed")


@pytest.mark.parametrize("failing", ["labels", "open_pr", "disk"])
async def test_any_raising_lookup_withholds(store: Store, failing: str):
    def boom(*_args):
        raise RuntimeError("upstream is down")

    att = await _queued(store, 4)
    fresh = att.model_copy(update={"branch": None})  # so the open_pr check is reached
    adm = await admit(store, _config(), fresh, model=MODEL, lookups=_lookups(**{failing: boom}))
    assert adm.ok is False
    assert adm.reason.startswith("lookup failed:")


async def test_async_lookups_are_awaited(store: Store):
    async def labels(_repo, _issue):
        return ["bug"]

    async def open_pr(_repo, _issue):
        return False

    async def probe(_model):
        return True

    async def disk():
        return 0.2

    att = await _queued(store, 5)
    adm = await admit(
        store,
        _config(),
        att,
        model=MODEL,
        lookups=Lookups(labels=labels, open_pr=open_pr, probe=probe, disk=disk),
    )
    assert adm.ok


# ------------------------------------------------------------- the ordered gates


async def test_paused_daemon_blocks_everything(store: Store):
    att = await _queued(store, 6)
    await store.kv_set("paused", True)
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups())
    assert adm.ok is False and adm.reason == "daemon paused"


async def _studio_attempt(store: Store):
    await store.upsert_model(MODEL)
    run = await store.create_run(
        "cornerstone/fleet", None, "open-design", subject={"kind": "open-design", "ref": "design:test"}
    )
    return await store.create_attempt(run.id)


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("exception", [False, True])
async def test_studio_pause_exception_is_operator_opt_in(store, enabled, exception):
    cfg = _config()
    cfg.open_design.enabled = enabled
    cfg.open_design.admit_while_paused = exception
    attempt = await _studio_attempt(store)
    await store.kv_set("paused", True)
    gate = await node_gate(store, cfg, MODEL, lookups=_lookups())
    assert not gate.ok and gate.reason == "daemon paused"
    decision = await admit(store, cfg, attempt, model=MODEL, lookups=_lookups(), node=gate)
    assert decision.ok is (enabled and exception)
    assert await store.kv_get("paused") is True
    # The shared cached verdict must still withhold background work.
    background = await _queued(store)
    other = await admit(store, cfg, background, model=MODEL, lookups=_lookups(), node=gate)
    assert not other.ok and other.reason == "daemon paused"


@pytest.mark.parametrize("blocker", ["drain", "attempt", "probe", "disk", "budget", "kv"])
async def test_studio_pause_exception_keeps_other_gates(store, blocker):
    cfg = _config()
    cfg.open_design.enabled = cfg.open_design.admit_while_paused = True
    attempt = await _studio_attempt(store)
    await store.kv_set("paused", True)
    lookups = _lookups()
    if blocker == "drain":
        await store.kv_set("draining", True)
        reason = "daemon draining"
    elif blocker == "attempt":
        attempt.policy = Policy(paused=True)
        reason = "attempt paused"
    elif blocker == "probe":
        lookups = _lookups(probe=lambda _m: False)
        reason = "model probe failed"
    elif blocker == "disk":
        lookups = _lookups(disk=lambda: 0.99)
        reason = "disk "
    elif blocker == "budget":
        await store.add_tokens(attempt.id, 0, 40_000_000)
        reason = "ic daily budget exhausted"
    else:
        cfg.model_plane.kv_pool_tokens = {MODEL.name: 1}
        reason = "KV pool full"
    decision = await admit(store, cfg, attempt, model=MODEL, lookups=lookups)
    assert not decision.ok and decision.reason.startswith(reason)


@pytest.mark.parametrize("mismatch", ["workflow", "repo", "subject", "issue", "stage"])
async def test_studio_pause_exception_never_admits_other_work(store, mismatch):
    cfg = _config()
    cfg.open_design.enabled = cfg.open_design.admit_while_paused = True
    attempt = await _studio_attempt(store)
    run = await store.get_run(attempt.run_id)
    if mismatch == "workflow":
        run.workflow = "plan-extract"
    elif mismatch == "repo":
        run.repo = "cornerstone/corner"
    elif mismatch == "subject":
        run.subject = {"kind": "document"}
    elif mismatch == "issue":
        run.issue = 123
    await store.kv_set("paused", True)
    decision = await admit(
        store, cfg, attempt, model=MODEL, run=run, lookups=_lookups(),
        stage="review" if mismatch == "stage" else "fix",
    )
    assert not decision.ok and decision.reason == "daemon paused"


async def test_missing_route_withholds(store: Store):
    await store.upsert_model(MODEL)
    run = await store.create_run("cornerstone/corner", 7, "bugfix")
    att = await store.create_attempt(run.id)
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups())
    assert adm.ok is False and "no route row" in adm.reason


async def test_human_owned_route_withholds(store: Store):
    att = await _queued(store, 8, owner="human")
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups())
    assert adm.ok is False and adm.reason == "route owner is human"


async def test_skip_label_withholds(store: Store):
    att = await _queued(store, 9)
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups(labels=lambda *_: ["bug", "blocked"]))
    assert adm.ok is False and adm.reason == "skip label: blocked"


async def test_another_open_run_for_the_issue_withholds(store: Store):
    att = await _queued(store, 10)
    # close this run and open a different one on the same issue
    await store.set_run_state(att.run_id, State.PARKED)
    other = await store.create_run("cornerstone/corner", 10, "bugfix")
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups())
    assert adm.ok is False and other.id in adm.reason


async def test_open_agent_pr_blocks_a_first_attempt_but_not_a_continuation(store: Store):
    att = await _queued(store, 11)
    fresh = att.model_copy(update={"branch": None})
    blocked = await admit(store, _config(), fresh, model=MODEL, lookups=_lookups(open_pr=lambda *_: True))
    assert blocked.ok is False and "PR is already open" in blocked.reason

    # the same attempt continuing an existing branch is exactly the case the PR belongs to
    continuing = await admit(store, _config(), att, model=MODEL, lookups=_lookups(open_pr=lambda *_: True))
    assert continuing.ok


async def test_disk_over_limit_withholds(store: Store):
    att = await _queued(store, 12)
    adm = await admit(store, _config(), att, model=MODEL, lookups=_lookups(disk=lambda: 0.94))
    assert adm.ok is False and adm.reason.startswith("disk 94%")


async def test_kv_pool_full_withholds(store: Store):
    att = await _queued(store, 13)
    cfg = _config()
    cfg.model_plane.kv_pool_tokens[MODEL.name] = 262144  # room for exactly one pod
    other = await _queued(store, 14)
    await store.set_lease(other.id, "fleet-1", 90, model=MODEL, ctx_reserve=262144)

    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups())
    assert adm.ok is False and adm.reason.startswith("KV pool full")


async def test_daily_budget_exhaustion_withholds(store: Store):
    att = await _queued(store, 15)
    cfg = _config()
    cfg.budgets.day.ic_tokens = 100
    await store.set_lease(att.id, "fleet-1", 90, model=MODEL, ctx_reserve=1)
    await store.add_tokens(att.id, 200, 0, 0)
    await store.update_attempt_state(att.id, State.QUEUED)

    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups())
    assert adm.ok is False and "daily budget exhausted" in adm.reason


async def test_zero_budget_and_zero_pool_mean_no_ceiling(store: Store):
    att = await _queued(store, 16)
    cfg = _config()
    cfg.budgets.day.ic_tokens = 0
    cfg.model_plane.kv_pool_tokens.clear()
    assert (await admit(store, cfg, att, model=MODEL, lookups=_lookups())).ok


# ---------------------------------------------------------------- probe caching


async def test_probe_result_is_cached_for_the_interval(store: Store):
    calls: list[str] = []

    def probe(model):
        calls.append(model.name)
        return True

    att = await _queued(store, 17)
    cfg = _config()
    assert (await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))).ok
    assert (await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))).ok
    assert calls == [MODEL.name]  # the second admission reused fleet.models.probe_ok

    stale = datetime.now(UTC) - timedelta(seconds=cfg.model_plane.probe_interval_s + 1)
    await store.record_probe(MODEL.name, True, stale)
    assert (await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))).ok
    assert calls == [MODEL.name, MODEL.name]  # stale cache → probed again


async def test_repeated_transport_failures_probe_once_per_interval(store: Store):
    """An offline deployment costs one slow probe per interval, not one per
    eligible check (fleet#359: a stopped deployment re-timed-out every tick)."""
    import httpx

    calls: list[str] = []

    def boom(model):
        calls.append(model.name)
        raise httpx.ConnectError("connection refused")

    att = await _queued(store, 18)
    cfg = _config()
    for _ in range(3):
        adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=boom))
        assert adm.ok is False
    assert calls == [MODEL.name]  # the second and third checks reused the cached no

    row = await store.get_model(MODEL.name)
    assert row.probe_ok is False and row.probed_at is not None

    # after the interval expires, exactly one more probe
    stale = datetime.now(UTC) - timedelta(seconds=cfg.model_plane.probe_interval_s + 1)
    await store.record_probe(MODEL.name, False, stale)
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=boom))
    assert adm.ok is False
    assert calls == [MODEL.name, MODEL.name]


async def test_healthy_probe_then_transport_failure_is_cached(store: Store):
    """A deployment that was fine at boot, then goes offline: the failure lands
    in the ledger instead of staying invisible (fleet#359: the ledger still
    read probe_ok=true at 14:01:44 while every probe timed out)."""
    import httpx

    calls = 0

    def probe(model):
        nonlocal calls
        calls += 1
        if calls == 1:
            return True  # the healthy probe
        raise httpx.ConnectError("connection refused")  # the deployment was stopped

    att = await _queued(store, 19)
    cfg = _config()
    assert (await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))).ok
    assert (await store.get_model(MODEL.name)).probe_ok is True

    stale = datetime.now(UTC) - timedelta(seconds=cfg.model_plane.probe_interval_s + 1)
    await store.record_probe(MODEL.name, True, stale)
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))
    assert adm.ok is False and calls == 2
    row = await store.get_model(MODEL.name)
    assert row.probe_ok is False and row.probed_at is not None
    # the failure is as bounded as the success: no further probes inside the interval
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))
    assert adm.ok is False and calls == 2


async def test_failed_probe_recovers_after_the_interval(store: Store):
    """Recovery is the ordinary expiry: one probe after the interval finds the
    backend back and the deployment is eligible again (fleet#359)."""
    import httpx

    calls = 0

    def probe(model):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("connection refused")
        return True

    att = await _queued(store, 20)
    cfg = _config()
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))
    assert adm.ok is False
    assert (await store.get_model(MODEL.name)).probe_ok is False

    # inside the interval the cached failure holds, even though the backend is back
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))
    assert adm.ok is False and calls == 1

    stale = datetime.now(UTC) - timedelta(seconds=cfg.model_plane.probe_interval_s + 1)
    await store.record_probe(MODEL.name, False, stale)
    assert (await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=probe))).ok
    assert calls == 2
    assert (await store.get_model(MODEL.name)).probe_ok is True


# ------------------------------- the spine helpers admission is assembled from


def test_config_example_loads_and_answers_the_questions_admit_asks(tmp_path, monkeypatch):
    from pathlib import Path as _Path

    from fleet.config import Config, load

    cfg = load(_Path(__file__).resolve().parents[1] / "config.example.yaml")
    assert cfg.model_plane.reserve_for("fix") == 65_536
    assert cfg.model_plane.reserve_for("unknown-stage") == 65_536  # falls back to the fix window
    # Pools are per deployment, from each vLLM's own KV cache report. A lease
    # reserves 65_536 x (1 + 3) = 262_144: six pods per card, twelve in all.
    lease = cfg.model_plane.reserve_for("fix") * (1 + cfg.model_plane.subagent_headroom)
    assert lease == 262_144
    pools = cfg.model_plane.kv_pool_tokens
    assert sum(p // lease for p in pools.values()) == 12
    # Two deployments of one model on identical cards report the same size; a
    # file that says otherwise is quoting a stale boot, not a smaller card.
    assert max(pools.values()) - min(pools.values()) < max(pools.values()) * 0.05
    assert cfg.model_plane.pool_for("never-heard-of-it") == 0
    # `ic` is local vLLM: no ceiling, because a token budget there caps hardware
    # we own rather than money we spend. `review` is paid Opus and keeps one.
    assert cfg.budgets.day_tokens("ic") == 0
    assert cfg.budgets.day_tokens("review") == 6_000_000
    assert cfg.budgets.day_tokens("human") == 0
    # `ui` is agent-owned now; the gate on a UI fix is its screenshot evidence,
    # not the owner. `human-only` is the class that is still forced to a human.
    assert cfg.owner_for("ui") == "agent" and cfg.owner_for("code-shaped") == "agent"
    assert cfg.owner_for("human-only") == "human"
    assert "review-rationale" in cfg.required_evidence("risky-diff")

    # FLEET_PG_URL wins over the file, and FLEET_CONFIG picks the file
    path = tmp_path / "config.yaml"
    path.write_text("pg_url: postgresql://from-file/x\nrepos: [a/b]\n")
    monkeypatch.setenv("FLEET_CONFIG", str(path))
    monkeypatch.setenv("FLEET_PG_URL", "postgresql://from-env/y")
    assert load().pg_url == "postgresql://from-env/y"
    monkeypatch.delenv("FLEET_PG_URL")
    assert load().pg_url == "postgresql://from-file/x"

    with pytest.raises(FileNotFoundError):
        load(tmp_path / "absent.yaml")
    with pytest.raises(Exception):  # noqa: B017 - pydantic ValidationError
        Config.model_validate({"noed_a_typo": 1})


def test_probe_url_normalization_and_disk_fraction():
    from fleet.probe import completions_url, disk_usage_fraction

    assert completions_url("http://vllm:8002") == "http://vllm:8002/v1/chat/completions"
    assert completions_url("http://vllm:8002/v1") == "http://vllm:8002/v1/chat/completions"
    assert completions_url("http://vllm:8002/v1/") == "http://vllm:8002/v1/chat/completions"
    assert completions_url("http://x/v1/chat/completions") == "http://x/v1/chat/completions"

    used = disk_usage_fraction("/tmp/definitely-not-created-yet/deeper")  # walks up to an existing parent
    assert 0.0 < used < 1.0


async def test_probe_model_reads_the_endpoint_and_reports_http_errors():
    import httpx

    from fleet.model import ModelRef as _ModelRef
    from fleet.probe import probe_model

    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["body"] = request.read().decode()
        return httpx.Response(200, json={"id": "cmpl-1", "choices": [{"message": {"content": ""}}]})

    model = _ModelRef(name="q", endpoint="http://vllm:8002")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert await probe_model(model, client=client) is True
    assert seen["url"] == "http://vllm:8002/v1/chat/completions"
    body = json.loads(seen["body"])
    assert body["max_tokens"] == 1 and body["model"] == "q" and body["stream"] is False

    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(503))) as client:
        assert await probe_model(model, client=client) is False

    def boom(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    with pytest.raises(httpx.ConnectError):  # transport failure must propagate, not read as "no"
        async with httpx.AsyncClient(transport=httpx.MockTransport(boom)) as client:
            await probe_model(model, client=client)


async def test_probe_sends_the_served_name_not_the_deployment_row_name():
    """`fleet.models` holds `<group>@<deployment>`; vLLM only knows `<group>`."""
    import httpx

    from fleet.model import ModelRef as _ModelRef
    from fleet.probe import probe_model

    bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.read().decode()))
        return httpx.Response(200, json={"id": "cmpl-1", "choices": []})

    deployment = _ModelRef(
        name="Qwen3.8-27B-FP8@a", group_name="Qwen3.8-27B-FP8", endpoint="http://10.0.3.31:8001/v1"
    )
    plain = _ModelRef(name="Qwen3.8-27B-FP8", endpoint="http://10.0.3.31:8001/v1")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert await probe_model(deployment, client=client) is True
        assert await probe_model(plain, client=client) is True
    # the row name is the ledger key and must never reach the model plane
    assert [b["model"] for b in bodies] == ["Qwen3.8-27B-FP8", "Qwen3.8-27B-FP8"]
    assert deployment.served_name == "Qwen3.8-27B-FP8" and deployment.name == "Qwen3.8-27B-FP8@a"
    assert plain.served_name == "Qwen3.8-27B-FP8"


async def test_notifier_is_a_logging_stub_until_enabled(caplog):
    import logging

    from fleet.config import NtfyConfig
    from fleet.notify import Notifier

    with caplog.at_level(logging.INFO, logger="fleet.notify"):
        assert await Notifier(NtfyConfig(enabled=False)).alert("disk 91%") is False
    assert "ntfy (disabled)" in caplog.text and "disk 91%" in caplog.text

    import httpx

    posted: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        posted["url"] = str(request.url)
        posted["body"] = request.read().decode()
        posted["title"] = request.headers.get("Title")
        return httpx.Response(200)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        n = Notifier(NtfyConfig(enabled=True, url="https://ntfy.sh", topic_alerts="example-alerts"), client=client)
        assert await n.alert("probe down", title="fleet alert") is True
    assert posted["url"] == "https://ntfy.sh/example-alerts"
    assert posted["body"] == "probe down" and posted["title"] == "fleet alert"

    # a failing post must never take the daemon down
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(500))) as client:
        assert await Notifier(NtfyConfig(enabled=True), client=client).question("q") is False


async def test_reserved_deployment_is_withheld_before_probe_even_with_zero_reservation(store: Store):
    att = await _queued(store)
    cfg = _config()
    cfg.model_plane.reserved_deployments = [MODEL.name]
    cfg.model_plane.ctx_reserve = {"fix": 0}
    calls = []
    adm = await admit(store, cfg, att, model=MODEL, lookups=_lookups(probe=lambda model: calls.append(model)))
    assert not adm.ok
    assert "reserved for interactive use" in adm.reason
    assert calls == []
    assert (await store.get_attempt(att.id)).state == State.QUEUED
