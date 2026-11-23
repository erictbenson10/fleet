"""Storage regressions from the 57-checkout / 116-job admission deadlock."""

import asyncio
import hashlib
from collections import namedtuple
from unittest.mock import AsyncMock

import pytest
from test_extract import world as world  # noqa: F401
from wp2_support import REPO, git, make_attempt, make_config, make_origin, make_reconcile, seed_model

from fleet.extract_storage import ARTIFACTS, MARKER, provision, read_marker, shelve
from fleet.gitea import FakeGitea
from fleet.harness.runner import RunnerHarness
from fleet.model import State


async def test_extract_uses_one_commit_and_no_unrelated_branches(tmp_path):
    origin = make_origin(tmp_path, branch="large-unrelated-branch")
    path = tmp_path / "work" / "abcd.1"
    data = await provision(path, origin=str(origin), branch="extract/document", token=None)
    assert git("rev-list", "--count", "HEAD", cwd=path).strip() == "1"
    assert "large-unrelated-branch" not in git("branch", "-r", cwd=path)
    assert data["sha"] == git("rev-parse", "HEAD", cwd=path).strip()


async def test_shelve_and_resume_keeps_every_artifact_and_pins_old_commit(tmp_path):
    origin = make_origin(tmp_path)
    path = tmp_path / "work" / "abcd.1"
    original = await provision(path, origin=str(origin), branch="extract/document", token=None)
    artifacts = path / ARTIFACTS
    artifacts.mkdir()
    (artifacts / "subject.pdf").write_bytes(b"downloaded original")
    (artifacts / "facts.json").write_text('{"model_output":true}')
    (path / ".venv").mkdir()
    (path / ".venv" / "packages").write_bytes(b"rebuildable" * 1000)
    assert await shelve(path)
    assert {p.name for p in path.iterdir()} == {ARTIFACTS, MARKER}
    assert not await shelve(path), "already shelved is idempotent"
    seed = tmp_path / "seed"
    (seed / "src/thing.py").write_text("VALUE = 2\n")
    git("commit", "-am", "new upstream", cwd=seed)
    git("push", cwd=seed)
    restored = await provision(path, origin=str(origin), branch="extract/document", token=None)
    assert restored == original
    assert (path / "src/thing.py").read_text() == "VALUE = 1\n"
    assert (artifacts / "subject.pdf").read_bytes() == b"downloaded original"
    assert (artifacts / "facts.json").read_text() == '{"model_output":true}'
    assert git("rev-list", "--count", "HEAD", cwd=path).strip() == "1"
    assert await shelve(path), "a restored workspace can be shelved again"


@pytest.mark.parametrize("changed", ["tracked", "commit"])
async def test_unexpected_source_changes_are_not_discarded(tmp_path, changed):
    origin = make_origin(tmp_path)
    path = tmp_path / "work" / "abcd.1"
    await provision(path, origin=str(origin), branch="extract/document", token=None)
    (path / "src/thing.py").write_text("VALUABLE = 2\n")
    if changed == "commit":
        git("commit", "-am", "unexpected source work", cwd=path)
    assert not await shelve(path)
    assert (path / "src/thing.py").read_text() == "VALUABLE = 2\n"
    assert (path / ".git").is_dir()


async def test_interrupted_source_rebuild_recovers_without_losing_artifact(tmp_path, monkeypatch):
    origin = make_origin(tmp_path)
    path = tmp_path / "work" / "abcd.1"
    await provision(path, origin=str(origin), branch="extract/document", token=None)
    (path / ARTIFACTS).mkdir()
    (path / ARTIFACTS / "facts.json").write_text("preserved")
    await shelve(path)
    from pathlib import Path

    rename = Path.rename

    def interrupt(self, target):
        if self.name == ".git":
            raise OSError("interrupted publish")
        return rename(self, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "rename", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            await provision(path, origin=str(origin), branch="extract/document", token=None)
    assert read_marker(path)
    assert not (path / ".git").exists()
    await provision(path, origin=str(origin), branch="extract/document", token=None)
    assert (path / ARTIFACTS / "facts.json").read_text() == "preserved"


async def test_retry_reuses_verified_subject_after_download_url_expires(tmp_path, monkeypatch):
    content = b"original plan bytes"
    digest = hashlib.sha256(content).hexdigest()
    subject = tmp_path / "subject" / digest
    subject.parent.mkdir()
    subject.write_bytes(content)
    harness = RunnerHarness([], subject={"ref": f"sha256:{digest}", "uri": "https://expired.invalid/plan"})
    import httpx

    monkeypatch.setattr(httpx.AsyncClient, "stream", lambda *a, **kw: pytest.fail("retry redownloaded cached subject"))
    assert await harness.fetch_subject(tmp_path) == subject
    assert harness.subject_file == subject


async def test_node_limits_count_provisioning_and_reviews_across_models(store, tmp_path):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    cfg.node.max_active_pods = 2
    model = await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    jobs = [await make_attempt(store, issue=n) for n in (1, 2, 3)]
    for index, (run, attempt) in enumerate(jobs[:2]):
        assert await loop._acquire_model_lease(attempt, run, model, 100, state=None if index else State.RUNNING)
    assert "node pod capacity full" in await loop._local_capacity_reason(jobs[2][1])
    assert await loop._acquire_model_lease(jobs[2][1], jobs[2][0], model, 100) is None
    await loop.lease.release(jobs[0][1].id)
    assert await loop._acquire_model_lease(jobs[2][1], jobs[2][0], model, 100)


async def test_extract_limit_leaves_capacity_for_code_and_review(store, tmp_path):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    cfg.node.max_extract_pods = 1
    model = await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    first_run, first = await make_attempt(store, issue=1, harness="runner")
    _, second = await make_attempt(store, issue=2, harness="runner")
    code_run, code = await make_attempt(store, issue=3)
    assert await loop._acquire_model_lease(first, first_run, model, 100)
    assert "node extraction capacity full" in await loop._local_capacity_reason(second)
    assert await loop._acquire_model_lease(code, code_run, model, 100)


@pytest.mark.parametrize("constrained_disk", ["workdir", "container"])
async def test_disk_headroom_accounts_for_concurrently_starting_workers(
    store, tmp_path, monkeypatch, constrained_disk,
):
    import fleet.reconcile

    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    cfg.node.disk_max = 0.8
    cfg.node.workspace_reserve_bytes = 10
    container_disk = tmp_path / "container-disk"
    container_disk.mkdir()
    cfg.node.storage_paths = [container_disk]
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    model = await seed_model(store)
    jobs = [await make_attempt(store, issue=n) for n in (1, 2)]
    usage = namedtuple("Usage", "total used free")

    def disk_usage(path):
        constrained = (path == container_disk) == (constrained_disk == "container")
        return usage(100, 65, 35) if constrained else usage(100, 10, 90)

    monkeypatch.setattr(fleet.reconcile.shutil, "disk_usage", disk_usage)
    results = await asyncio.gather(*(loop._acquire_model_lease(a, r, model, 100) for r, a in jobs))
    assert sum(result is not None for result in results) == 1
    loser = next(a for (_, a), result in zip(jobs, results, strict=True) if result is None)
    assert "disk headroom" in await loop._local_capacity_reason(loser)
    await loop.lease.release(next(result.id for result in results if result is not None))
    assert not await loop._local_capacity_reason(loser), "released leases return disk reservations"


async def test_disk_gate_sweeps_only_once_per_pass(store, tmp_path, monkeypatch):
    from wp2_support import seed_route

    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    cfg.node.disk_max = 0
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    for n in (1, 2, 3):
        await make_attempt(store, issue=n)
        await seed_route(store, issue=n)
    sweep = AsyncMock(return_value=[])
    monkeypatch.setattr(loop, "sweep_workspaces", sweep)
    assert await loop.admit_queued() == []
    sweep.assert_awaited_once_with(force=True, reclaim=True)


async def test_sweep_only_shelves_queued_unleased_extracts(world, store):
    loop, cfg = world
    result = await loop.queue_subjects(REPO, [{"kind": "document", "ref": "sha256:test"}], workflow="plan-extract")
    attempt = await store.latest_attempt(result["runs"][0]["run"])
    path = cfg.node.workdir / attempt.id
    await provision(path, origin=loop.origin_for(REPO), branch=attempt.branch, token=None)
    await loop.lease.acquire(attempt)
    await store.update_attempt_state(attempt.id, State.QUEUED)
    assert await loop.shelve_queued_extractions() == []
    assert (path / ".git").exists()
    await loop.lease.release(attempt.id)
    assert await loop.shelve_queued_extractions() == [path]
    assert not (path / ".git").exists()


async def test_container_disk_is_an_independent_admission_gate(store, tmp_path, monkeypatch):
    from fleet.admit import Lookups, node_gate

    cfg = make_config(tmp_path)
    cfg.node.disk_max = 0.8
    cfg.node.storage_paths = [tmp_path / "container-disk"]
    model = await seed_model(store)
    monkeypatch.setattr("fleet.admit.disk_usage_fraction", lambda _: 0.95)
    gate = await node_gate(store, cfg, model, lookups=Lookups(disk=lambda: 0.1))
    assert not gate.ok
    assert "container-disk 95% over limit 80%" in gate.reason


async def test_corrupt_cached_subject_is_refetched_instead_of_trusted(tmp_path):
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    content = b"real original"
    digest = hashlib.sha256(content).hexdigest()
    target = tmp_path / "subject" / digest
    target.parent.mkdir()
    target.write_bytes(b"partial earlier download")
    calls = []

    async def serve(request):
        calls.append(request.path)
        return web.Response(body=content)

    app = web.Application()
    app.router.add_get("/plan", serve)
    async with TestServer(app) as server:
        harness = RunnerHarness([], subject={"ref": f"sha256:{digest}", "uri": str(server.make_url("/plan"))})
        assert await harness.fetch_subject(tmp_path) == target
    assert calls == ["/plan"]
    assert target.read_bytes() == content
