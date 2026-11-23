"""#177 — orphan workspaces are never swept.

On 2026-09-05 a daemon OOM-killed mid-attempt (#152) left 102 attempt trees
(39 GB) in `node.workdir`. `Sentinel.cleanup` runs only at the END of a
finished attempt, and a re-queued attempt gets a new id, so the old trees were
nobody's: no startup sweep, no periodic sweep, and the disk gate stayed
withheld for 33 h. These tests pin the three sweep paths that were missing:

* the startup sweep — `daemon.run()` prunes before the first tick, protecting
  the workspaces of attempts currently `running`/`admitted` in the ledger;
* the periodic sweep — reconcile prunes at most every `node.sweep_interval_s`;
* the self-heal — a disk-withheld admission sweeps, re-measures, then decides.

Plus the `node.workdir_max_bytes` gate, which clamps `keep_workspaces` to what
the byte budget allows.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import pytest
from wp2_support import (
    REPO,
    make_attempt,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
    seed_route,
)

from fleet.gitea import FakeGitea
from fleet.model import State
from fleet.sentinel import prune_workspaces

#: Older than the 60 s per-run wall budget in `make_config` — dead, by age.
AGE_S = 3600


def make_tree(root: Path, name: str, *, age_s: int = AGE_S, size: int = 1024 * 1024) -> Path:
    """A fake attempt workspace (clone + `.dsh` home), aged back `age_s` seconds."""
    ws = root / name
    ws.mkdir(parents=True)
    blob = ws / "blob.bin"
    blob.write_bytes(b"x" * size)
    home = root / f"{name}.dsh"
    home.mkdir()
    ts = time.time() - age_s
    for p in (ws, blob, home):
        os.utime(p, (ts, ts))
    return ws


def node_overrides(tmp_path: Path, **node) -> dict:
    base = {"workdir": str(tmp_path / "work"), "keep_workspaces": 3, "disk_max": 0.5}
    base.update(node)
    return base


def make_loop(store, cfg, gitea, tmp_path):
    return make_reconcile(store, cfg, gitea, tmp_path)


# ------------------------------------------------------------------ pure guards


def test_protected_workspaces_covers_clone_home_and_review(tmp_path) -> None:
    from fleet.sentinel import protected_workspaces

    protect = protected_workspaces(tmp_path, ["e70f.2"])
    assert (tmp_path / "e70f.2") in protect
    assert (tmp_path / "e70f.2.dsh") in protect
    for role in (".review", ".adversary", ".verify", ".evidence", ".landing", ".smoke"):
        assert (tmp_path / f"e70f.2{role}") in protect
        assert (tmp_path / f"e70f.2{role}.dsh") in protect
    assert (tmp_path / "other.1") not in protect
    assert protected_workspaces(tmp_path, []) == set()


def test_protected_workspaces_covers_unknown_roles_on_disk(tmp_path) -> None:
    """A role this code has not heard of (`single-review`, from an older deploy) is still the attempt's."""
    from fleet.sentinel import protected_workspaces

    for name in ("e70f.2.single-review", "e70f.2.single-review.dsh", "e70f.20.review", "other.1"):
        (tmp_path / name).mkdir()
    protect = protected_workspaces(tmp_path, ["e70f.2"])
    assert (tmp_path / "e70f.2.single-review") in protect
    assert (tmp_path / "e70f.2.single-review.dsh") in protect
    assert (tmp_path / "e70f.20.review") not in protect  # a different attempt, not a prefix match
    assert (tmp_path / "other.1") not in protect


def test_hyphenated_role_trees_are_prunable(tmp_path) -> None:
    """`<id>.single-review` sat on 100 matched by nothing: neither pruned nor protected (#419)."""
    root = tmp_path / "work"
    make_tree(root, "e70f.2.single-review")
    make_tree(root, "keep.1", age_s=0)
    removed = {p.name for p in prune_workspaces(root, keep=0, min_age_s=60, max_age_s=0)}
    assert removed == {"e70f.2.single-review", "e70f.2.single-review.dsh"}
    assert (root / "keep.1").exists()


def test_prune_session_logs_drops_oldest_to_the_cap(tmp_path) -> None:
    from fleet.sentinel import prune_session_logs

    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "evidence").mkdir()
    (logs / "evidence" / "big.png").write_bytes(b"e" * 5000)  # not a log: never a candidate
    for n, age in enumerate((3000, 2000, 1000, 0), start=1):
        path = logs / f"att{n}.1.jsonl.zstd"
        path.write_bytes(b"z" * 1000)
        os.utime(path, (time.time() - age, time.time() - age))
    assert prune_session_logs(logs, max_bytes=0) == []  # no cap
    removed = prune_session_logs(logs, max_bytes=2500)
    assert [p.name for p in removed] == ["att1.1.jsonl.zstd", "att2.1.jsonl.zstd"]
    assert sorted(p.name for p in logs.iterdir()) == ["att3.1.jsonl.zstd", "att4.1.jsonl.zstd", "evidence"]
    assert (logs / "evidence" / "big.png").exists()
    assert prune_session_logs(tmp_path / "missing", max_bytes=10) == []


def test_prune_session_logs_slims_and_counts_history_archives(tmp_path) -> None:
    """A resumed attempt's archived home keeps its sessions; profiles go, and the archive counts toward the cap."""
    from fleet.sentinel import prune_session_logs, slim_history_homes

    logs = tmp_path / "logs"
    home = logs / "att1.1-history" / "abc123"
    (home / "sessions").mkdir(parents=True)
    (home / "sessions" / "old.jsonl").write_bytes(b"s" * 100)
    (home / "profiles" / "headless" / "node_modules").mkdir(parents=True)
    (home / "profiles" / "headless" / "node_modules" / "big.js").write_bytes(b"j" * 5000)
    (home / "storages").mkdir()
    (home / "cordis.yaml").write_text("x")
    old = time.time() - 5000
    os.utime(logs / "att1.1-history", (old, old))
    fresh = logs / "att2.1.jsonl.zstd"
    fresh.write_bytes(b"z" * 900)

    slimmed = {p.name for p in slim_history_homes(logs)}
    assert slimmed == {"profiles", "storages", "cordis.yaml"}
    assert sorted(p.name for p in home.iterdir()) == ["sessions"]
    assert (home / "sessions" / "old.jsonl").exists()

    # Under the cap now (100 + 900): nothing more goes. Over it: the older archive goes first, whole.
    assert prune_session_logs(logs, max_bytes=1000) == []
    removed = prune_session_logs(logs, max_bytes=950)
    assert [p.name for p in removed] == ["att1.1-history"]
    assert not (logs / "att1.1-history").exists() and fresh.exists()


def test_workdir_usage_counts_attempt_units_not_foreign_dirs(tmp_path) -> None:
    from fleet.sentinel import workdir_usage

    root = tmp_path / "work"
    make_tree(root, "aa.1", size=100)
    make_tree(root, "bb.2", size=200)
    (root / "logs").mkdir()
    (root / "logs" / "aa.1.jsonl.zstd").write_bytes(b"z" * 50)
    (root / ".provisioning-cc.3-ab12cd34").mkdir()
    used, units = workdir_usage(root)
    assert units == 2  # the clone and its .dsh home are one unit
    assert 300 <= used <= 300 + 1024 * 1024  # the blobs, plus directory overhead at most


def test_prune_clamps_keep_to_workdir_max_bytes(tmp_path) -> None:
    """`keep` says 10, the byte budget only affords two attempts — two survive."""
    root = tmp_path / "work"
    root.mkdir()
    for n in range(1, 5):
        make_tree(root, f"att{n}.1", size=1024 * 1024)
    removed = prune_workspaces(root, keep=10, min_age_s=60, max_age_s=10_000, max_bytes=2 * 1024 * 1024)
    left = sorted(p.name for p in root.iterdir())
    assert len(removed) == 4  # two oldest attempt units: clone + .dsh home each
    assert len(left) == 4  # two newest attempt units remain
    # And with no cap at all, `keep=10` would have kept everything.
    for n in range(5, 8):
        make_tree(root, f"att{n}.1", size=1024 * 1024)
    assert prune_workspaces(root, keep=10, min_age_s=60, max_age_s=10_000) == []


def test_status_shows_workdir_usage_next_to_the_disk_gate() -> None:
    from fleet.cli.status import _workdir_line

    health = {
        "workdir": {
            "workdir": "/var/lib/fleet/work",
            "used_bytes": 39 * 1024**3,
            "trees": 102,
            "disk_total_bytes": 60 * 1024**3,
            "disk_used_fraction": 0.65,
            "disk_max": 0.8,
        }
    }
    line = _workdir_line(health)
    assert line is not None
    assert "39G" in line and "60G" in line and "102 trees" in line and "gate 80%" in line
    assert _workdir_line({"workdir": {"workdir": "/x"}}) == " workdir /x — no measurement yet"
    assert _workdir_line({}) is None


# ------------------------------------------------------------------ the sweep


@pytest.mark.parametrize("state", [State.QUEUED, State.ADMITTED, State.RUNNING, State.NEEDS_ANSWER, State.VERIFYING])
async def test_sweep_workspaces_protects_live_attempts(store, tmp_path, state) -> None:
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path))
    await seed_model(store)
    loop = make_loop(store, cfg, FakeGitea(), tmp_path)
    _, attempt = await make_attempt(store)
    await store.update_attempt_state(attempt.id, state)
    work = Path(cfg.node.workdir)
    make_tree(work, attempt.id)  # the live attempt's own tree, aged past the wall budget
    make_tree(work, "deadbeef.7")  # an orphan from a daemon that died mid-attempt
    removed = await loop.sweep_workspaces(force=True, reclaim=True)
    assert Path(work, "deadbeef.7") in {Path(p) for p in removed}
    assert not (work / "deadbeef.7").exists()
    assert not (work / "deadbeef.7.dsh").exists()
    assert (work / attempt.id).exists()
    assert (work / f"{attempt.id}.dsh").exists()


@pytest.mark.parametrize("state", [State.PUSHED, State.CI_WAIT, State.REVIEW, State.MERGED])
async def test_reclaim_sweep_drops_held_attempts_trees(store, tmp_path, state) -> None:
    """A held attempt's clone is reclaimable: its branch is on the forge (#419).

    387 held attempts × ~1.5 GB is what kept 100 over the disk gate with
    nothing running — #349 protected every non-terminal attempt, so the
    disk-withheld self-heal (#177) found nothing it was allowed to remove.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path))
    await seed_model(store)
    loop = make_loop(store, cfg, FakeGitea(), tmp_path)
    _, attempt = await make_attempt(store)
    await store.update_attempt_state(attempt.id, state)
    work = Path(cfg.node.workdir)
    make_tree(work, attempt.id)
    make_tree(work, f"{attempt.id}.review")
    removed = {p.name for p in await loop.sweep_workspaces(force=True, reclaim=True)}
    assert removed == {attempt.id, f"{attempt.id}.dsh", f"{attempt.id}.review", f"{attempt.id}.review.dsh"}
    assert not (work / attempt.id).exists()


async def test_sweep_protects_a_leased_critics_checkout(store, tmp_path) -> None:
    """The attempt sits in `review` while its critic runs; the lease is what says the `.review` tree is live."""
    from fleet.lease import Lease

    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path))
    model = await seed_model(store)
    loop = make_loop(store, cfg, FakeGitea(), tmp_path)
    _, attempt = await make_attempt(store)
    await store.update_attempt_state(attempt.id, State.REVIEW)
    lease = Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s)
    assert await lease.acquire(attempt, model=model, ctx_reserve=2000, state=None) is not None
    work = Path(cfg.node.workdir)
    make_tree(work, f"{attempt.id}.review")
    make_tree(work, "deadbeef.7")
    removed = {p.name for p in await loop.sweep_workspaces(force=True, reclaim=True)}
    assert removed == {"deadbeef.7", "deadbeef.7.dsh"}
    assert (work / f"{attempt.id}.review").exists()
    await lease.release(attempt.id, reason="review done")
    removed = {p.name for p in await loop.sweep_workspaces(force=True, reclaim=True)}
    assert removed == {f"{attempt.id}.review", f"{attempt.id}.review.dsh"}


async def test_sweep_caps_the_session_log_store(store, tmp_path) -> None:
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path, session_logs_max_bytes=2500))
    await seed_model(store)
    loop = make_loop(store, cfg, FakeGitea(), tmp_path)
    logs = Path(cfg.node.workdir) / "logs"
    logs.mkdir(parents=True)
    for n, age in enumerate((3000, 2000, 1000, 0), start=1):
        path = logs / f"att{n}.1.jsonl.zstd"
        path.write_bytes(b"z" * 1000)
        os.utime(path, (time.time() - age, time.time() - age))
    await loop.sweep_workspaces(force=True)
    assert sorted(p.name for p in logs.iterdir()) == ["att3.1.jsonl.zstd", "att4.1.jsonl.zstd"]


async def test_sweep_respects_the_interval(store, tmp_path) -> None:
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path, sweep_interval_s=600))
    await seed_model(store)
    loop = make_loop(store, cfg, FakeGitea(), tmp_path)
    work = Path(cfg.node.workdir)
    make_tree(work, "deadbeef.7")
    assert await loop.sweep_workspaces() == []  # the interval has not elapsed
    assert (work / "deadbeef.7").exists()
    removed = await loop.sweep_workspaces(force=True, reclaim=True)
    assert Path(work, "deadbeef.7") in {Path(p) for p in removed}
    assert not (work / "deadbeef.7").exists()


async def test_forced_sweep_keeps_the_retention_count(store, tmp_path) -> None:
    """The startup sweep (`force`, no `reclaim`) keeps the retention policy.

    It runs on every fleetd restart, and a fleet merge is a restart. When
    `force` implied `keep=0, max_age=0` it deleted every finished attempt's
    tree older than the wall budget — `keep_workspaces: 40` retained nothing
    across a deploy and the `.fleet-artifacts` a submitter collects (#287)
    were gone. Four finished orphans, keep=3: the oldest goes, the newest
    three stay. Only the disk-gate path (`reclaim=True`) takes everything.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path))
    await seed_model(store)
    loop = make_loop(store, cfg, FakeGitea(), tmp_path)
    work = Path(cfg.node.workdir)
    for n in range(1, 5):
        make_tree(work, f"deadbeef.{n}", age_s=AGE_S + n)  # deadbeef.4 is the oldest
    removed = await loop.sweep_workspaces(force=True)
    assert {Path(p) for p in removed} == {Path(work, "deadbeef.4"), Path(work, "deadbeef.4.dsh")}
    for n in (1, 2, 3):
        assert (work / f"deadbeef.{n}").exists()
        assert (work / f"deadbeef.{n}.dsh").exists()


async def test_tick_sweeps_orphan_workspaces(store, tmp_path) -> None:
    """`sweep_interval_s: 0` means every tick — the periodic path runs in `tick()`.

    The periodic sweep *maintains* the retention count (it is not a forced
    reclaim), so it drops orphans beyond `keep_workspaces` (=3 here). Four
    orphans in, the oldest goes, the newest three stay.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path, sweep_interval_s=0))
    await seed_model(store)
    loop = make_loop(store, cfg, FakeGitea(), tmp_path)
    work = Path(cfg.node.workdir)
    for n in range(1, 5):
        make_tree(work, f"deadbeef.{n}", age_s=AGE_S + n)  # deadbeef.4 is the oldest
    await loop.tick()
    assert not (work / "deadbeef.4").exists()
    assert not (work / "deadbeef.4.dsh").exists()
    for n in (1, 2, 3):
        assert (work / f"deadbeef.{n}").exists()


# ------------------------------------------------- the disk-withheld self-heal


async def test_disk_withheld_admission_sweeps_and_remeasures(store, tmp_path, monkeypatch) -> None:
    """Admission held on disk sweeps the workdir, re-measures, then admits."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, node=node_overrides(tmp_path, sweep_interval_s=600))
    await seed_model(store)
    await seed_route(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_loop(store, cfg, gitea, tmp_path)
    _, attempt = await make_attempt(store)
    make_tree(Path(cfg.node.workdir), "deadbeef.7")

    # Over the 0.5 gate, then under it: the sweep is what frees the space.
    readings = [0.9, 0.2]
    monkeypatch.setattr("fleet.admit.disk_usage_fraction", lambda _root: readings.pop(0) if readings else 0.2)
    # The final lease now also reserves provisioning bytes. Model the same
    # reclaimed filesystem there, rather than measuring the developer's disk.
    from collections import namedtuple

    usage = namedtuple("Usage", "total used free")(100 * 1024**3, 20 * 1024**3, 80 * 1024**3)
    monkeypatch.setattr("fleet.reconcile.shutil.disk_usage", lambda _root: usage)

    started = await loop.admit_queued()
    assert [a.id for a in started] == [attempt.id]
    assert not (Path(cfg.node.workdir) / "deadbeef.7").exists()

    # Let the admitted attempt settle so its drive task does not outlive the test.
    task = loop._tasks.get(attempt.id)
    if task is not None:
        await asyncio.wait_for(task, timeout=20)
