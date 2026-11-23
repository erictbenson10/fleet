"""cornerstone/fleet#152 — the daemon must stay bounded, and must stop spinning.

Three separate failures met in one incident on CT 100 (2026-09-05): fleetd
reached 14.6 GB RSS and was OOM-killed roughly every twenty minutes, taking
every in-flight attempt with it; while `deactivating (stop-sigterm)` it issued
tens of Gitea GETs a second; and one attempt (`0fb3.1`, cornerstone/corner#861)
cycled through **59** leases at `n=1` against a per-run budget of 3.

The Gitea half of the leak is tested in `test_gitea_fake.py`; this file covers
the harness buffer, the drain, and the lease-expiry loop.
"""

from __future__ import annotations

import asyncio

import pytest
from wp2_support import REPO, make_attempt, make_config, make_origin, make_reconcile, seed_model, seed_route

from fleet import daemon
from fleet.gitea import FakeGitea
from fleet.harness.dsh import OUTPUT_CAP_BYTES, read_capped, tail_lines
from fleet.lease import Lease
from fleet.model import EventKind, FailureClass, ModelRef, State, Tier
from fleet.store import Store

# ------------------------------------------------- a pod's stdout is bounded


async def _stream_of(payload: bytes) -> asyncio.StreamReader:
    """A StreamReader already holding `payload`, at EOF."""
    reader = asyncio.StreamReader()
    reader.feed_data(payload)
    reader.feed_eof()
    return reader


async def test_pod_output_is_capped_at_the_tail() -> None:
    """8 MiB through the pipe must not become 8 MiB on the daemon's heap.

    `proc.communicate()` buffered every byte a pod ever printed so that
    `parse_markers` and `output_tail` could read the last few thousand
    characters off the end of it. Twelve pods streaming ~1.79M tokens a minute
    each charged their whole transcript to fleetd.
    """
    payload = (b"noise line that a chatty pod prints\n" * 250_000) + b"\nTAIL MARKER\n"
    assert len(payload) > 8 * OUTPUT_CAP_BYTES  # the test is only meaningful if it is big

    kept = await read_capped(await _stream_of(payload))

    assert len(kept) <= OUTPUT_CAP_BYTES
    assert kept.endswith(b"\nTAIL MARKER\n")  # the end, which is the part anything reads
    assert tail_lines(kept.decode()).endswith("TAIL MARKER")


async def test_capped_read_still_returns_short_output_whole() -> None:
    kept = await read_capped(await _stream_of(b"DECLINED: nope\n"))
    assert kept == b"DECLINED: nope\n"


async def test_capped_read_drains_a_real_pipe_without_blocking_the_writer() -> None:
    """The stream is still read to EOF — a pod whose pipe fills up wedges."""
    proc = await asyncio.create_subprocess_exec(
        "python3",
        "-c",
        "import sys\nsys.stdout.write('x' * 4_000_000)\nsys.stdout.write('\\nEND\\n')\n",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    kept = await read_capped(proc.stdout)
    await proc.wait()

    assert proc.returncode == 0  # it finished: nothing blocked on a full pipe
    assert len(kept) <= OUTPUT_CAP_BYTES
    assert kept.endswith(b"\nEND\n")


# --------------------------------------------------------------- draining


@pytest.fixture
async def loop_world(store: Store, tmp_path):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()  # counts every call it serves in `gitea.calls`
    gitea.seed_issue(REPO, 1, "Dead button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop}


async def test_draining_tick_admits_nothing_and_asks_gitea_nothing(loop_world) -> None:
    """`draining` used to stop admission and nothing else.

    The tick went on scanning every repo's labels and opening runs it had
    already decided not to start — Gitea traffic on behalf of a process that is
    on its way out, in the same window fleetd was seen hammering Gitea. The
    stages an in-flight attempt needs to *land* (leases, questions, CI, review)
    still run; there is nothing for them to do here.
    """
    store, loop, gitea = loop_world["store"], loop_world["loop"], loop_world["gitea"]
    await seed_route(store)
    await make_attempt(store, state=State.QUEUED)
    await store.kv_set("draining", True)

    report = await loop.tick()

    assert report.admitted == 0
    assert loop.in_flight == 0
    assert gitea.calls == {}  # not one lookup while draining


async def test_draining_does_not_recover_stranded_admissions(loop_world) -> None:
    """Re-queueing an `admitted` row during a drain is admission by another name."""
    store, loop = loop_world["store"], loop_world["loop"]
    await seed_route(store)
    _run, attempt = await make_attempt(store, state=State.ADMITTED)
    await store.kv_set("draining", True)

    await loop.tick()

    assert (await store.get_attempt(attempt.id)).state is State.ADMITTED


async def test_not_draining_still_recovers_stranded_admissions(loop_world) -> None:
    store, loop = loop_world["store"], loop_world["loop"]
    await seed_route(store)
    _run, attempt = await make_attempt(store, state=State.ADMITTED)

    await loop._recover_stranded_admissions()

    assert (await store.get_attempt(attempt.id)).state is State.QUEUED


async def test_drain_waits_a_tick_between_passes(monkeypatch: pytest.MonkeyPatch, store: Store, tmp_path) -> None:
    """The drain wait was `sleep(0.2)`: five wake-ups a second for the whole timeout."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path, tick_s=5, drain_timeout_s=60)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)

    slept: list[float] = []
    never_lands = asyncio.get_running_loop().create_future()
    loop._tasks["stuck.1"] = asyncio.ensure_future(never_lands)

    real_sleep = asyncio.sleep

    async def fake_wait(tasks, *, timeout, return_when):
        slept.append(timeout)
        assert return_when == asyncio.FIRST_COMPLETED
        if len(slept) >= 3:
            never_lands.set_result(None)
            loop._tasks.clear()  # completion wakes the drain immediately
        await real_sleep(0)
        return ({never_lands}, set()) if never_lands.done() else (set(), set(tasks))

    monkeypatch.setattr(daemon.asyncio, "wait", fake_wait)
    stop = asyncio.Event()
    await daemon.drain(loop, store, cfg, stop)

    never_lands.cancel()
    assert stop.is_set()
    assert slept and all(d == pytest.approx(5, abs=0.5) for d in slept), slept
    assert len(slept) == 3  # three passes, not 15 a second


# ------------------------------------------------- lease expiry is bounded

MODEL = ModelRef(name="test-ic", endpoint="http://model.test:8000/v1", tier=Tier.IC, ctx_tokens=262_144)


async def test_lease_expiry_requeues_once_per_expiry(loop_world) -> None:
    """One expiry, one re-queue — a later tick must not re-queue the same expiry."""
    store, loop = loop_world["store"], loop_world["loop"]
    _run, attempt = await make_attempt(store, state=State.QUEUED)
    await Lease(store, node="fleet-1", ttl_s=-1).acquire(attempt, model=MODEL)

    first = await loop.expire_leases()
    second = await loop.expire_leases()

    assert [a.id for a in first] == [attempt.id]
    assert second == []
    expiries = [e for e in await store.list_events(attempt_id=attempt.id, kind="lease")
                if e.payload.get("action") == "expired"]
    assert len(expiries) == 1


async def test_lease_expiry_loop_parks_at_the_per_run_attempt_budget(loop_world) -> None:
    """`0fb3.1` took 59 leases at n=1 against `budgets.per_run.attempts: 3`.

    A re-queue costs no attempt by design, so nothing bounded it: expire →
    queued → admitted → started → expire, for ever, re-cloning the workspace
    every time. Past the budget, with no pod progress in between, it parks.
    """
    store, loop, cfg = loop_world["store"], loop_world["loop"], loop_world["cfg"]
    cap = cfg.budgets.per_run.attempts
    run, attempt = await make_attempt(store, state=State.QUEUED)
    lease = Lease(store, node="fleet-1", ttl_s=-1)

    for _ in range(cap):
        await store.update_attempt_state(attempt.id, State.QUEUED, reason=None, clear_failure=True)
        await lease.acquire(attempt, model=MODEL)
        await loop.expire_leases()

    final = await store.get_attempt(attempt.id)
    assert final.state is State.PARKED
    assert final.failure_class is FailureClass.INFRA
    assert "no pod progress" in (final.reason or "")
    assert (await store.get_attempt(attempt.id)).n == 1  # it never spent an attempt either


async def test_pod_progress_resets_the_lease_expiry_count(loop_world) -> None:
    """A pod that got somewhere and then lost its lease has earned another go."""
    store, loop, cfg = loop_world["store"], loop_world["loop"], loop_world["cfg"]
    cap = cfg.budgets.per_run.attempts
    _run, attempt = await make_attempt(store, state=State.QUEUED)
    lease = Lease(store, node="fleet-1", ttl_s=-1)

    for _ in range(cap * 2):
        await store.update_attempt_state(attempt.id, State.QUEUED, reason=None, clear_failure=True)
        await lease.acquire(attempt, model=MODEL)
        await store.add_event(attempt.id, EventKind.TOOL_CALL, {"tool": "tests.run", "ok": True})
        await loop.expire_leases()

    assert (await store.get_attempt(attempt.id)).state is State.QUEUED


# ------------------------------------------- one Gitea lookup per issue per tick


async def test_admission_reuses_labels_but_refreshes_closure_before_start(loop_world) -> None:
    """Routing can use the tick cache; the final closure gate must read the forge."""
    store, loop, gitea = loop_world["store"], loop_world["loop"], loop_world["gitea"]
    await seed_route(store)
    await make_attempt(store, state=State.QUEUED)

    try:
        await loop.label_diff()
        started = await loop.admit_queued()
        assert len(started) == 1
        assert gitea.calls.get("list_issues", 0) >= 1
        assert gitea.calls.get("get_issue", 0) == 1  # one fresh pre-admission check, no repeated label reads
    finally:
        await loop.shutdown()


async def test_the_issue_cache_lives_exactly_one_tick(loop_world) -> None:
    """Cached within a tick, dropped at the top of the next — a relabel is seen in `tick_s`."""
    store, loop, gitea = loop_world["store"], loop_world["loop"], loop_world["gitea"]
    await store.kv_set("draining", True)  # keep this tick from starting real work

    first = await loop._get_issue(REPO, 1)
    second = await loop._get_issue(REPO, 1)
    assert first is second
    assert gitea.calls["get_issue"] == 1

    await loop.tick()  # clears the cache
    await loop._get_issue(REPO, 1)
    assert gitea.calls["get_issue"] == 2
