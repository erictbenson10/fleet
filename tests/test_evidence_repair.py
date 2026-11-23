"""Host-side evidence repair closes gaps before the critic, without a new author."""

from __future__ import annotations

from test_verify_gaps import ci, to_second_attempt
from wp2_support import REPO, critic_harness

from fleet.evidence import MISSING_EVIDENCE_PREFIX
from fleet.model import EventKind, State
from fleet.reconcile import Reconcile

pytest_plugins = ["test_verify_gaps"]


async def test_evidence_only_hold_is_detected() -> None:
    loop = Reconcile.__new__(Reconcile)
    assert loop._is_evidence_only_hold(
        "Held solely because the route's tests-red-green evidence is recorded "
        "as 'Missing, or not bound to the final commit'."
    )
    assert loop._is_evidence_only_hold(f"{MISSING_EVIDENCE_PREFIX}tests-red-green, build-log")
    assert not loop._is_evidence_only_hold("Findings:\n- [BLOCKING] src/x.py:1 — the fix is inverted\nVERDICT: held")


async def test_unavailable_verification_supersedes_an_older_pass(world):
    from fleet.sentinel import Sentinel

    store, loop = world["store"], world["loop"]
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id, branch="fix/verification")
    await loop._record_review_evidence(run, attempt, [], "", verified=True)
    await loop._record_review_evidence(
        run, attempt, [], "checklist inputs unavailable: workspace unavailable", verified=False
    )
    snapshot = await Sentinel(store, world["cfg"])._evidence_snapshot(run)
    assert snapshot["outcome"] == "unavailable"
    assert snapshot["gaps"] == []
    assert "workspace unavailable" in snapshot["reason"]


async def test_repair_that_binds_evidence_keeps_the_critic_from_seeing_gaps(world) -> None:
    store, loop = world["store"], world["loop"]
    seen: list[str] = []

    class Recording:
        name = "recording"

        def __init__(self, inner):
            self.inner = inner

        def attach(self, hooks):
            self.inner.attach(hooks)

        async def run(self, **kw):
            seen.append(kw["task_path"].read_text())
            return await self.inner.run(**kw)

    async def bind(_run, attempt, gaps):
        pr = await world["gitea"].get_pr_for_branch(REPO, attempt.branch)
        from fleet.evidence import provenance

        binding = provenance(world["cfg"].node.workdir / f"{attempt.id}.verify", "master")
        assert pr is not None and binding["head_sha"] == pr.head_sha
        for kind in gaps:
            await store.add_event(
                attempt.id,
                EventKind.EVIDENCE,
                {"type": kind, "ok": True, "provenance": binding},
            )
        return True

    loop.evidence_repair = bind
    loop.critic_factory = lambda a, pod: Recording(critic_harness("approved"))
    second = await to_second_attempt(world)
    await world["loop"].tick()
    await world["loop"].wait_idle()
    await ci(world, second, "success")
    await world["loop"].tick()
    await world["loop"].wait_idle()

    second = await store.get_attempt(second.id)
    assert len(await store.list_attempts(run_id=second.run_id)) == 2
    assert seen, "the critic still ran"
    assert "Evidence gaps recorded by the verifier" not in seen[0]
    verdicts = await store.list_events(attempt_id=second.id, kind=EventKind.VERDICT, limit=5)
    assert verdicts and verdicts[0].payload["verdict"] == "approved"
    assert second.state is not State.PARKED


def test_evidence_hold_classifier_preserves_code_and_unknown_objections():
    loop = Reconcile.__new__(Reconcile)
    assert loop._is_evidence_only_hold(
        "Verdict: HOLD\n- [BLOCKING] Evidence gate — build-log is not bound to the final commit."
    )
    assert not loop._is_evidence_only_hold(
        "- [BLOCKING] Evidence gate — missing evidence\n- [BLOCKING] src/query.py:4 — wrong column"
    )
    assert not loop._is_evidence_only_hold("- [BLOCKING] The implementation silently drops input")
    assert not loop._is_evidence_only_hold("tests-red-green exists but does not exercise this bug")


async def _pushed(world):
    await world["loop"].tick()
    await world["loop"].wait_idle()
    attempt = (await world["store"].list_attempts())[0]
    assert attempt.state is State.CI_WAIT
    run = await world["store"].get_run(attempt.run_id)
    pr = await world["gitea"].get_pr_for_branch(REPO, attempt.branch)
    return run, attempt, next(p for p in world["gitea"].prs[REPO] if p.number == pr.number)


async def test_base_merge_recomputes_derived_gates_from_current_frozen_tree(world):
    from wp2_support import git

    from fleet.workflow import Stage

    run, attempt, pr = await _pushed(world)
    loop, store = world["loop"], world["store"]
    ws = await loop.sentinel_factory().provision(run, attempt, branch=attempt.branch, suffix=".test", update_base=False)
    before = pr.head_sha
    from fleet.evidence import provenance

    old_binding = provenance(ws.path, ws.base)
    await store.add_event(
        attempt.id,
        EventKind.EVIDENCE,
        {
            "type": "tests-red-green",
            "ok": True,
            "provenance": old_binding,
        },
    )
    seed = world["tmp_path"] / "seed"
    (seed / "README.md").write_text("Updated unrelated base documentation\n")
    git("add", "README.md", cwd=seed)
    git("commit", "-m", "move base", cwd=seed)
    git("push", "origin", "master", cwd=seed)
    git("fetch", "origin", cwd=ws.path)
    git("merge", "--no-edit", "origin/master", cwd=ws.path)
    git("push", "origin", attempt.branch, cwd=ws.path)
    pr.head_sha = git("rev-parse", "HEAD", cwd=ws.path).strip()
    assert pr.head_sha != before
    stage = Stage(id="verify", gates=["sourced-data", "tests-red-green"])
    await store.add_event(
        attempt.id,
        EventKind.EVIDENCE,
        {
            "type": "sourced-data",
            "ok": True,
            "derived": True,
            "provenance": {"head_sha": before, "clean": True},
        },
    )
    ok, why = await loop.verify_gates(attempt, None, None, stage=stage, workspace=ws.path, workspace_base=ws.base)
    assert not ok
    assert why == "missing evidence: tests-red-green"
    events = await store.list_events(attempt.id, kind=EventKind.EVIDENCE, limit=20)
    derived = next(e.payload for e in events if e.payload.get("type") == "sourced-data")
    assert derived["provenance"]["head_sha"] == pr.head_sha
    assert derived["provenance"]["tree_sha"] == git("rev-parse", "HEAD^{tree}", cwd=ws.path).strip()
    # The old test record is still old: a base merge cannot relabel it as tested.
    tests = next(e.payload for e in events if e.payload.get("type") == "tests-red-green")
    assert tests["provenance"]["head_sha"] == before


async def test_review_verification_rejects_dirty_or_moved_checkout(world):
    from fleet.workflow import Stage

    run, attempt, pr = await _pushed(world)
    loop = world["loop"]
    ws = await loop.sentinel_factory().provision(run, attempt, branch=attempt.branch, suffix=".test", update_base=False)
    stage = Stage(id="verify", gates=["sourced-data"])
    (ws.path / "README.md").write_text("dirty\n")
    ok, why = await loop.verify_gates(attempt, None, None, stage=stage, workspace=ws.path)
    assert not ok and "dirty" in why
    from wp2_support import git

    git("checkout", "--", "README.md", cwd=ws.path)
    pr.head_sha = "changed-on-forge"
    ok, why = await loop.verify_gates(attempt, None, None, stage=stage, workspace=ws.path)
    assert not ok and "current PR head" in why


async def test_corrected_evidence_hold_receives_independent_review_on_same_commit(world):
    from fleet.model import Verdict

    run, attempt, pr = await _pushed(world)
    loop, store = world["loop"], world["store"]
    await ci(world, attempt, "success")
    await store.add_event(
        attempt.id,
        EventKind.VERDICT,
        {
            "verdict": "held",
            "head_sha": pr.head_sha,
            "evidence_verified": False,
            "reason": "- [BLOCKING] Evidence gate — tests-red-green not bound to the final commit",
        },
    )
    await store.update_attempt_state(attempt.id, State.REVIEW)
    old_head = pr.head_sha
    assert await loop.run_critic(run, attempt) is Verdict.APPROVED
    assert pr.head_sha == old_head
    assert len(await store.list_attempts(run_id=run.id)) == 1
    verdicts = await store.list_events(attempt.id, kind=EventKind.VERDICT, limit=10)
    assert [e.payload["verdict"] for e in verdicts] == ["approved", "held"]
    assert pr.merged


async def test_hold_that_already_saw_verified_evidence_cannot_spin(world):
    from fleet.model import Verdict

    run, attempt, pr = await _pushed(world)
    loop, store = world["loop"], world["store"]
    await store.add_event(
        attempt.id,
        EventKind.VERDICT,
        {
            "verdict": "held",
            "head_sha": pr.head_sha,
            "evidence_verified": True,
            "reason": "- [BLOCKING] Evidence gate — tests-red-green not bound to the final commit",
        },
    )
    await store.update_attempt_state(attempt.id, State.REVIEW)
    assert await loop.run_critic(run, attempt) is Verdict.HELD
    assert not pr.merged
    assert len(await store.list_events(attempt.id, kind=EventKind.VERDICT, limit=10)) == 1


async def test_unrepairable_evidence_hold_does_not_burn_another_author_attempt(world):
    from fleet.model import Verdict

    run, attempt, pr = await _pushed(world)
    loop, store = world["loop"], world["store"]
    await store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": False})
    await loop._record_verdict(
        run,
        attempt,
        Verdict.HELD,
        "- [BLOCKING] Evidence gate — missing evidence: tests-red-green",
        independent=True,
        head_sha=pr.head_sha,
    )
    assert len(await store.list_attempts(run_id=run.id)) == 1
    assert (await store.get_attempt(attempt.id)).state is State.PARKED
    assert not pr.merged


async def test_recovery_is_paused_before_provisioning_or_replaying(world, monkeypatch):
    run, attempt, pr = await _pushed(world)
    loop, store = world["loop"], world["store"]
    await store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": False})
    await store.kv_set("paused", True)

    def forbidden():
        raise AssertionError("paused recovery may not provision a checkout")

    monkeypatch.setattr(loop, "sentinel_factory", forbidden)
    ok, why = await loop._prepare_review_evidence(run, attempt)
    assert not ok and "paused" in why
    assert not pr.merged


async def test_frozen_preparation_exposes_and_repairs_gaps_after_derived_checks(world):
    from fleet.evidence import provenance

    run, attempt, pr = await _pushed(world)
    loop, store = world["loop"], world["store"]
    wf = loop.workflows["bugfix"]
    wf.stage("verify").gates.append("sourced-data")
    await store.add_event(attempt.id, EventKind.EVIDENCE, {"type": "tests-red-green", "ok": False})
    seen = []

    async def bind(_run, repaired, gaps):
        seen.append(gaps)
        ws = world["cfg"].node.workdir / f"{repaired.id}.verify"
        binding = provenance(ws, "master")
        assert binding["head_sha"] == pr.head_sha
        await store.add_event(
            repaired.id,
            EventKind.EVIDENCE,
            {
                "type": "tests-red-green",
                "ok": True,
                "provenance": binding,
            },
        )
        return True

    loop.evidence_repair = bind
    ok, why = await loop._prepare_review_evidence(run, attempt)
    assert ok, why
    assert seen == [["tests-red-green"]]
    assert await loop._require_evidence_complete(run, attempt) == (True, "")
    assert len(await store.list_attempts(run_id=run.id)) == 1
    assert not pr.merged, "repaired evidence alone cannot authorize a merge"


def test_missing_and_unbound_gaps_are_both_repairable():
    from fleet.evidence import evidence_gaps

    assert evidence_gaps("evidence unbound: tests-red-green") == ["tests-red-green"]
    assert evidence_gaps("evidence unbound: tests-red-green; missing evidence: build-log") == [
        "tests-red-green",
        "build-log",
    ]
    assert evidence_gaps("sourced-data: no current workspace provenance") == []
    assert evidence_gaps("evidence unbound: tests-red-green; arbitrary failure") == []
