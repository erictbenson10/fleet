"""Findings-as-spec, the finding→change gate, the human re-queue, merge-base (#198).

The 2026-09-06 corner sweep is the evidence behind all four: ten held PRs were
recovered by hand because a human fed the critic's findings back to a fixer as
its spec, and because master had moved under every one of those branches.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from wp2_support import (
    REPO,
    critic_harness,
    fixing_harness,
    git,
    make_attempt,
    make_config,
    make_origin,
    make_reconcile,
    origin_for,
    seed_model,
)

from fleet.findings import BLOCKING, NIT, WARN, parse_findings, render_section, unaddressed
from fleet.gitea import FakeGitea
from fleet.lease import Lease
from fleet.model import Policy, State, Verdict
from fleet.reconcile import HELD_LABEL, REQUEUE_EVENT, REQUEUE_LABEL, AdversaryTrigger
from fleet.sentinel import Sentinel

# --------------------------------------------------------------- the parser

HELD_REVIEW = """The change is close but not there.

Findings:
- [BLOCKING] client/src/x.tsx:42 — the button is rendered twice
- [WARN] mcp/tools/foo.py – the error path is swallowed
* **[NIT]** naming: `thing` reads badly
3. [blocking] ingest/lib/resolution.py:117:4 - safe_int eats NaN
[WARNING] the PR body claims a screenshot that is not there

VERDICT: held"""


def test_parse_findings_reads_every_shape_the_critic_writes() -> None:
    """Bullet, number, bold, case, em dash, en dash, hyphen — all one contract."""
    found = parse_findings(HELD_REVIEW)
    assert [f.severity for f in found] == [BLOCKING, WARN, NIT, BLOCKING, WARN]
    assert [f.location for f in found] == [
        "client/src/x.tsx:42",
        "mcp/tools/foo.py",
        "",
        "ingest/lib/resolution.py:117:4",
        "",
    ]
    assert found[0].text == "the button is rendered twice"
    assert found[3].text == "safe_int eats NaN"


def test_prose_is_not_mistaken_for_a_location() -> None:
    """A finding with no `file:line` is recorded without one, never with a wrong one."""
    (finding,) = parse_findings("- [BLOCKING] the migration is not reversible")
    assert finding.location == ""
    assert finding.text == "the migration is not reversible"


def test_only_located_blocking_findings_gate() -> None:
    findings = parse_findings(HELD_REVIEW)
    report = "Fixed the double render in client/src/x.tsx:42."
    assert [f.location for f in unaddressed(findings, report)] == ["ingest/lib/resolution.py:117:4"]
    # The bare file name is naming it as clearly as the full path.
    assert not unaddressed(findings, report + " resolution.py: NaN now returns None.")


def test_a_review_with_no_findings_lines_is_still_rendered_verbatim() -> None:
    """A critic that wrote prose has still said what is wrong."""
    section = "\n".join(render_section("1. The test does not assert the fixed value."))
    assert "## Findings to address" in section
    assert "does not assert the fixed value" in section
    assert render_section("   ") == []


# ------------------------------------------------- the spec reaches the pod


class RecordingHarness:
    """A fixing harness that keeps the `CONTEXT.md` it was given, and its report."""

    name = "recording"

    def __init__(self, seen: list[str], summary: str = "changed the constant") -> None:
        self.seen = seen
        self.inner = fixing_harness()
        self.summary = summary

    def attach(self, hooks) -> None:
        self.inner.attach(hooks)

    async def run(self, **kw):
        self.seen.append(kw["task_path"].read_text())
        result = await self.inner.run(**kw)
        return result.model_copy(update={"summary": self.summary})


def revision_harness(attempt):
    harness = fixing_harness()
    harness.steps[0] = ("touch", "src/thing.py", f"VALUE = {attempt.n + 1}\n")
    return harness


def recording(world, attempt, contexts, **kwargs):
    from wp2_support import with_acceptance_plan
    harness = RecordingHarness(contexts, **kwargs)
    harness.inner = revision_harness(attempt)
    return with_acceptance_plan(harness, world["store"], attempt)


async def _world(store, tmp_path, issue: int = 1):
    """A reconcile loop over one repo with one `bug` issue, on the shipped W1."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, issue, "Dead package report button", body="It does nothing.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=revision_harness,
        critic_factory=lambda a, pod: critic_harness("approved"),
        workflows_dir=str(_workflows_with_gate(tmp_path)),
    )
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop, "tmp_path": tmp_path, "issue": issue}


@pytest.fixture
async def world(store, tmp_path):
    return await _world(store, tmp_path)


#: The repo's own W1, which is what production loads.
W1 = Path(__file__).resolve().parents[1] / "workflows" / "bugfix.yaml"


def _workflows_with_gate(tmp_path):
    """W1 as the repo ships it, copied where this test's loop will load it."""
    src = yaml.safe_load(W1.read_text())
    next(s for s in src["stages"] if s["id"] == "review")["max_holds"] = 3
    out = tmp_path / "workflows"
    out.mkdir(exist_ok=True)
    (out / "bugfix.yaml").write_text(yaml.safe_dump(src), encoding="utf-8")
    return out


async def _green(world) -> None:
    """Push the current attempt through CI green so the critic runs next tick."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()
    await loop.wait_idle()
    attempts = await store.list_attempts([State.CI_WAIT])
    if not attempts:
        return
    pr = await gitea.get_pr_for_branch(REPO, attempts[0].branch)
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})


async def test_the_held_findings_are_the_next_attempts_spec(world) -> None:
    """#198: the pod is handed the findings as a section, not left to find them."""
    contexts: list[str] = []
    world["loop"].harness_factory = lambda a: recording(world, a,
        contexts, summary="fixed client/src/x.tsx:42 and ingest/lib/resolution.py:117:4"
    )
    verdicts = iter([critic_harness("held", HELD_REVIEW), critic_harness("approved", "good now")])
    world["loop"].critic_factory = lambda a, pod: next(verdicts)

    for _ in range(2):
        await _green(world)
        await world["loop"].tick()
        await world["loop"].wait_idle()

    assert "## Findings to address" not in contexts[0]
    spec = contexts[1]
    assert "## Findings to address" in spec
    assert "finding → change" in spec
    assert "[BLOCKING] `client/src/x.tsx:42`" in spec
    assert "Gated (the verify step checks your report names each one)" in spec
    # The verbatim review survives the parse, underneath the section.
    assert "## Reviewer hold (verbatim)" in spec
    assert "the PR body claims a screenshot" in spec


@pytest.mark.parametrize("adversarial", [False, True])
async def test_full_review_survives_restart_and_reaches_the_fix_agent(world, adversarial) -> None:
    store, loop = world["store"], world["loop"]
    await _green(world)
    (attempt,) = await store.list_attempts()
    run = await store.get_run(attempt.run_id)
    # The actionable finding is beyond both the old ledger cap and UI excerpts.
    review = "Verified the earlier changes. " * 320 + "\n- [BLOCKING] src/thing.py:1 — handle the missing value"
    if adversarial:
        await loop._record_adversary(
            run, attempt, Verdict.HELD, review,
            trigger=AdversaryTrigger(kind="risk", name="test", detail="test review"),
            route=None, independent=True,
        )
    else:
        await loop._record_verdict(run, attempt, Verdict.HELD, review, independent=True)

    retry = await store.latest_attempt(run.id)
    assert retry.n == 2
    assert retry.state is State.QUEUED
    assert retry.branch == attempt.branch
    assert retry.harness == attempt.harness

    # Reconstruct the daemon: memory must come from the ledger, not Python state
    # or a successful Gitea comment fetch.
    contexts: list[str] = []
    restarted = make_reconcile(
        store, world["cfg"], world["gitea"], world["tmp_path"],
        harness_factory=lambda a: recording(world, a, contexts, summary="updated unrelated documentation"),
        workflows_dir=str(world["tmp_path"] / "workflows"),
    )
    assert (await restarted._hold_comment(run))[0] == review
    await restarted.tick()
    await restarted.wait_idle()
    assert len(contexts) == 1
    assert "## Task mode: PR revision" in contexts[0]
    assert review in contexts[0]
    assert "## Prior attempts" in contexts[0]
    # Remembering the finding also means enforcing it on the returned fix.
    after = await store.get_attempt(retry.id)
    assert after.state is State.PARKED
    assert "does not address 1 blocking finding(s)" in after.reason
    assert "src/thing.py:1" in after.reason


async def test_review_retry_uses_restored_policy_instead_of_a_stale_review_snapshot(world) -> None:
    store, loop = world["store"], world["loop"]
    run, attempt = await make_attempt(store, state=State.REVIEW)
    stale = attempt.model_copy(update={"policy": Policy(
        tools=["git.diff", "review.verdict"], review_session="old-review", enforce_usage=True, tokens=4000,
    )})
    author_policy = Policy(tools=loop._fix_tools(run.workflow), tokens=900000, wall_s=7200)
    await store.set_policy(attempt.id, author_policy, by="fleet:review-restore")
    await loop._record_verdict(run, stale, Verdict.HELD, "Fix src/thing.py:1", independent=True)
    retry = await store.latest_attempt(run.id)
    assert retry.policy == author_policy
    assert retry.policy.allows("git.commit")
    assert retry.policy.allows("git.push")
    assert retry.policy.allows("tests.run")
    assert retry.policy.review_session is None


async def test_review_retry_preserves_operator_pause_and_limits(world) -> None:
    store, loop = world["store"], world["loop"]
    run, stale = await make_attempt(store, state=State.REVIEW)
    restricted = Policy(paused=True, tools=["git.status"], tokens=123, egress=["restricted.example"])
    await store.set_policy(stale.id, restricted, by="operator")
    await loop._record_verdict(run, stale, Verdict.HELD, "Needs a fix", independent=True)
    assert (await store.latest_attempt(run.id)).policy == restricted


async def test_a_report_that_skips_a_blocking_finding_burns_the_attempt(world) -> None:
    """The gate is what makes the finding→change table a requirement, not advice."""
    store, loop = world["store"], world["loop"]
    contexts: list[str] = []
    loop.harness_factory = lambda a: recording(world, a, contexts, summary="tidied the file up a bit")
    loop.critic_factory = lambda a, pod: critic_harness("held", HELD_REVIEW)

    await _green(world)
    await loop.tick()  # the critic holds attempt 1
    await loop.wait_idle()
    await loop.tick()  # attempt 2 runs and reports nothing about the findings
    await loop.wait_idle()

    attempt2 = next(a for a in await store.list_attempts() if a.n == 2)
    assert attempt2.state is State.PARKED
    assert "does not address 2 blocking finding(s)" in (attempt2.reason or "")
    assert "client/src/x.tsx:42" in (attempt2.reason or "")


async def test_a_report_that_names_every_blocking_finding_passes_verify(world) -> None:
    store, loop = world["store"], world["loop"]
    contexts: list[str] = []
    loop.harness_factory = lambda a: recording(world, a,
        contexts,
        summary=(
            "| finding | change |\n"
            "| client/src/x.tsx:42 | render once |\n"
            "| ingest/lib/resolution.py:117:4 | NaN returns None |"
        ),
    )
    loop.critic_factory = lambda a, pod: critic_harness("held", HELD_REVIEW)

    await _green(world)
    await loop.tick()
    await loop.wait_idle()
    await loop.tick()
    await loop.wait_idle()

    attempt2 = next(a for a in await store.list_attempts() if a.n == 2)
    assert attempt2.state in (State.PUSHED, State.CI_WAIT, State.REVIEW)


# ------------------------------------------------------- the human re-queue


async def _park_held(world) -> None:
    """Drive the run to a `review:held` park (three holds against max_holds 2)."""
    world["loop"].critic_factory = lambda a, pod: critic_harness("held", "1. Not there yet.")
    for _ in range(3):
        await _green(world)
        await world["loop"].tick()
        await world["loop"].wait_idle()
    attempts = await world["store"].list_attempts()
    assert attempts[-1].state is State.PARKED
    assert HELD_LABEL in world["gitea"].labels_for(REPO, world["issue"])


async def test_a_human_hold_comment_buys_exactly_one_more_attempt(world) -> None:
    """#198: after `max_holds` nothing in the loop moves a park — a person can."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _park_held(world)

    gitea.seed_comment(
        REPO, 1, "**Review**: the delist threshold is still off by one.\n\nVERDICT: held", user="operator"
    )
    assert await loop.requeue_parked() == 1

    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2, 3, 4]
    assert attempts[-1].state is State.QUEUED
    assert HELD_LABEL not in gitea.labels_for(REPO, 1)

    # One comment, one attempt: the scan must not re-fire on the same comment.
    assert await loop.requeue_parked() == 0
    assert len(await store.list_attempts()) == 4


async def test_the_human_comment_is_the_re_attempts_spec(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _park_held(world)
    gitea.seed_comment(REPO, 1, "**Review**: the delist threshold is still off by one.", user="operator")
    await loop.requeue_parked()

    hold, source = await loop._hold_comment((await store.list_runs(open_only=False))[0])
    assert "delist threshold" in hold
    assert source == "a human's hold comment"
    assert "## Findings to address" in "\n".join(render_section(hold, source=source))


@pytest.mark.parametrize("login", ["custom-author", "custom-reviewer", "custom-merger",
                                  "bug-fix-agent", "pr-review-prep-agent", "pr-merge-agent"])
async def test_fleets_own_comment_never_re_queues_its_own_park(world, login) -> None:
    """The park comment contains both triggers; answering itself would never stop."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    loop.cfg.gitea.bot_login = "custom-author"
    loop.cfg.gitea.reviewer_login = "custom-reviewer"
    loop.cfg.gitea.merger_login = "custom-merger"
    await _park_held(world)
    # Exactly what `_record_verdict` posts, under the configured bot login.
    gitea.seed_comment(REPO, 1, "Review: **held**\n\n1. Not there yet.\n\nVERDICT: held", user=login)

    assert await loop.requeue_parked() == 0
    assert len(await store.list_attempts()) == 3


async def test_ordinary_conversation_on_a_parked_issue_spends_nothing(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _park_held(world)
    gitea.seed_comment(REPO, 1, "any update on this one?", user="customer")

    assert await loop.requeue_parked() == 0
    assert len(await store.list_attempts()) == 3


async def test_the_fleet_fix_label_buys_one_attempt_and_is_taken_off(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _park_held(world)
    run = (await store.list_runs(open_only=False))[0]
    previous_hold = await loop._hold_comment(run)
    await gitea.set_labels(REPO, 1, add=[REQUEUE_LABEL])

    assert await loop.requeue_parked() == 1
    assert REQUEUE_LABEL not in gitea.labels_for(REPO, 1)
    assert await loop.requeue_parked() == 0
    assert len(await store.list_attempts()) == 4
    assert await loop._hold_comment(run) == previous_hold


async def test_a_second_park_needs_a_second_human_comment(world) -> None:
    """Never loop: the re-queued attempt parking again does not re-fire the trigger."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _park_held(world)
    gitea.seed_comment(REPO, 1, "**Review**: try again please.", user="operator")
    await loop.requeue_parked()

    run = (await store.list_runs(open_only=False))[0]
    attempt = (await store.list_attempts([State.QUEUED]))[0]
    await loop._park(run, attempt, "held again", None, label=HELD_LABEL)

    assert await loop.requeue_parked() == 0
    gitea.seed_comment(REPO, 1, "**Review**: and once more, this is the last one.", user="operator")
    assert await loop.requeue_parked() == 1


async def test_a_park_that_was_not_held_is_left_alone(world) -> None:
    """`review:advisory` parks are a different conversation; a hold comment on one
    must not spend a pod."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    from fleet.reconcile import ADVISORY_LABEL

    await _green(world)
    run = (await store.list_runs(open_only=False))[0]
    attempt = (await store.list_attempts())[0]
    await loop._park(run, attempt, "review advisory", None, label=ADVISORY_LABEL)
    gitea.seed_comment(REPO, 1, "**Review**: please have another go.", user="operator")

    assert await loop.requeue_parked() == 0


async def test_a_hold_comment_on_the_pr_re_queues_too(store, tmp_path) -> None:
    """The reviewer usually writes on the PR, not on the issue — and in Gitea the
    PR is numbered separately from the issue it refs."""
    world = await _world(store, tmp_path, issue=7)
    gitea, loop = world["gitea"], world["loop"]
    await _park_held(world)
    attempt = (await store.list_attempts())[-1]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    assert pr is not None and pr.number != 7
    gitea.seed_comment(REPO, pr.number, "**Review**: the test still asserts nothing.", user="operator")

    assert await loop.requeue_parked() == 1
    assert (await store.list_attempts())[-1].state is State.QUEUED


async def test_the_requeue_is_on_the_ledger(world) -> None:
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await _park_held(world)
    comment = gitea.seed_comment(REPO, 1, "**Review**: once more.", user="operator")
    await loop.requeue_parked()

    run = (await store.list_runs(open_only=False))[0]
    events = await store.list_run_events(run.id, kind=REQUEUE_EVENT)
    assert len(events) == 1
    assert events[0].payload["source"] == "human"
    assert events[0].payload["key"] == f"comment:{comment.id}"
    assert events[0].payload["by"] == "operator"


# --------------------------------------------------------- merge base first


async def test_a_re_attempt_merges_the_base_branch_before_the_pod_starts(store, tmp_path) -> None:
    """#198: master moved under every held corner PR; without this the re-run's CI
    is red for reasons the pod never touched."""
    branch = "fix/issue-1-old"
    origin = make_origin(tmp_path, branch=branch)
    cfg = make_config(tmp_path)
    sentinel = Sentinel(
        store,
        cfg,
        lease=Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s),
        node="test-node",
        origin_for=origin_for(tmp_path),
    )
    run, attempt = await make_attempt(store, branch=branch)

    # master moves under the branch, exactly as it did on 2026-09-06.
    work = tmp_path / "mover"
    git("clone", str(origin), str(work), cwd=tmp_path)
    git("config", "user.email", "mover@fleet.test", cwd=work)
    git("config", "user.name", "mover", cwd=work)
    (work / "COVERAGE_RATCHET").write_text("80\n", encoding="utf-8")
    git("add", "-A", cwd=work)
    git("commit", "-m", "raise the coverage ratchet", cwd=work)
    git("push", "origin", "master", cwd=work)

    ws = await sentinel.provision(run, attempt, branch=branch)

    assert ws.continued
    assert ws.base_merge is not None and ws.base_merge["merged"] and ws.base_merge["pushed"]
    assert (ws.path / "COVERAGE_RATCHET").exists()
    # …and the merge is on the remote, so CI runs against it.
    git("fetch", "origin", cwd=work)
    merged = git("log", "--oneline", f"origin/{branch}", cwd=work)
    assert "raise the coverage ratchet" in merged


async def test_a_fresh_branch_is_not_merged_into_anything(store, tmp_path) -> None:
    """The step is for re-attempts; attempt 1 cuts from the base and starts."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    sentinel = Sentinel(store, cfg, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)

    ws = await sentinel.provision(run, attempt, branch=attempt.branch)

    assert not ws.continued
    assert ws.base_merge is None


async def test_a_conflicting_base_leaves_the_branch_alone(store, tmp_path) -> None:
    """Resolving someone else's conflict is work, and work belongs to the pod."""
    branch = "fix/issue-1-old"
    origin = make_origin(tmp_path, branch=branch)
    cfg = make_config(tmp_path)
    sentinel = Sentinel(store, cfg, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store, branch=branch)

    work = tmp_path / "mover"
    git("clone", str(origin), str(work), cwd=tmp_path)
    git("config", "user.email", "mover@fleet.test", cwd=work)
    git("config", "user.name", "mover", cwd=work)
    (work / "src" / "earlier.py").write_text("EARLIER = 'something else'\n", encoding="utf-8")
    git("add", "-A", cwd=work)
    git("commit", "-m", "master writes the same file", cwd=work)
    git("push", "origin", "master", cwd=work)

    ws = await sentinel.provision(run, attempt, branch=branch)

    assert (ws.path / "src" / "earlier.py").read_text() == "EARLIER = True\n"
    assert ws.base_merge is not None
    assert ws.base_merge["conflict"] is True
    assert ws.base_merge["merged"] is False


async def test_explicit_requeue_preserves_an_operator_pause(world):
    store, loop, gitea = world["store"], world["loop"], world["gitea"]
    await _park_held(world)
    run = (await store.list_runs(open_only=False))[0]
    attempt = await store.latest_attempt(run.id)
    await store.set_policy(attempt.id, attempt.policy.model_copy(update={"paused": True}), by="operator")
    gitea.seed_comment(REPO, 1, "**Review**: fix the remaining boundary case", user="operator")
    assert await loop.requeue_parked() == 0
    assert (await store.latest_attempt(run.id)).id == attempt.id
    assert (await store.get_policy(attempt.id)).paused
