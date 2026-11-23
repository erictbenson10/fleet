"""The adversarial re-review stage (cornerstone/fleet#199).

One critic pass is not enough for a change that rewrites production
identifiers. corner#1519 passed a critic and a fixer, and only a hand-run prod
count found that `&`/`AND` splitting collapsed every married-couple co-owner
pair. These tests pin the three things that would have caught it: the stage
fires on the risk class, its verdict gates the merge, and an approval with no
counted real-data cohort is not an approval.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from wp2_support import (
    REPO,
    critic_harness,
    fixing_harness,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
)

from fleet.config import Config, RiskPathClass
from fleet.gitea import FakeGitea
from fleet.model import EventKind, Route, State, Verdict
from fleet.reconcile import (
    ADVERSARY_REQUIREMENT,
    ADVERSARY_STAGE_ID,
    ADVERSARY_VERDICT_EVENT,
    ADVISORY_LABEL,
    DEFAULT_MERGE_REQUIRES,
    Reconcile,
    _handler_suffix,
    fallback_workflow,
    matches_risk,
    parse_data_claim,
    parse_verdict,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures"

#: A path class over the file `fixing_harness` actually commits, so an
#: end-to-end run in the testbed repo lands in the adversarial class.
TESTBED_RISK_PATHS = {"by_repo": {REPO: {"id-rewriting": {"paths": ["src/thing.py"], "requires_data": True}}}}


def adversary_harness(verdict: str = "approved", *, data: str | None = "counted 3 of 100 rows — a query") -> object:
    """A scripted adversary pod: a traced table, the DATA line, then the verdict."""
    from fleet.harness.fake import FakeHarness

    body = ["| input | output (PR) | output (master) | assessment |", "| `A & B` | two | one | correct |"]
    if data is not None:
        body.append(f"DATA: {data}")
    body.append(f"VERDICT: {verdict}")
    return FakeHarness([("exit", "done", "\n".join(body))])


def reviewers(critic: object, adversary: object):
    """A `critic_factory` that answers the two review stages differently.

    The two stages are told apart by their prompt, which is the only thing that
    distinguishes them at the pod boundary — and is also exactly what the
    independence check compares.
    """

    def factory(attempt, pod):
        return adversary if "adversary" in (pod.prompt or "") else critic

    return factory


# ------------------------------------------------------------------- config


def test_risk_paths_accepts_a_bare_list_and_a_mapping() -> None:
    cfg = Config.model_validate(
        {
            "risk_paths": {
                "default": {"deploy": ["scripts/deploy*"]},
                "by_repo": {REPO: {"id-rewriting": {"paths": ["src/ids.py"], "requires_data": True}}},
            }
        }
    )
    assert cfg.risk_paths.default["deploy"] == RiskPathClass(paths=["scripts/deploy*"])
    classes = cfg.risk_paths_for(REPO)
    # `by_repo` ADDS to `default`; it never replaces it.
    assert set(classes) == {"deploy", "id-rewriting"}
    assert classes["id-rewriting"].requires_data is True
    assert cfg.risk_paths_for("someone/else")["deploy"].requires_data is False


def test_corner_risk_paths_ship_as_the_default() -> None:
    """#199 names these; a stage that needs a hand-edited config is a stage nobody runs."""
    classes = Config().risk_paths_for("cornerstone/corner")
    assert classes["id-rewriting"].paths == [
        "ingest/ingest/assets/golden_resolver.py",
        "ingest/ingest/lib/resolution.py",
    ]
    assert classes["id-rewriting"].requires_data is True
    assert classes["migration"].paths == ["onto/migrations/"]
    assert Config().risk_paths_for("cornerstone/fleet") == {}


def test_adversary_model_defaults_to_the_review_model() -> None:
    assert Config().models.adversary_group == Config().models.review
    cfg = Config.model_validate({"models": {"adversary": "some-other-model"}})
    assert cfg.models.adversary_group == "some-other-model"


def test_example_config_declares_the_risk_paths() -> None:
    from fleet.config import load

    root = Path(__file__).resolve().parents[1]
    cfg = load(root / "config.example.yaml")
    assert cfg.risk_paths_for("cornerstone/corner")["id-rewriting"].requires_data is True


# ------------------------------------------------------------------ parsing


def test_matches_risk_is_namespace_tolerant() -> None:
    assert matches_risk("migration", ("migration", "auth")) == "migration"
    assert matches_risk("area:auth", ("migration", "auth")) == "auth"
    assert matches_risk("geometry", ("migration", "auth")) is None


def test_parse_data_claim() -> None:
    assert parse_data_claim("DATA: counted 412 of 11803 rows — a query") == "counted"
    assert parse_data_claim("**DATA:** unreachable — no prod access") == "unreachable"
    assert parse_data_claim("I looked at the data.") is None
    # Both claims present is no claim: the pod quoted its brief back.
    assert parse_data_claim("DATA: counted 1\nDATA: unreachable — nope") is None
    # A fenced example is an example, exactly as for the verdict line.
    assert parse_data_claim("as in:\n\n```\nDATA: counted 5 of 5\n```\n\nbut I could not connect.") is None


def test_the_fixture_adversary_comment_parses() -> None:
    text = (FIXTURES / "adversary_comment.md").read_text(encoding="utf-8")
    verdict, reasons = parse_verdict(text)
    assert verdict is Verdict.HELD
    assert parse_data_claim(text) == "counted"
    assert "married couple" in reasons
    assert "output (master)" in reasons  # the traced table survives into the hold


def test_the_adversary_prompt_states_no_data_claim_of_its_own() -> None:
    """The brief is copied into CONTEXT.md; a specimen `DATA:` line would be a claim."""
    text = (Path(__file__).resolve().parents[1] / "prompts" / "adversary.md").read_text(encoding="utf-8")
    assert parse_data_claim(text) is None


# -------------------------------------------------------- workflow plumbing


def test_hyphenated_stage_ids_resolve_to_a_handler() -> None:
    """`adversarial-review` is not an identifier: without this it silently skips."""
    assert _handler_suffix(ADVERSARY_STAGE_ID) == "adversarial_review"
    assert hasattr(Reconcile, f"_stage_{_handler_suffix(ADVERSARY_STAGE_ID)}")


def test_the_stage_sits_between_review_and_merge_everywhere() -> None:
    import yaml

    root = Path(__file__).resolve().parents[1]
    for name in ("bugfix", "feature"):
        ids = [s["id"] for s in yaml.safe_load((root / "workflows" / f"{name}.yaml").read_text())["stages"]]
        assert ids.index("review") < ids.index(ADVERSARY_STAGE_ID) < ids.index("merge"), name
    fb = fallback_workflow().stage_ids()
    assert fb.index("review") < fb.index(ADVERSARY_STAGE_ID) < fb.index("merge")
    assert ADVERSARY_REQUIREMENT in DEFAULT_MERGE_REQUIRES


# ---------------------------------------------------------- stage selection


@pytest.fixture
async def loop_for(store, tmp_path):
    """A reconcile loop, parameterised by config overrides."""

    def build(**overrides):
        make_origin(tmp_path)
        cfg = make_config(tmp_path, **overrides)
        return make_reconcile(store, cfg, FakeGitea(), tmp_path), cfg

    return build


async def test_trigger_fires_on_a_risk_label(loop_for, store) -> None:
    loop, _ = loop_for()
    run = await store.create_run(REPO, 1, "bugfix", title="t")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    route = Route(repo=REPO, issue=1, workflow="bugfix", change_class="risky-diff", risk=["area:auth"])
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert trigger is not None
    assert (trigger.kind, trigger.name) == ("risk", "auth")
    assert trigger.requires_data is False


async def test_trigger_does_not_fire_on_an_ordinary_route(loop_for, store) -> None:
    loop, _ = loop_for()
    run = await store.create_run(REPO, 1, "bugfix", title="t")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    route = Route(repo=REPO, issue=1, workflow="bugfix", change_class="code-shaped", risk=["geometry"])
    assert await loop.adversary_trigger(run, attempt, route) is None


async def test_trigger_fires_on_a_changed_path(loop_for, store) -> None:
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run = await store.create_run(REPO, 1, "bugfix", title="t")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    route = Route(repo=REPO, issue=1, workflow="bugfix", change_class="code-shaped")
    assert await loop.adversary_trigger(run, attempt, route) is None  # nothing committed yet
    await store.add_event(
        attempt.id, EventKind.TOOL_CALL, {"tool": "git.commit", "ok": True, "paths": ["src/thing.py"]}
    )
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert trigger is not None
    assert (trigger.kind, trigger.name, trigger.requires_data) == ("path", "id-rewriting", True)


async def test_a_refused_fenced_path_does_not_trigger_the_stage(loop_for, store) -> None:
    """Fence trips record the paths that never reached a commit (`ok: false`)."""
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run = await store.create_run(REPO, 1, "bugfix", title="t")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    await store.add_event(
        attempt.id, EventKind.TOOL_CALL, {"tool": "git.commit", "ok": False, "paths": ["src/thing.py"]}
    )
    route = Route(repo=REPO, issue=1, workflow="bugfix", change_class="code-shaped")
    assert await loop.adversary_trigger(run, attempt, route) is None


async def test_merge_requirement_is_free_outside_the_class_and_blocks_inside_it(loop_for, store) -> None:
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run = await store.create_run(REPO, 1, "bugfix", title="t")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    ok, why = await loop._require_adversary_approved(run, attempt)
    assert (ok, why) == (True, "")

    await store.upsert_route(
        {"repo": REPO, "issue": 1, "labels_seen": [], "workflow": "bugfix", "change_class": "code-shaped"}
    )
    await store.add_event(
        attempt.id, EventKind.TOOL_CALL, {"tool": "git.commit", "ok": True, "paths": ["src/thing.py"]}
    )
    ok, why = await loop._require_adversary_approved(run, attempt)
    assert ok is False
    assert "requires one" in why

    pr = await loop.gitea.open_or_update_pr(REPO, head="b", base="master", title="fix", body="refs #1")
    # With #342 the open PR's diff is the authoritative path source, so the
    # PR must carry the risky change for the class to keep firing here.
    loop.gitea.set_pr_files(REPO, pr.number, ["src/thing.py"])
    await store.add_event(
        attempt.id, ADVERSARY_VERDICT_EVENT,
        {"verdict": str(Verdict.APPROVED), "independent": True, "head_sha": pr.head_sha},
    )
    assert await loop._require_adversary_approved(run, attempt) == (True, "")
    await loop.gitea.update_branch(REPO, pr.number)
    ok, why = await loop._require_adversary_approved(run, attempt)
    assert not ok and "current PR head" in why


async def test_a_non_independent_adversary_approval_does_not_merge(loop_for, store) -> None:
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run = await store.create_run(REPO, 1, "bugfix", title="t")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    await store.upsert_route(
        {"repo": REPO, "issue": 1, "labels_seen": [], "workflow": "bugfix", "change_class": "code-shaped"}
    )
    await store.add_event(
        attempt.id, EventKind.TOOL_CALL, {"tool": "git.commit", "ok": True, "paths": ["src/thing.py"]}
    )
    await store.add_event(attempt.id, ADVERSARY_VERDICT_EVENT, {"verdict": str(Verdict.APPROVED), "independent": False})
    ok, why = await loop._require_adversary_approved(run, attempt)
    assert ok is False
    assert "not independent" in why


# ------------------------------------------------------------- end to end


async def _run(store, tmp_path, *, critic, adversary, pr_files=None, fail_diff_read=False, **overrides):
    """Drive one issue from the label diff to a merge decision.

    `pr_files`, when given, seeds the PR's diff in the fake — with #342 the
    open PR's merge diff is the authoritative path source for the adversary
    trigger, so a run whose PR is meant to carry the risky change has to say
    what the PR changes. `fail_diff_read` makes that read 502, which is the
    shape a resumed PR takes when the forge's diff endpoint is unwell.
    """
    make_origin(tmp_path)
    cfg = make_config(tmp_path, **overrides)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Owner ids come out wrong", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: fixing_harness(),
        critic_factory=reviewers(critic, adversary),
    )
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts([State.CI_WAIT]))[0]
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    if pr_files is not None:
        gitea.set_pr_files(REPO, pr.number, pr_files)
    if fail_diff_read:
        gitea.fail("pr_changed_files")
    gitea.set_ci(REPO, pr.head_sha, "success", {"fleet-ci": "success"})
    await loop.tick()
    await loop.wait_idle()
    return loop, gitea, await store.get_attempt(attempt.id)


async def test_an_ordinary_change_never_sees_the_adversary(store, tmp_path) -> None:
    """The stage is declared in every workflow and must cost nothing off the risk class."""
    exploding = adversary_harness("held", data=None)
    loop, gitea, attempt = await _run(store, tmp_path, critic=critic_harness("approved"), adversary=exploding)
    assert attempt.state is State.DONE
    assert any(p.merged for p in gitea.prs.get(REPO, []))
    assert not await store.list_events(attempt_id=attempt.id, kind=ADVERSARY_VERDICT_EVENT, limit=5)


async def test_an_approving_adversary_with_a_counted_cohort_merges(store, tmp_path) -> None:
    loop, gitea, attempt = await _run(
        store,
        tmp_path,
        critic=critic_harness("approved"),
        adversary=adversary_harness("approved"),
        pr_files=["src/thing.py"],
        risk_paths=TESTBED_RISK_PATHS,
    )
    events = await store.list_events(attempt_id=attempt.id, kind=ADVERSARY_VERDICT_EVENT, limit=5)
    assert events[0].payload["verdict"] == str(Verdict.APPROVED)
    assert events[0].payload["data"] == "counted"
    assert events[0].payload["trigger_name"] == "id-rewriting"
    assert attempt.state is State.DONE
    assert any(p.merged for p in gitea.prs.get(REPO, []))


async def test_a_held_adversary_sends_the_author_back_in(store, tmp_path) -> None:
    store_, gitea, attempt = await _run(
        store,
        tmp_path,
        critic=critic_harness("approved"),
        adversary=adversary_harness("held"),
        pr_files=["src/thing.py"],
        risk_paths=TESTBED_RISK_PATHS,
    )
    assert attempt.state is State.PARKED
    assert "review held" in (attempt.reason or "")
    assert not any(p.merged for p in gitea.prs.get(REPO, []))
    # The findings become the next attempt's input, like a critic hold.
    attempts = await store.list_attempts()
    assert [a.n for a in attempts] == [1, 2]


async def test_an_uncounted_id_rewrite_is_advisory_and_becomes_a_humans_merge(store, tmp_path) -> None:
    """#199.4: a pod that could not reach data has not done this review."""
    loop, gitea, attempt = await _run(
        store,
        tmp_path,
        critic=critic_harness("approved"),
        adversary=adversary_harness("approved", data="unreachable — the pod has no database"),
        pr_files=["src/thing.py"],
        risk_paths=TESTBED_RISK_PATHS,
    )
    events = await store.list_events(attempt_id=attempt.id, kind=ADVERSARY_VERDICT_EVENT, limit=5)
    assert events[0].payload["verdict"] == str(Verdict.ADVISORY)
    assert events[0].payload["data"] == "unreachable"
    assert attempt.state is State.PARKED
    assert ADVISORY_LABEL in gitea.labels_for(REPO, 1)
    assert not any(p.merged for p in gitea.prs.get(REPO, []))
    route = await store.get_route(REPO, 1)
    assert route.owner == "human"
    assert "no-real-data" in route.decided_by


async def test_a_silent_adversary_is_advisory_not_a_merge(store, tmp_path) -> None:
    """No DATA line at all is not a count, and an approval without one does not gate."""
    loop, gitea, attempt = await _run(
        store,
        tmp_path,
        critic=critic_harness("approved"),
        adversary=adversary_harness("approved", data=None),
        pr_files=["src/thing.py"],
        risk_paths=TESTBED_RISK_PATHS,
    )
    events = await store.list_events(attempt_id=attempt.id, kind=ADVERSARY_VERDICT_EVENT, limit=5)
    assert events[0].payload["verdict"] == str(Verdict.ADVISORY)
    assert not any(p.merged for p in gitea.prs.get(REPO, []))


async def test_the_adversary_verdict_does_not_overwrite_the_critics(store, tmp_path) -> None:
    """`_require_approved` reads the newest VERDICT event: the two must not share a kind."""
    loop, gitea, attempt = await _run(
        store,
        tmp_path,
        critic=critic_harness("approved", "The fix is real."),
        adversary=adversary_harness("held"),
        pr_files=["src/thing.py"],
        risk_paths=TESTBED_RISK_PATHS,
    )
    critic_events = await store.list_events(attempt_id=attempt.id, kind=EventKind.VERDICT, limit=5)
    assert critic_events[0].payload["verdict"] == str(Verdict.APPROVED)


async def test_risk_label_does_not_erase_required_cohort_count(loop_for, store):
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id, 1, branch="b")
    await store.add_event(attempt.id, EventKind.TOOL_CALL,
                         {"tool": "git.commit", "ok": True, "paths": ["src/thing.py"]})
    route = Route(repo=REPO, issue=1, workflow="bugfix", change_class="risky-diff", risk=["security"])
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert trigger.requires_data and trigger.name == "id-rewriting"


# ------------------------------------------- the open PR diff as path source (#342)


async def _run_attempt(store):
    run = await store.create_run(REPO, 1, "bugfix", title="t")
    attempt = await store.create_attempt(run.id, 1, branch="b", harness="fake", node="test-node")
    route = Route(repo=REPO, issue=1, workflow="bugfix", change_class="code-shaped")
    return run, attempt, route


def _seeded_pr(loop, *, files, **files_kw):
    """An open PR for branch `b` whose diff the fake will answer."""
    gitea = loop.gitea
    pr = gitea.seed_pr(REPO, 7, "resumed fix", head_branch="b", base_branch="master")
    if files is not None:
        gitea.set_pr_files(REPO, pr.number, files, **files_kw)
    return pr


async def test_resumed_pr_without_commit_events_is_classified_from_the_pr_diff(loop_for, store) -> None:
    """#342: a resumed PR has no commit events on the run; the diff is the path source."""
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=["client/styles.css", "client/index.html"])
    assert await loop.adversary_trigger(run, attempt, route) is None


async def test_resumed_pr_with_an_inherited_risky_diff_fires_the_exact_class(loop_for, store) -> None:
    """The change an earlier attempt left on the branch is still the PR's change."""
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=["src/thing.py", "client/styles.css"])
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert trigger is not None
    assert (trigger.kind, trigger.name, trigger.requires_data) == ("path", "id-rewriting", True)
    assert "PR #7 diff" in trigger.detail  # the authoritative source is named


async def test_master_merge_history_in_commit_paths_does_not_fire_on_a_clean_pr_diff(loop_for, store) -> None:
    """#342: commit events absorbed from master are not the diff that lands.

    The PR does not carry the risky file (its diff is read as clean), so the
    class must not fire — even though the run's commit events name the path.
    """
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    await store.add_event(
        attempt.id, EventKind.TOOL_CALL,
        {"tool": "git.commit", "ok": True, "paths": ["src/thing.py", "app/query.py"]},
    )
    loop.gitea.seed_pr(REPO, 7, "sql escaping", head_branch="b", base_branch="master")
    assert await loop.adversary_trigger(run, attempt, route) is None


async def test_a_rename_out_of_a_risky_path_still_fires(loop_for, store) -> None:
    """Both sides of a rename are the diff; the old path is the file the change rewrote."""
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=[("src/thing.py", "src/thing_v2.py")])
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert (trigger.kind, trigger.name, trigger.requires_data) == ("path", "id-rewriting", True)
    assert "src/thing.py" in trigger.detail


async def test_a_failed_diff_read_stays_unverified_with_the_strictest_requirement(loop_for, store) -> None:
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=["client/styles.css"])
    loop.gitea.fail("pr_changed_files")
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert trigger is not None
    assert (trigger.kind, trigger.name, trigger.detail) == ("path", "unverified-paths", "changed paths unavailable")
    assert trigger.requires_data is True


async def test_a_failed_diff_read_is_not_a_safe_empty_diff(loop_for, store) -> None:
    """Clean commit paths cannot stand in for a PR diff that failed to read."""
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    await store.add_event(
        attempt.id, EventKind.TOOL_CALL,
        {"tool": "git.commit", "ok": True, "paths": ["docs/notes.md"]},
    )
    _seeded_pr(loop, files=["client/styles.css"])
    loop.gitea.fail("pr_changed_files")
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert (trigger.kind, trigger.name) == ("path", "unverified-paths")
    assert trigger.requires_data is True


async def test_partial_pr_metadata_is_not_a_safe_diff(loop_for, store) -> None:
    """A file count the PR's own metadata does not corroborate is a partial read."""
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=["app/a.py", "app/b.py", "app/c.py"], changed_files=2)
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert (trigger.kind, trigger.name) == ("path", "unverified-paths")


async def test_zero_metadata_with_files_is_not_a_safe_diff(loop_for, store) -> None:
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=["app/a.py"], changed_files=0)
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert (trigger.kind, trigger.name) == ("path", "unverified-paths")


async def test_a_head_move_mid_read_is_not_a_safe_diff(loop_for, store) -> None:
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=["client/styles.css"])
    gitea = loop.gitea
    gitea.pr_files_race = lambda pr: gitea.set_pr_head(REPO, pr.head_branch, "pushed-mid-read")
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert (trigger.kind, trigger.name) == ("path", "unverified-paths")
    assert trigger.requires_data is True


async def test_a_failed_pr_lookup_is_not_a_safe_fallback(loop_for, store) -> None:
    """#342 review: a forge error on the open-PR lookup is not a confirmed absence.

    A resumed PR has no commit events on the run; if the lookup fails, the
    classification cannot fall back to those empty events and let the path
    review disappear. It fails closed as unverified-paths, strictest data.
    """
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    _seeded_pr(loop, files=["src/thing.py"])
    loop.gitea.fail("get_pr_for_branch")
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert trigger is not None
    assert (trigger.kind, trigger.name, trigger.detail) == ("path", "unverified-paths", "changed paths unavailable")
    assert trigger.requires_data is True


async def test_commit_paths_stay_the_source_when_no_open_pr_exists(loop_for, store) -> None:
    """No PR (not yet pushed, or closed): the run's commit events are the fallback."""
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    await store.add_event(
        attempt.id, EventKind.TOOL_CALL,
        {"tool": "git.commit", "ok": True, "paths": ["src/thing.py"]},
    )
    trigger = await loop.adversary_trigger(run, attempt, route)
    assert (trigger.kind, trigger.name) == ("path", "id-rewriting")
    assert "run commit events" in trigger.detail


async def test_a_confirmed_absent_pr_with_no_commit_events_is_not_unverified(loop_for, store) -> None:
    """The fail-closed rule is for lookup *failures*, not a clean "no PR" answer.

    The lookup succeeded and found nothing, so the commit-event fallback
    applies; with no commit events either, there is nothing to classify and
    no unknown to fail over.
    """
    loop, _ = loop_for(risk_paths=TESTBED_RISK_PATHS)
    run, attempt, route = await _run_attempt(store)
    assert await loop.adversary_trigger(run, attempt, route) is None


async def test_a_failed_diff_read_keeps_a_no_data_approval_advisory(store, tmp_path) -> None:
    """#342: a lookup failure classifies unverified, and unverified caps at advisory.

    A no-data adversary verdict must never become an approval merely because
    the PR diff could not be read.
    """
    loop, gitea, attempt = await _run(
        store,
        tmp_path,
        critic=critic_harness("approved"),
        adversary=adversary_harness("approved", data=None),
        pr_files=["client/styles.css"],
        fail_diff_read=True,
        risk_paths=TESTBED_RISK_PATHS,
    )
    events = await store.list_events(attempt_id=attempt.id, kind=ADVERSARY_VERDICT_EVENT, limit=5)
    assert events[0].payload["trigger_name"] == "unverified-paths"
    assert events[0].payload["verdict"] == str(Verdict.ADVISORY)
    assert attempt.state is State.PARKED
    assert not any(p.merged for p in gitea.prs.get(REPO, []))
