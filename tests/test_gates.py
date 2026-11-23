"""The pre-open checklist gates (cornerstone/fleet#201).

Two layers, deliberately:

* the derived gates as pure functions over a fixture `ChangeSet` — this is
  where the heuristics are pinned, because a heuristic that fires on honest
  code is the expensive kind of wrong;
* the same gates through `Reconcile.verify_gates` with a real store, a real git
  workspace and `FakeGitea`, because a gate that is only ever called by its own
  test is a gate the loop does not run.

Every case is drawn from the 2026-09-06 corner sweep the issue cites.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
from wp2_support import REPO, fixing_harness, make_config, make_origin, make_reconcile, seed_model, seed_route

from fleet import checklist as gates
from fleet.gitea import FakeGitea
from fleet.model import EventKind, State
from fleet.store import Store

# --------------------------------------------------------------------- fixtures


def naics_table(rows: int) -> str:
    """A module holding `rows` external code→label pairs, typed inline."""
    body = "\n".join(f'    "{5200 + n}": "Depository credit intermediation {n}",' for n in range(rows))
    return f"NAICS = {{\n{body}\n}}\n"


def gi(changes: gates.ChangeSet, **kw: object) -> gates.GateInput:
    """A `GateInput` around one changeset — the checks read nothing else here."""
    return gates.GateInput(changes=changes, **kw)  # type: ignore[arg-type]


def changeset(**files: str) -> gates.ChangeSet:
    """A `ChangeSet` where every file is both changed and wholly added."""
    paths = tuple(files)
    return gates.ChangeSet(
        paths=paths,
        text=dict(files),
        added={p: tuple(files[p].splitlines()) for p in paths},
    )


# ------------------------------------------------------------------ sourced-data


def test_a_typed_code_table_is_detected_and_a_normal_module_is_not():
    assert gates.code_table_pairs(naics_table(35)) == 35
    # An ordinary module: a handful of internal labels, lowercase keys, and a
    # long prose docstring full of quoted phrases. None of it is a code table.
    ordinary = '''"""A module that quotes "several" things in its docstring."""
STATES = {"open": "Open", "closed": "Closed", "merged": "Merged"}
def label(state: str) -> str:
    return STATES.get(state, "Unknown")
'''
    assert gates.code_table_pairs(ordinary) < gates.CODE_TABLE_MIN_PAIRS
    assert gates.code_table_modules(changeset(**{"ingest/lib/naics.py": naics_table(35)})) == ["ingest/lib/naics.py"]
    assert gates.code_table_modules(changeset(**{"src/app/states.py": ordinary})) == []


def test_sourced_data_refuses_a_table_typed_from_memory():
    ok, why = gates.check_sourced_data(gi(changeset(**{"ingest/lib/naics.py": naics_table(35)})))
    assert not ok
    assert "no data file" in why and "ingest/lib/naics.py" in why


def test_sourced_data_refuses_a_data_file_no_test_opens():
    """corner#1541's real shape: the table exists, and the test repeats it inline."""
    cs = changeset(
        **{
            "ingest/lib/naics.py": naics_table(35),
            "data/naics.csv": "code,label\n5200,Depository\n",
            "tests/test_naics.py": 'from ingest.lib.naics import NAICS\n\ndef test_it():\n    assert NAICS["5200"]\n',
        }
    )
    ok, why = gates.check_sourced_data(gi(cs))
    assert not ok
    assert "naics.csv" in why


def test_sourced_data_passes_when_a_test_reads_the_committed_file():
    cs = changeset(
        **{
            "ingest/lib/naics.py": naics_table(35),
            "data/naics.csv": "code,label\n5200,Depository\n",
            "tests/test_naics.py": (
                "from pathlib import Path\n\n"
                "def test_every_code_comes_from_the_file():\n"
                '    rows = Path("data/naics.csv").read_text().splitlines()\n'
                "    assert len(rows) > 1\n"
            ),
        }
    )
    assert gates.check_sourced_data(gi(cs)) == (True, "")


def test_sourced_data_ignores_a_change_with_no_table_at_all():
    assert gates.check_sourced_data(gi(changeset(**{"src/thing.py": "VALUE = 2\n"}))) == (True, "")


# ------------------------------------------------------------- ask-before-policy


POLICY_MODULE = """def breakeven(rent: float) -> float:
    VACANCY_DEFAULT = 0.10
    opex_rate = 10.0
    return rent * (1 - VACANCY_DEFAULT) - opex_rate
"""


def test_policy_numbers_are_found_in_added_lines_only():
    found = gates.policy_numbers(changeset(**{"mcp/underwriting.py": POLICY_MODULE}))
    assert {name for _, name, _ in found} == {"VACANCY_DEFAULT", "opex_rate"}
    # The same file with nothing added contributes nothing: the gate judges the
    # change, not the module's history.
    untouched = gates.ChangeSet(paths=("mcp/underwriting.py",), text={"mcp/underwriting.py": POLICY_MODULE}, added={})
    assert gates.policy_numbers(untouched) == []


def test_ask_before_policy_refuses_an_invented_default():
    ok, why = gates.check_ask_before_policy(gi(changeset(**{"mcp/underwriting.py": POLICY_MODULE})))
    assert not ok
    assert "VACANCY_DEFAULT=0.10" in why


def test_ask_before_policy_passes_when_the_attempt_asked():
    gi = gates.GateInput(changes=changeset(**{"mcp/underwriting.py": POLICY_MODULE}), asked=True)
    assert gates.check_ask_before_policy(gi) == (True, "")


def test_ask_before_policy_passes_when_the_number_ships_labelled():
    labelled = POLICY_MODULE.replace(
        "    VACANCY_DEFAULT = 0.10\n",
        f"    VACANCY_DEFAULT = 0.10  # {gates.POLICY_PENDING_MARKER}\n",
    )
    assert gates.check_ask_before_policy(gi(changeset(**{"mcp/underwriting.py": labelled}))) == (True, "")


def test_ask_before_policy_ignores_an_ordinary_constant():
    cs = changeset(**{"src/thing.py": "RETRIES = 3\nbuffer_size = 4096\n"})
    assert gates.check_ask_before_policy(gi(cs)) == (True, "")


# --------------------------------------------------------------- algorithm-doc


def test_algorithm_doc_is_required_on_a_scoring_path():
    ok, why = gates.check_algorithm_doc(gi(changeset(**{"mcp/campaign_scoring.py": "WEIGHT = 1\n"})))
    assert not ok
    assert gates.ALGORITHM_DOC_SUFFIX in why


def test_algorithm_doc_is_satisfied_by_a_committed_doc():
    cs = changeset(
        **{
            "mcp/campaign_scoring.py": "WEIGHT = 1\n",
            "docs/CAMPAIGN_SCORING_ALGORITHM.md": "# Stages\n",
        }
    )
    assert gates.check_algorithm_doc(gi(cs)) == (True, "")


def test_algorithm_doc_is_not_required_of_ordinary_code():
    assert gates.check_algorithm_doc(gi(changeset(**{"client/src/Button.tsx": "export const B = 1\n"}))) == (
        True,
        "",
    )


# -------------------------------------------------------------------- supersede


def test_supersede_refuses_an_open_replaced_pr():
    ok, why = gates.check_supersede(gates.GateInput(superseded_prs=(1470, 1485)))
    assert not ok
    assert "#1470" in why and "#1485" in why


def test_supersede_passes_once_the_replaced_prs_are_closed():
    gi = gates.GateInput(superseded_prs=(1470,), closed_prs=(1470,))
    assert gates.check_supersede(gi) == (True, "")


# ---------------------------------------------------------------------- pr-body


@pytest.mark.parametrize(
    "body",
    [
        "Let me check the remaining pieces and then push.",
        "I'll wire the rest of the sensor up next.",
        "Perfect! The tests pass now.",
        "dsh failed twice; retried.",
    ],
)
def test_transcript_bodies_are_refused(body: str):
    assert gates.transcript_markers(body)
    ok, why = gates.validate_pr_body(body)
    assert not ok
    assert "transcript" in why


def test_a_body_missing_the_template_sections_is_refused():
    ok, why = gates.validate_pr_body("refs #1\n\nThe button was dead; it works now.")
    assert not ok
    assert "## Problem" in why


def test_the_rendered_template_validates():
    body = gates.render_pr_body(
        issue=201,
        problem="The report button did nothing.",
        root_cause="The handler was never bound.",
        changes=["client/src/Report.tsx: bind the handler"],
        tests=["client tests: red on master, green on the branch"],
        evidence=["tests-red-green"],
        risks="None: the handler is only reachable from that button.",
    )
    assert gates.validate_pr_body(body) == (True, "")
    assert body.startswith("refs #201")
    for section in gates.PR_BODY_SECTIONS:
        assert section in body


def test_an_empty_template_still_validates_and_says_so():
    """Thin content is a claim a reviewer can push back on; a missing section is not."""
    body = gates.render_pr_body(issue=1)
    assert gates.validate_pr_body(body) == (True, "")
    assert "_None identified._" in body


def test_pr_body_gate_passes_before_a_pr_exists():
    assert gates.check_pr_body(gates.GateInput(pr_body=None)) == (True, "")
    ok, _ = gates.check_pr_body(gates.GateInput(pr_body="Let me open this."))
    assert not ok


# ------------------------------------------------------------ changeset building


def test_added_lines_are_parsed_per_file():
    diff = (
        "diff --git a/a.py b/a.py\n--- a/a.py\n+++ b/a.py\n@@ -0,0 +1 @@\n+X = 1\n"
        "diff --git a/b.py b/b.py\n--- /dev/null\n+++ b/b.py\n@@ -0,0 +2 @@\n+Y = 2\n+Z = 3\n"
    )
    assert gates.added_lines(diff) == {"a.py": ("X = 1",), "b.py": ("Y = 2", "Z = 3")}


async def test_changeset_from_a_real_workspace(tmp_path: Path):
    work = tmp_path / "work"
    work.mkdir()

    def git(*args: str) -> None:
        subprocess.run(["git", *args], cwd=work, check=True, capture_output=True)

    git("init", "-q", "-b", "master")
    git("config", "user.email", "fleet@example.invalid")
    git("config", "user.name", "fleet test")
    (work / "README.md").write_text("base\n", encoding="utf-8")
    git("add", "-A")
    git("commit", "-q", "-m", "base")
    git("checkout", "-q", "-b", "fix/thing")
    (work / "naics.py").write_text(naics_table(21), encoding="utf-8")
    git("add", "-A")
    git("commit", "-q", "-m", "add the table")

    cs = await gates.changeset_from_workspace(work, "master")
    assert cs.paths == ("naics.py",)
    assert gates.code_table_modules(cs) == ["naics.py"]
    assert cs.added["naics.py"][0] == "NAICS = {"
    # A workspace that is gone is an empty changeset, never an exception: the
    # merge stage's re-check is what fails closed.
    with pytest.raises(ValueError, match="workspace unavailable"):
        await gates.changeset_from_workspace(tmp_path / "nope", "master")


# ------------------------------------------------------- through the real loop


def memory_table_harness():
    """A pod that types 24 NAICS rows into a module and calls it done."""
    from fleet.harness.fake import FakeHarness

    return FakeHarness(
        [
            ("touch", "src/naics.py", naics_table(24)),
            ("commit", "add the NAICS table"),
            ("evidence", "tests-red-green", True, "/tmp/tests.log"),
            ("exit", "done", "added the lookup table"),
        ]
    )


@pytest.fixture
async def loop_world(store: Store, tmp_path: Path):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.bot_login = cfg.gitea.bot_login
    gitea.seed_issue(REPO, 1, "Add the NAICS lookup", labels=["bug"])
    return {"store": store, "cfg": cfg, "gitea": gitea, "tmp_path": tmp_path}


async def test_verify_refuses_a_memory_typed_table_and_never_pushes(loop_world) -> None:
    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: memory_table_harness())
    await loop.tick()
    await loop.wait_idle()

    attempts = await store.list_attempts()
    assert attempts[0].state is State.PARKED
    assert gates.GATE_SOURCED_DATA in attempts[0].reason
    assert gitea.prs.get(REPO) in (None, []), "a refused verify never opens a PR"


async def test_verify_records_derived_gates_as_evidence_for_the_merge_recheck(loop_world) -> None:
    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: fixing_harness())
    await loop.tick()
    await loop.wait_idle()

    attempt = (await store.list_attempts())[0]
    recorded = {
        str(e.payload.get("type"))
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=50)
        if e.payload.get("ok")
    }
    assert {gates.GATE_SOURCED_DATA, gates.GATE_ALGORITHM_DOC, gates.GATE_SUPERSEDE} <= recorded
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    assert pr is not None
    assert gates.validate_pr_body(pr.body) == (True, ""), pr.body
    # `pr-body` is recorded from the body that was opened, never from the
    # vacuous pass at verify time — the merge re-check has to mean something.
    body_evidence = [
        e.payload
        for e in await store.list_events(attempt_id=attempt.id, kind=EventKind.EVIDENCE, limit=50)
        if e.payload.get("type") == gates.GATE_PR_BODY
    ]
    assert body_evidence and all("pr" in e for e in body_evidence)
    assert not any(e.get("derived") for e in body_evidence)


async def test_supersede_gate_sees_an_earlier_runs_open_pr(loop_world) -> None:
    """The corner#1470 shape: a second run on the same issue, the first PR still open."""
    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    old_run = await store.create_run(REPO, 1, "bugfix", title="Add the NAICS lookup")
    await store.create_attempt(old_run.id, 1, branch="fix/issue-1-old", harness="fake", node="test-node")
    await gitea.open_or_update_pr(REPO, head="fix/issue-1-old", base="master", title="old", body="refs #1")
    await store.set_run_state(old_run.id, State.PARKED)

    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: fixing_harness())
    await seed_route(store, REPO, 1)
    run = await store.create_run(REPO, 1, "bugfix", title="Add the NAICS lookup")
    attempt = await store.create_attempt(run.id, 1, branch="fix/issue-1-new", harness="fake", node="test-node")

    gi = await loop.gate_input(attempt, None)
    assert gi.superseded_prs, "the earlier run's open PR is what this one supersedes"
    ok, why = gates.check_supersede(gi)
    assert not ok and "#" in why

    await store.add_event(
        attempt.id,
        EventKind.TOOL_CALL,
        {"tool": "gitea.pr.close", "ok": True, "closed_pr": gi.superseded_prs[0]},
    )
    assert gates.check_supersede(await loop.gate_input(attempt, None)) == (True, "")


async def test_missing_checkout_cannot_record_a_derived_gate_pass(loop_world):
    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id, 1)
    with pytest.raises(ValueError, match="workspace unavailable"):
        await loop.gate_input(attempt, None, require_workspace=True)
    assert not await store.list_events(attempt.id, kind=EventKind.EVIDENCE)


@pytest.mark.parametrize("author_workspace", ["current", "stale", "absent"])
async def test_review_refreshes_checklist_from_current_pr_without_touching_author(
    loop_world, author_workspace, monkeypatch,
):
    from types import SimpleNamespace

    from wp2_support import git

    from fleet.workflow import Stage

    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id, 1, branch="fix/checklist")
    seed = tmp_path / "seed"
    git("checkout", "-b", attempt.branch, cwd=seed)
    git("push", "origin", attempt.branch, cwd=seed)
    author = None
    if author_workspace != "absent":
        author = await loop.sentinel_factory().provision(run, attempt, branch=attempt.branch)
    if author_workspace != "current":
        (seed / "README.md").write_text("# Updated documentation\n")
        git("add", "README.md", cwd=seed)
        git("commit", "-m", "advance the PR", cwd=seed)
        git("push", "origin", attempt.branch, cwd=seed)
    pr = await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    stage = Stage(id="verify", gates=[gates.GATE_SOURCED_DATA, "tests-red-green"])
    monkeypatch.setattr(loop, "workflow_for", lambda _: SimpleNamespace(stage=lambda _: stage))

    # The checklist must not hide the real, repairable test evidence gap.
    assert await loop._prepare_review_evidence(run, attempt) == (False, "missing evidence: tests-red-green")
    recorded = await store.list_events(attempt.id, kind=EventKind.EVIDENCE)
    sourced = [e.payload for e in recorded if e.payload.get("type") == gates.GATE_SOURCED_DATA]
    assert len(sourced) == 1 and sourced[0]["ok"] is True
    assert sourced[0]["provenance"]["head_sha"] == pr.head_sha
    if author is not None:
        assert git("rev-parse", "HEAD", cwd=author.path).strip() == author.start_sha
    # The frozen checkout is dropped once read: 650 MB of `.git` per leak on 100 (#419).
    assert not (Path(cfg.node.workdir) / f"{attempt.id}.verify").exists()


async def test_refreshed_checklist_still_rejects_a_new_bad_diff(loop_world, monkeypatch):
    from types import SimpleNamespace

    from wp2_support import git

    from fleet.workflow import Stage

    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id, 1, branch="fix/checklist")
    seed = tmp_path / "seed"
    git("checkout", "-b", attempt.branch, cwd=seed)
    git("push", "origin", attempt.branch, cwd=seed)
    await loop.sentinel_factory().provision(run, attempt, branch=attempt.branch)
    (seed / "src" / "naics.py").write_text(naics_table(24))
    git("add", "src/naics.py", cwd=seed)
    git("commit", "-m", "add an unsourced table", cwd=seed)
    git("push", "origin", attempt.branch, cwd=seed)
    await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    stage = Stage(id="verify", gates=[gates.GATE_SOURCED_DATA])
    monkeypatch.setattr(loop, "workflow_for", lambda _: SimpleNamespace(stage=lambda _: stage))
    ok, why = await loop._prepare_review_evidence(run, attempt)
    assert ok is False
    assert "naics.py" in why
    assert not await store.list_events(attempt.id, kind=EventKind.EVIDENCE)


@pytest.mark.parametrize("verdict", ["clean", "bad-diff"])
async def test_merge_checklist_reads_a_frozen_checkout_when_the_author_tree_is_gone(loop_world, monkeypatch, verdict):
    """#348 parked reviewed PRs with `workspace unavailable for derived checklist`.

    #349 answered by keeping every held attempt's clone alive, which filled the
    node (#419). The merge-time recheck now provisions a `.landing` checkout of
    the PR head for the derived gates — and removes it — so a swept author
    tree is neither a park nor a waived gate.
    """
    from types import SimpleNamespace

    from wp2_support import git

    from fleet.workflow import Stage

    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run = await store.create_run(REPO, 1, "bugfix")
    attempt = await store.create_attempt(run.id, 1, branch="fix/checklist")
    seed = tmp_path / "seed"
    git("checkout", "-b", attempt.branch, cwd=seed)
    if verdict == "bad-diff":
        (seed / "src" / "naics.py").write_text(naics_table(24))
        git("add", "src/naics.py", cwd=seed)
    else:
        (seed / "README.md").write_text("# Documented\n")
        git("add", "README.md", cwd=seed)
    git("commit", "-m", "the change", cwd=seed)
    git("push", "origin", attempt.branch, cwd=seed)
    await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title="Fix", body="refs #1")
    stage = Stage(id="verify", gates=[gates.GATE_SOURCED_DATA])
    monkeypatch.setattr(loop, "workflow_for", lambda _: SimpleNamespace(stage=lambda _: stage))
    work = Path(cfg.node.workdir)
    assert not (work / attempt.id).exists(), "the author's tree went at push"

    ok, why = await loop._require_evidence_complete(run, attempt)
    if verdict == "clean":
        assert (ok, why) == (True, "")
    else:
        assert ok is False and "naics.py" in why
    assert not (work / f"{attempt.id}.landing").exists(), "the frozen checkout is an input, not a workspace"
    assert not (work / f"{attempt.id}.landing.dsh").exists()


async def test_merge_rechecks_edited_pr_body(loop_world):
    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path, harness_factory=lambda a: fixing_harness())
    await loop.tick()
    await loop.wait_idle()
    attempt = (await store.list_attempts())[0]
    run = await store.get_run(attempt.run_id)
    pr = await gitea.get_pr_for_branch(REPO, attempt.branch)
    assert pr is not None
    await gitea.open_or_update_pr(REPO, head=attempt.branch, base="master", title=pr.title, body="lost the evidence")
    ok, why = await loop._require_evidence_complete(run, attempt)
    assert not ok and "pr-body" in why


async def test_retry_keeps_inherited_commit_paths(loop_world):
    store, cfg, gitea, tmp_path = (loop_world[k] for k in ("store", "cfg", "gitea", "tmp_path"))
    loop = make_reconcile(store, cfg, gitea, tmp_path)
    run = await store.create_run(REPO, 1, "bugfix")
    first = await store.create_attempt(run.id, 1)
    second = await store.create_attempt(run.id, 2)
    for attempt, path, ok in [(first, "src/ids.py", True), (second, "README.md", True), (second, "forbidden", False)]:
        await store.add_event(attempt.id, EventKind.TOOL_CALL, {"tool": "git.commit", "ok": ok, "paths": [path]})
    assert await loop._attempt_changed_files(run, second) == ["README.md", "src/ids.py"]
