"""WP-C7: the `consolidate` originator, its detector, and the gate that makes it safe.

Three things are under test and they fail in different ways:

* `detect` is pure, so it is tested against fixture trees written by hand — no
  Postgres, no git, no clone. The oracle is `cornerstone/corner`'s real
  `campaign_scoring` fork (corner#1530), reproduced here in miniature.
* `ConsolidateOriginator.produce` is tested with `params.root` pointing at a
  fixture, which is the same short-circuit an operator uses to run it against a
  checkout by hand.
* `tests-green-unmodified` is a *ledger* gate, so it needs the real store and
  real `tool.call` rows. Those tests use the `store` fixture.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from wp2_support import make_attempt, make_config, seed_route

from fleet.config import AutomationConfig
from fleet.model import EventKind
from fleet.originators import load_originator
from fleet.originators.base import OriginateContext
from fleet.originators.consolidate import (
    DEFAULT_MIN_STATEMENTS,
    ConsolidateOriginator,
    detect,
    is_excluded,
    normalise_ts,
    undocumented_helpers,
)
from fleet.reconcile import is_test_path
from fleet.workflow import load_workflow

# --------------------------------------------------------------------- fixtures

#: A helper long enough to clear `min_statements`, written twice with different
#: names — the shape corner#1530 has after a year of independent drift.
SCORER_A = """
import math


def score_components(rows, weights):
    total = 0.0
    for row in rows:
        weight = weights.get(row.kind, 0.0)
        total += weight * row.value
    if total > 100.0:
        total = 100.0
    return round(total, 2)
"""

SCORER_B = """
import math


def score_components(records, factors):
    accumulator = 0.0
    for record in records:
        factor = factors.get(record.sort, 1.0)
        accumulator += factor * record.amount
    if accumulator > 250.0:
        accumulator = 250.0
    return round(accumulator, 4)
"""

#: Three statements: below the floor, and therefore never fingerprinted.
TINY = """
def tiny(a, b):
    total = a + b
    total = total * 2
    return total
"""

TS_A = """
export function summarise(rows: Row[]): Summary {
  const totals = new Map<string, number>();
  for (const row of rows) {
    const key = row.kind;
    const prior = totals.get(key) ?? 0;
    totals.set(key, prior + row.value);
  }
  const out: Summary = { kinds: [], total: 0 };
  for (const [kind, value] of totals) {
    out.kinds.push(kind);
    out.total += value;
  }
  return out;
}
"""

TS_B = """
export function collapse(records: Record[]): Rollup {
  const sums = new Map<string, number>();
  for (const record of records) {
    const bucket = record.sort;
    const before = sums.get(bucket) ?? 0;
    sums.set(bucket, before + record.amount);
  }
  const result: Rollup = { kinds: [], total: 0 };
  for (const [bucket, amount] of sums) {
    result.kinds.push(bucket);
    result.total += amount;
  }
  return result;
}
"""


def write(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    """A miniature corner: an ingest/mcp python fork plus a client TS fork."""
    root = tmp_path / "repo"
    write(root, "ingest/ingest/lib/campaign_scoring.py", SCORER_A)
    write(root, "mcp/tools/campaign_scoring.py", SCORER_B)
    write(root, "client/src/features/a.ts", TS_A)
    write(root, "client/src/features/b.ts", TS_B)
    return root


# ---------------------------------------------------------------- the detector


def test_detect_finds_an_exact_duplicate_pair(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    write(root, "ingest/ingest/lib/one.py", SCORER_A)
    write(root, "mcp/tools/two.py", SCORER_A)
    groups = detect(root)
    assert len(groups) == 1
    assert groups[0].files == ("ingest/ingest/lib/one.py", "mcp/tools/two.py")
    assert [o.symbol for o in groups[0].occurrences] == ["score_components", "score_components"]


def test_detect_groups_the_renamed_identifier_variant(tree: Path) -> None:
    """Names, constants and attribute spellings are normalised away (§5.7)."""
    python = [g for g in detect(tree) if g.language == "python"]
    assert len(python) == 1
    assert python[0].files == ("ingest/ingest/lib/campaign_scoring.py", "mcp/tools/campaign_scoring.py")


def test_detect_ignores_a_three_statement_function(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    write(root, "ingest/ingest/lib/one.py", TINY)
    write(root, "mcp/tools/two.py", TINY)
    assert detect(root) == []
    # …and finds it once the floor is lowered, so this is the floor and not a
    # failure to see the duplication at all.
    assert len(detect(root, {"min_statements": 3})) == 1
    assert DEFAULT_MIN_STATEMENTS == 4


def test_detect_ignores_test_directories_and_test_files(tmp_path: Path) -> None:
    """The safety property: a test is never a consolidation candidate."""
    root = tmp_path / "repo"
    write(root, "ingest/tests/test_scoring.py", SCORER_A)
    write(root, "mcp/tests/test_scoring.py", SCORER_A)
    write(root, "client/src/__tests__/a.ts", TS_A)
    write(root, "client/src/features/thing.test.ts", TS_A)
    write(root, "client/src/features/thing.spec.ts", TS_A)
    write(root, "ingest/conftest.py", SCORER_A)
    write(root, "mcp/conftest.py", SCORER_A)
    assert detect(root) == []


def test_detect_ignores_generated_and_vendored_trees(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    write(root, "client/src/node_modules/pkg/a.ts", TS_A)
    write(root, "client/src/gen/b.ts", TS_A)
    write(root, "ingest/ingest/migrations/one.py", SCORER_A)
    write(root, "mcp/migrations/two.py", SCORER_A)
    assert detect(root) == []


def test_detect_groups_the_typescript_renamed_variant(tree: Path) -> None:
    ts = [g for g in detect(tree) if g.language == "typescript"]
    assert len(ts) == 1
    assert ts[0].files == ("client/src/features/a.ts", "client/src/features/b.ts")
    assert {o.symbol for o in ts[0].occurrences} == {"summarise", "collapse"}


def test_typescript_normaliser_keeps_keywords_and_erases_names() -> None:
    tokens = normalise_ts("const total = rows.length; // a comment\nreturn total + 1;").split()
    assert "const" in tokens and "return" in tokens  # structure survives
    assert "total" not in tokens and "rows" not in tokens  # identifiers do not
    assert "comment" not in tokens  # comments are stripped
    assert "C" in tokens  # the literal became C


def test_detect_needs_two_files(tmp_path: Path) -> None:
    """Two copies inside one module are a local decision, not an issue."""
    root = tmp_path / "repo"
    write(root, "ingest/ingest/lib/one.py", SCORER_A + SCORER_B.split("import math", 1)[1])
    assert detect(root) == []


def test_detect_ranks_by_files_times_lines(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    # A small pair in two files, and a bigger body in three.
    write(root, "ingest/ingest/lib/small_a.py", SCORER_A)
    write(root, "mcp/tools/small_b.py", SCORER_A)
    big = SCORER_A.replace("return round(total, 2)", "\n".join(f"    total += {n}" for n in range(30)))
    for name in ("ingest/ingest/lib/big.py", "mcp/tools/big.py", "client/src/big.py"):
        write(root, name, big)
    groups = detect(root)
    assert len(groups) == 2
    assert groups[0].rank > groups[1].rank
    assert len(groups[0].files) == 3  # the (3 files x more lines) group is first


def test_detect_merges_every_body_shared_by_one_file_pair(tmp_path: Path) -> None:
    """One fork is one issue, not one issue per duplicated function (corner#1530)."""
    root = tmp_path / "repo"
    # A second body with a *different* shape — renaming alone would normalise
    # to the same fingerprint, which is the whole point of the normaliser.
    second = """

def other_components(rows):
    seen = set()
    for row in rows:
        if row.kind in seen:
            continue
        seen.add(row.kind)
    return sorted(seen)
"""
    write(root, "ingest/ingest/lib/fork.py", SCORER_A + second)
    write(root, "mcp/tools/fork.py", SCORER_A + second)
    groups = detect(root)
    assert len(groups) == 1
    assert groups[0].bodies == 2
    assert len(groups[0].occurrences) == 4


def test_group_key_is_stable_across_runs_and_line_moves(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    write(root, "ingest/ingest/lib/one.py", SCORER_A)
    write(root, "mcp/tools/two.py", SCORER_B)
    first = detect(root)[0].key
    assert first == detect(root)[0].key
    assert first.startswith("consolidate:")
    # The key is over the (file, symbol) set, so moving a copy down the file
    # keeps it: the same fork must not file a second issue every week.
    write(root, "mcp/tools/two.py", "# a new header comment\n\n" + SCORER_B)
    assert detect(root)[0].key == first
    # Renaming one copy is a different set of symbols, so it is a new issue.
    write(root, "mcp/tools/two.py", SCORER_B.replace("score_components", "renamed"))
    assert detect(root)[0].key != first


def test_canonical_home_prefers_the_lib_copy(tree: Path) -> None:
    group = next(g for g in detect(tree) if g.language == "python")
    assert group.canonical is not None
    assert group.canonical.path == "ingest/ingest/lib/campaign_scoring.py"


def test_is_excluded_and_is_test_path_agree_on_what_a_test_is() -> None:
    for path in ("ingest/tests/test_a.py", "client/src/__tests__/a.ts", "mcp/conftest.py", "a/b.test.tsx"):
        assert is_excluded(path), path
        assert is_test_path(path), path
    for path in ("ingest/ingest/lib/resolution.py", "client/src/features/map.tsx"):
        assert not is_excluded(path)
        assert not is_test_path(path)


def test_find_callers_sees_qualified_calls(tmp_path: Path) -> None:
    """`crawl_policy.is_public_http_url(url)` is a call site, not attribute access.

    A negative lookbehind that rejected a leading `.` reported "no call sites
    found" for corner's `is_public_http_url`, which has five of them.
    """
    from fleet.originators.consolidate import find_callers

    root = tmp_path / "repo"
    write(root, "ingest/ingest/lib/policy.py", "def is_public(url):\n    return True\n")
    write(root, "ingest/ingest/lib/caller.py", "from ingest.lib import policy\n\nx = policy.is_public('u')\n")
    write(root, "ingest/ingest/lib/bare.py", "from .policy import is_public\n\ny = is_public('u')\n")
    hits = find_callers(root, "is_public", paths=["ingest/"], limit=10)
    assert "ingest/ingest/lib/caller.py:3" in hits
    assert "ingest/ingest/lib/bare.py:3" in hits
    assert not any("policy.py:1" in h for h in hits)  # the definition line is not a call


# ------------------------------------------------------------------ proposals


def originate_context(tmp_path: Path, root: Path, **params: Any) -> OriginateContext:
    cfg = make_config(tmp_path)
    automation = AutomationConfig(
        name="consolidate",
        originator="consolidate",
        cron="0 3 * * 0",
        repo="cornerstone/corner",
        workflow="consolidate",
        params={"root": str(root), **params},
    )
    return OriginateContext(
        automation=automation,
        cfg=cfg,
        store=None,  # type: ignore[arg-type] - produce() never touches the store
        gitea=None,
        now=datetime.now(UTC),
        since=None,
        log=logging.getLogger("test.consolidate"),
    )


async def test_produce_files_the_top_groups_with_labels_and_a_stable_key(tmp_path: Path, tree: Path) -> None:
    proposals = await ConsolidateOriginator().produce(originate_context(tmp_path, tree))
    assert [p.key for p in proposals] == [
        p.key for p in await ConsolidateOriginator().produce(originate_context(tmp_path, tree))
    ]
    python = next(p for p in proposals if "campaign_scoring" in p.title)
    assert "type:consolidation" in python.labels
    assert "priority:medium" in python.labels
    assert python.on_duplicate == "bump"
    assert "ingest/ingest/lib/campaign_scoring.py:2-12" in python.body or "campaign_scoring.py" in python.body
    assert "tests-green-unmodified" in python.body  # the invariant is stated in the issue


async def test_produce_respects_max_groups(tmp_path: Path, tree: Path) -> None:
    proposals = await ConsolidateOriginator().produce(originate_context(tmp_path, tree, max_groups=1))
    assert len([p for p in proposals if p.key.startswith("consolidate:") and ":doc-table:" not in p.key]) == 1


async def test_a_cross_project_group_is_labelled_needs_human_with_the_note(tmp_path: Path, tree: Path) -> None:
    """ingest <-> mcp cannot be consolidated by editing imports (corner#1530)."""
    proposals = await ConsolidateOriginator().produce(originate_context(tmp_path, tree))
    python = next(p for p in proposals if "campaign_scoring" in p.title)
    assert "needs-human" in python.labels
    assert "needs a shared-package decision first" in python.body
    # The client-only TypeScript group is inside one project and is not flagged.
    typescript = next(p for p in proposals if "features/a.ts" in p.body)
    assert "needs-human" not in typescript.labels


async def test_area_labels_come_from_the_paths(tmp_path: Path, tree: Path) -> None:
    proposals = await ConsolidateOriginator().produce(originate_context(tmp_path, tree))
    python = next(p for p in proposals if "campaign_scoring" in p.title)
    assert {"area:pipeline", "area:api"} <= set(python.labels)
    typescript = next(p for p in proposals if "features/a.ts" in p.body)
    assert "area:ui" in typescript.labels


async def test_the_doc_table_proposal_lists_helpers_missing_from_claude_md(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    write(root, "ingest/ingest/lib/known.py", "def listed_helper(a):\n    return a\n")
    write(root, "ingest/ingest/lib/unknown.py", "def missing_helper(a):\n    return a\n")
    write(root, "mcp/tools/private.py", "def _private_helper(a):\n    return a\n")
    write(root, "CLAUDE.md", "| `known.py` | listed_helper does things |\n")
    assert undocumented_helpers(root) == [("ingest/ingest/lib/unknown.py", "missing_helper")]

    proposals = await ConsolidateOriginator().produce(originate_context(tmp_path, root, today="2026-09-07"))
    doc = next(p for p in proposals if p.key.startswith("consolidate:doc-table:"))
    assert doc.key == "consolidate:doc-table:2026-09-07"
    assert doc.on_duplicate == "ignore"  # last week's list is a different list
    assert "missing_helper" in doc.body
    assert "listed_helper" not in doc.body
    assert "_private_helper" not in doc.body  # private by name, not expected in the table


def test_the_originator_is_registered_under_its_config_name() -> None:
    assert isinstance(load_originator("consolidate"), ConsolidateOriginator)


# ------------------------------------------------------------- workflow + gate


def test_the_consolidate_workflow_loads_and_pins_its_change_class() -> None:
    from fleet.config import load

    root = Path(__file__).resolve().parents[1]
    wf = load_workflow(root / "workflows" / "consolidate.yaml", load(root / "config.example.yaml"))
    assert wf.name == "consolidate"
    assert wf.trigger.labels == ["type:consolidation"]
    assert wf.change_class == "consolidation"
    verify = wf.stage("verify")
    assert verify is not None and verify.gates == ["tests-green-unmodified"]
    fix = wf.stage("fix")
    assert fix is not None and fix.prompt == "prompts/consolidate.md"
    # The id the loop looks the pod stage up by.
    assert "fix" in wf.stage_ids()


def test_the_consolidation_change_class_is_in_the_example_config() -> None:
    from fleet.config import load

    cfg = load(Path(__file__).resolve().parents[1] / "config.example.yaml")
    assert cfg.required_evidence("consolidation") == ["tests-green-unmodified", "build-log"]
    automation = cfg.automation("consolidate")
    assert automation is not None and automation.cron == "0 3 * * 0"
    # Ships disarmed: an operator adds the trigger label deliberately (fleet#142).
    assert "type:consolidation" not in cfg.labels.trigger


async def test_enabling_the_automation_arms_its_workflow_without_labels_trigger(store, tmp_path) -> None:
    """The two switches, asserted: `enabled` arms it; `labels.trigger` is for humans.

    An `automations[]` entry is the authority for its own `fleet:<workflow>`
    label (§2.1), so enabling the automation routes the issues it files to this
    workflow even though `type:consolidation` is not in `labels.trigger`. A
    human-filed `type:consolidation` issue still needs that config edit, and the
    daemon says so with a warning rather than silently promoting the label.
    """
    from wp2_support import make_origin, make_reconcile, seed_model

    from fleet.gitea import FakeGitea

    make_origin(tmp_path)
    root = Path(__file__).resolve().parents[1]
    cfg = make_config(
        tmp_path,
        automations=[
            {
                "name": "consolidate",
                "originator": "consolidate",
                "cron": "0 3 * * 0",
                "repo": "cornerstone/corner",
                "workflow": "consolidate",
            }
        ],
    )
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path, workflows_dir=root / "workflows")
    mapping = loop.trigger_labels()
    assert mapping["fleet:consolidate"] == "consolidate"
    assert "type:consolidation" not in mapping  # a human-filed one still needs labels.trigger


async def commit_event(store, attempt_id: str, paths: list[str]) -> None:
    await store.add_event(attempt_id, EventKind.TOOL_CALL, {"tool": "git.commit", "ok": True, "paths": paths})


async def record_tests_run(store, attempt_id: str, *, passed: bool = True, against: str = "branch") -> None:
    await store.add_event(
        attempt_id, EventKind.TOOL_CALL, {"tool": "tests.run", "ok": True, "against": against, "passed": passed}
    )


@pytest.fixture
async def gate_world(store, tmp_path):
    """A reconcile loop plus one attempt routed to the consolidation class."""
    from wp2_support import make_origin, make_reconcile, seed_model

    from fleet.gitea import FakeGitea

    make_origin(tmp_path)
    cfg = make_config(
        tmp_path,
        change_classes={"consolidation": {"evidence": ["tests-green-unmodified"]}},
    )
    await seed_model(store)
    loop = make_reconcile(store, cfg, FakeGitea(), tmp_path)
    run, attempt = await make_attempt(store)
    route = await seed_route(store, change_class="consolidation", required_evidence=["tests-green-unmodified"])
    return loop, attempt, route


async def test_gate_passes_for_a_green_run_touching_only_source(gate_world) -> None:
    loop, attempt, route = gate_world
    await commit_event(loop.store, attempt.id, ["ingest/ingest/lib/campaign_scoring.py", "mcp/tools/x.py"])
    await record_tests_run(loop.store, attempt.id)
    ok, why = await loop.verify_gates(attempt, None, route)
    assert ok, why


async def test_gate_fails_when_a_test_path_was_committed(gate_world) -> None:
    loop, attempt, route = gate_world
    await commit_event(loop.store, attempt.id, ["mcp/tools/x.py", "mcp/tests/test_x.py"])
    await record_tests_run(loop.store, attempt.id)
    ok, why = await loop.verify_gates(attempt, None, route)
    assert not ok
    assert "mcp/tests/test_x.py" in why


async def test_gate_fails_closed_when_no_paths_were_recorded(gate_world) -> None:
    """No commit event is not proof of innocence — it is no evidence at all."""
    loop, attempt, route = gate_world
    await record_tests_run(loop.store, attempt.id)
    ok, why = await loop.verify_gates(attempt, None, route)
    assert not ok
    assert "no commit was recorded" in why


async def test_gate_fails_when_the_green_run_predates_the_last_commit(gate_world) -> None:
    loop, attempt, route = gate_world
    await commit_event(loop.store, attempt.id, ["mcp/tools/x.py"])
    await record_tests_run(loop.store, attempt.id)
    await commit_event(loop.store, attempt.id, ["mcp/tools/y.py"])  # committed after the green run
    ok, why = await loop.verify_gates(attempt, None, route)
    assert not ok
    assert "after the last commit" in why


async def test_gate_fails_when_the_suite_was_red(gate_world) -> None:
    loop, attempt, route = gate_world
    await commit_event(loop.store, attempt.id, ["mcp/tools/x.py"])
    await record_tests_run(loop.store, attempt.id, passed=False)
    ok, why = await loop.verify_gates(attempt, None, route)
    assert not ok


async def test_the_gate_cannot_be_satisfied_by_recording_it_as_evidence(gate_world) -> None:
    """A computed gate is recomputed, never read back out of an evidence row."""
    loop, attempt, route = gate_world
    await loop.store.add_event(
        attempt.id, EventKind.EVIDENCE, {"type": "tests-green-unmodified", "ok": True, "artifact_path": None}
    )
    ok, why = await loop.verify_gates(attempt, None, route)
    assert not ok
    assert "tests-green-unmodified" in why


async def test_consolidation_rejects_a_failure_after_an_earlier_green_run(gate_world):
    loop, attempt, route = gate_world
    await commit_event(loop.store, attempt.id, ["src/thing.py"])
    await record_tests_run(loop.store, attempt.id)
    await record_tests_run(loop.store, attempt.id, passed=False)
    ok, why = await loop.verify_gates(attempt, None, route)
    assert not ok and "latest branch test did not pass" in why
