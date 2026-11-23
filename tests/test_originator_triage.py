"""C6 — the `triage` originator (docs/AUTOMATIONS.md §5.6).

The originator's whole job is a selection predicate, a cap and a batch body, so
that is what these test: every exclusion separately (a mislabelled predicate is
invisible in production — it just quietly triages nothing, or triages its own
output forever), the oldest-first cap, the marker, and the batch shape.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import pytest

from fleet.config import AutomationConfig, Config
from fleet.gitea import FakeGitea
from fleet.originators import load_originator
from fleet.originators.base import OriginateContext
from fleet.originators.triage import DEFAULT_MAX_BATCH, marker_key
from fleet.store import Store
from fleet.workflow import load_workflow

REPO = "cornerstone/corner"
#: Wall-clock, not a frozen literal: `fleet.origins.created_at` is written by
#: Postgres' own `now()`, so a marker's age is measured against the real clock.
#: A hard-coded NOW would make the marker-expiry tests pass today and fail in a
#: week, which is the worst kind of test.
NOW = datetime.now(UTC).replace(microsecond=0)
BATCH_KEY = f"triage-batch:{NOW.date().isoformat()}:{NOW.hour:02d}"


def _cfg(**kw) -> Config:
    return Config(
        pg_url="postgresql://fleet@localhost/fleet",
        repos=[REPO],
        labels={"trigger": ["bug", "type:feature"], "skip": ["status:icebox", "blocked", "needs-human", "wontfix"]},
        **kw,
    )


def _automation(**params) -> AutomationConfig:
    return AutomationConfig(
        name="triage", originator="triage", cron="*/30 * * * *", repo=REPO, workflow="triage", params=params
    )


def _ctx(store: Store, gitea: FakeGitea, *, since=None, cfg=None, **params) -> OriginateContext:
    return OriginateContext(
        automation=_automation(**params),
        cfg=cfg or _cfg(),
        store=store,
        gitea=gitea,
        now=NOW,
        since=since,
        log=logging.getLogger("test.triage"),
    )


def _seed(gitea: FakeGitea, number: int, *, labels=(), days_old: int = 10, **kw) -> None:
    created = (NOW - timedelta(days=days_old)).isoformat()
    gitea.seed_issue(
        REPO,
        number,
        kw.pop("title", f"issue {number}"),
        labels=list(labels),
        created_at=created,
        updated_at=kw.pop("updated_at", created),
        user=kw.pop("user", "rickbob"),
        **kw,
    )


# ------------------------------------------------------------------- selection


async def test_untriaged_issue_is_batched(store: Store):
    """The base case: no labels at all, so nothing routes it."""
    gitea = FakeGitea()
    _seed(gitea, 100)
    proposals = await load_originator("triage").produce(_ctx(store, gitea))
    assert len(proposals) == 1
    assert proposals[0].labels == ["fleet:triage"]
    assert proposals[0].key == BATCH_KEY
    assert "cornerstone/corner#100" in proposals[0].body


@pytest.mark.parametrize(
    "labels",
    [
        pytest.param(["priority:medium"], id="already-prioritised"),
        pytest.param(["priority:critical", "area:ui"], id="prioritised-with-area"),
        pytest.param(["bug"], id="trigger-label-bug"),
        pytest.param(["type:feature"], id="trigger-label-feature"),
        pytest.param(["status:icebox"], id="skip-icebox"),
        pytest.param(["blocked"], id="skip-blocked"),
        pytest.param(["needs-human"], id="skip-needs-human"),
        pytest.param(["wontfix"], id="skip-wontfix"),
        pytest.param(["fleet:triage"], id="own-batch-issue"),
        pytest.param(["fleet:recap"], id="another-automations-issue"),
    ],
)
async def test_each_exclusion_removes_the_issue(store: Store, labels: list[str]):
    gitea = FakeGitea()
    _seed(gitea, 100, labels=labels)
    assert await load_originator("triage").produce(_ctx(store, gitea)) == []


async def test_pull_requests_are_not_triaged(store: Store):
    """Gitea answers `/issues` with PRs too unless the caller filters them out."""
    gitea = FakeGitea()
    _seed(gitea, 100, is_pull=True)
    assert await load_originator("triage").produce(_ctx(store, gitea)) == []


async def test_no_candidates_files_nothing(store: Store):
    """An empty backlog proposes nothing — not an empty batch issue."""
    gitea = FakeGitea()
    assert await load_originator("triage").produce(_ctx(store, gitea)) == []


async def test_since_excludes_untouched_issues(store: Store):
    """After the first firing only issues created or updated since it are new."""
    gitea = FakeGitea()
    _seed(gitea, 100, days_old=30)  # untouched since long before `since`
    _seed(gitea, 101, days_old=30, updated_at=(NOW - timedelta(hours=1)).isoformat())
    since = NOW - timedelta(hours=6)
    body = (await load_originator("triage").produce(_ctx(store, gitea, since=since)))[0].body
    assert "#101" in body
    assert "#100" not in body


# ------------------------------------------------------------------- cap/order


async def test_cap_takes_the_oldest_first(store: Store):
    gitea = FakeGitea()
    for n, days in ((1, 5), (2, 50), (3, 20), (4, 1)):
        _seed(gitea, n, days_old=days)
    body = (await load_originator("triage").produce(_ctx(store, gitea, max_batch=2)))[0].body
    rows = [line for line in body.splitlines() if line.startswith("| cornerstone/corner#")]
    assert [row.split("#")[1].split(" ")[0] for row in rows] == ["2", "3"]
    assert "2 more are waiting" in body


async def test_default_cap_is_fifteen(store: Store):
    gitea = FakeGitea()
    for n in range(1, 25):
        _seed(gitea, n, days_old=n)
    proposal = (await load_originator("triage").produce(_ctx(store, gitea)))[0]
    rows = [line for line in proposal.body.splitlines() if line.startswith("| cornerstone/corner#")]
    assert len(rows) == DEFAULT_MAX_BATCH
    assert proposal.title == f"Triage batch {NOW.date().isoformat()} ({DEFAULT_MAX_BATCH} issues)"


# ---------------------------------------------------------------------- marker


async def test_batched_issues_are_not_batched_twice(store: Store):
    """The `triage:<repo>#<n>` marker is what stops a 30-minute cron re-batching."""
    gitea = FakeGitea()
    _seed(gitea, 100)
    first = await load_originator("triage").produce(_ctx(store, gitea))
    assert len(first) == 1
    assert await store.origin_keys("triage", prefix="triage:") == {marker_key(REPO, 100): 100}
    assert await load_originator("triage").produce(_ctx(store, gitea)) == []


async def test_a_stale_marker_stops_suppressing(store: Store):
    """A batch that never ran must not bury its issues forever."""
    gitea = FakeGitea()
    _seed(gitea, 100)
    await store.record_origin("triage", marker_key(REPO, 100), REPO, 100)
    ctx = _ctx(store, gitea, retriage_after_h=1)
    ctx.now = NOW  # the marker was written now, so it is still live
    assert await load_originator("triage").produce(ctx) == []
    ctx.now = NOW + timedelta(hours=2)
    assert len(await load_originator("triage").produce(ctx)) == 1


# ------------------------------------------------------------------ batch body


async def test_batch_body_carries_number_title_labels_author_age(store: Store):
    gitea = FakeGitea()
    _seed(gitea, 100, labels=["from:agent"], days_old=3, title="Campaign creation 500s", user="bug-fix-agent")
    body = (await load_originator("triage").produce(_ctx(store, gitea)))[0].body
    row = next(line for line in body.splitlines() if line.startswith("| cornerstone/corner#100"))
    assert "Campaign creation 500s" in row
    assert "`from:agent`" in row
    assert "bug-fix-agent" in row
    assert "3d" in row
    assert "| issue | title | current labels | author | age |" in body


async def test_a_pipe_in_a_title_does_not_break_the_table(store: Store):
    gitea = FakeGitea()
    _seed(gitea, 100, title="fix a | b rendering")
    body = (await load_originator("triage").produce(_ctx(store, gitea)))[0].body
    row = next(line for line in body.splitlines() if line.startswith("| cornerstone/corner#100"))
    assert r"a \| b" in row  # escaped, so the cell does not split
    assert len([cell for cell in row.replace(r"\|", "").split("|") if cell.strip()]) == 5


async def test_a_gitea_outage_on_one_repo_does_not_stop_the_others(store: Store):
    gitea = FakeGitea()
    _seed(gitea, 100)
    gitea.fail("list_issues")
    assert await load_originator("triage").produce(_ctx(store, gitea)) == []


# ----------------------------------------------------------- workflow + prompt


def test_workflow_file_loads_and_validates():
    spec = load_workflow("workflows/triage.yaml", _cfg())
    assert spec.name == "triage"
    assert spec.trigger.labels == ["fleet:triage"]
    assert spec.change_class == "report"
    fix = spec.stage("fix")
    assert fix is not None
    assert fix.deliverable == "report"
    assert "gitea.label" in fix.pod.tools
    assert "git.push" not in fix.pod.tools  # a report pod writes no code
    assert spec.stage_ids() == ["triage", "fix", "close"]


def test_prompt_carries_the_rubric():
    """A cheap regression guard: the rubric terms the workflow depends on."""
    text = load_workflow("workflows/triage.yaml", _cfg()).resolve_prompt(
        load_workflow("workflows/triage.yaml", _cfg()).stage("fix")
    )
    body = text.read_text(encoding="utf-8")
    for term in (
        "priority:critical",
        "priority:high",
        "priority:medium",
        "priority:low",
        "type:feature",
        "needs-human",
        "area:pipeline",
        "area:data-model",
        "<!-- fleet:triage -->",
        "status:icebox",
    ):
        assert term in body, f"prompts/triage.md lost {term}"


async def test_batch_carries_each_issue_body_so_the_pod_needs_no_read_tool(store: Store):
    """Ordinary batches include enough context to classify without extra reads."""
    gitea = FakeGitea()
    _seed(gitea, 100, title="Campaign creation 500s", body="Creating a campaign returns a 500 and a dead page.")
    body = (await load_originator("triage").produce(_ctx(store, gitea)))[0].body
    assert "### What each one says" in body
    assert "> Creating a campaign returns a 500 and a dead page." in body


async def test_a_long_body_is_truncated_and_says_so(store: Store):
    gitea = FakeGitea()
    _seed(gitea, 100, body="x" * 5000)
    body = (await load_originator("triage").produce(_ctx(store, gitea, excerpt_chars=120)))[0].body
    assert "_(truncated)_" in body
    assert "x" * 121 not in body


async def test_a_fence_in_a_body_cannot_escape_the_blockquote(store: Store):
    gitea = FakeGitea()
    fence = "`" * 3
    _seed(gitea, 100, body=f"steps:\n{fence}\nmake check\n{fence}\n")
    body = (await load_originator("triage").produce(_ctx(store, gitea)))[0].body
    assert fence not in body.split("### What each one says", 1)[1]
    assert "> make check" in body


async def test_an_empty_body_says_so_rather_than_rendering_nothing(store: Store):
    gitea = FakeGitea()
    _seed(gitea, 100, body="")
    body = (await load_originator("triage").produce(_ctx(store, gitea)))[0].body
    assert "> _(no description)_" in body
