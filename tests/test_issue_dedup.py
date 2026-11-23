"""`gitea.issue.create` refuses likely duplicates (fleet.issue_dedup).

Measured over 2026-09-10 → 09-17 on cornerstone/corner: pods opened 265 fix
PRs and filed 224 issues, and about a quarter of those issues re-filed
something already open. The pod path — `gitea.issue.create` and `partial`, both
through `create_child_issue` — never looked: on 09-17 five pods each hit the
same forge checkout outage in CI and each filed it (corner#2511, #2515, #2520,
#2534, with #2168 still open from 09-13). The pure rules are tested on their
own; the tool tests drive the handlers with the SimpleNamespace context the
other handler tests use.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from fleet.gitea import Issue
from fleet.issue_dedup import (
    MAX_CANDIDATES,
    WHY_CI_INCIDENT,
    WHY_ERROR_LINE,
    WHY_TITLE,
    describe,
    error_signature,
    find_duplicates,
    override_footer,
    title_tokens,
    titles_match,
)
from fleet.mcp_tools import flow_ops, gitea_ops
from fleet.mcp_tools.context import ToolError

NOW = datetime(2026, 9, 17, 3, 30, tzinfo=UTC)
REPO = "cornerstone/corner"
OWN_ISSUE = 2500

OUTAGE_TITLE = "CI runners lose forge connectivity during checkout"
OUTAGE_LOG = (
    "##[group]Run actions/checkout@v4\n"
    "Syncing repository: cornerstone/corner\n"
    "##[error]fatal: unable to access 'https://git.example.internal/cornerstone/corner/': "
    "Could not resolve host: git.example.internal\n"
    "Error: Process completed with exit code 128.\n"
)


def _stamp(age: timedelta, base: datetime = NOW) -> str:
    return (base - age).strftime("%Y-%m-%dT%H:%M:%SZ")


def _issue(
    number: int,
    title: str,
    body: str = "",
    labels: tuple[str, ...] = (),
    state: str = "open",
    age: timedelta = timedelta(hours=2),
    updated: timedelta | None = None,
    base: datetime = NOW,
) -> Issue:
    return Issue(
        number=number,
        title=title,
        body=body,
        labels=list(labels),
        state=state,
        comments=0,
        created_at=_stamp(age, base),
        updated_at=_stamp(age if updated is None else updated, base),
    )


def _find(title: str, body: str = "", labels: tuple[str, ...] = (), *issues: Issue, exclude=()) -> list[dict]:
    return find_duplicates(title, body, list(labels), issues, now=NOW, exclude=exclude)


# ------------------------------------------------------------- the pure rules


def test_title_tokens_drop_numbers_hex_and_stopwords():
    tokens = title_tokens("CI: attempt 3f2a9c1d4e failed on #2511 at port 8100 (the second time)")
    assert tokens == {"ci", "attempt", "failed", "port", "second", "time"}


def test_near_duplicate_titles_match():
    assert titles_match(OUTAGE_TITLE, "CI: runners losing forge connectivity on checkout")
    hits = _find(OUTAGE_TITLE, "", (), _issue(2511, "CI: runners losing forge connectivity on checkout"))
    assert [(h["number"], h["why"]) for h in hits] == [(2511, WHY_TITLE)]


def test_unrelated_titles_do_not_match():
    assert not titles_match("Bounced email reads as heard back", "Map markers overlap at low zoom")
    assert _find("Bounced email reads as heard back", "", (), _issue(2176, "Map markers overlap at low zoom")) == []


def test_subset_title_matches_when_long_enough():
    # Four tokens of the new title all inside the candidate's: the pod added a qualifier, nothing more.
    assert titles_match(
        "Bounced email reads as heard back", "Corner Mail: bounced email reads as heard back in the campaign view"
    )
    # Two shared tokens is a coincidence, not a duplicate (the `follow-up N` titles in test_mcp).
    assert not titles_match("follow-up 0", "follow-up 1")


def test_identical_number_tokens_do_not_create_a_match():
    """A sha, a port and an issue number are the parts most likely to be *equal by accident*."""
    assert not titles_match("Run 3f2a9c1d4e on 8100 for #2511", "Retry 3f2a9c1d4e on 8100 for #2511")
    assert _find("Fix #2511", "", (), _issue(2512, "Fix #2511")) == []


def test_error_line_matches_across_different_titles():
    body_a = f"Ingest CI went red:\n\n```\n{OUTAGE_LOG}```\n"
    body_b = "Something is wrong with the runners.\n\n" + OUTAGE_LOG.replace("exit code 128", "exit code 128")
    assert error_signature(body_a) == error_signature(body_b) != ""
    hits = _find("ingest-ci red on master", body_a, (), _issue(2168, "Forge outage broke checkout", body=body_b))
    assert [(h["number"], h["why"]) for h in hits] == [(2168, WHY_ERROR_LINE)]


def test_error_line_ignores_the_fallback_last_line():
    """`first_error_line` falls back to the last line; a shared sign-off is not a shared bug."""
    footer = "Split out of cornerstone/corner#2500 by fleet attempt `abcd.1`, which finished the rest.\n"
    assert error_signature("The legend overlaps the map.\n\n" + footer) == ""
    assert _find("legend overlaps", "The legend overlaps the map.\n\n" + footer, (), _issue(1, "map lag", footer)) == []


def test_ci_incident_rule_fires_for_a_fresh_ci_failure_issue():
    fresh = _issue(2511, "ingest-ci: test_epc_assets failed on master", labels=("ci-failure",), age=timedelta(hours=2))
    # No words in common at all — the rule is about the incident, not the text.
    hits = _find("CI: forge checkout dies with could not resolve host", "", (), fresh)
    assert [(h["number"], h["why"]) for h in hits] == [(2511, WHY_CI_INCIDENT)]
    # `area:ci` on the new filing is enough, whatever the title says.
    assert _find("runners cannot reach the forge", "", ("area:ci",), fresh)[0]["why"] == WHY_CI_INCIDENT
    # `ci-failure` on the new filing too (a pod copying the originator's label).
    assert _find("runners cannot reach the forge", "", ("ci-failure",), fresh)[0]["why"] == WHY_CI_INCIDENT


def test_ci_incident_rule_needs_a_ci_filing_and_a_fresh_open_candidate():
    fresh = _issue(2511, "ingest-ci: test_epc_assets failed on master", labels=("ci-failure",), age=timedelta(hours=2))
    stale = _issue(2168, "ingest-ci: checkout failed on master", labels=("ci-failure",), age=timedelta(hours=30))
    closed = _issue(2400, "ingest-ci: lint failed", labels=("ci-failure",), age=timedelta(hours=1), state="closed")
    unlabelled = _issue(2401, "ingest-ci: lint failed", labels=("bug",), age=timedelta(hours=1))
    # Not a CI filing: `ci` mid-title, no CI label.
    assert _find("Map markers overlap when ci runs", "", (), fresh) == []
    assert _find("Circular import in ingest", "", (), fresh) == []
    # A CI filing, but the candidates are too old, closed, or not the originator's.
    assert _find("CI: forge checkout dies", "", (), stale, closed, unlabelled) == []


def test_closed_within_a_week_is_a_candidate_and_older_is_not():
    recent = _issue(2168, OUTAGE_TITLE, state="closed", age=timedelta(days=4), updated=timedelta(days=2))
    old = _issue(2100, OUTAGE_TITLE, state="closed", age=timedelta(days=20), updated=timedelta(days=10))
    hits = _find("CI: runners losing forge connectivity on checkout", "", (), recent, old)
    assert [(h["number"], h["state"]) for h in hits] == [(2168, "closed")]


def test_own_issue_and_pull_requests_are_never_candidates():
    own = _issue(OWN_ISSUE, OUTAGE_TITLE)
    pr = _issue(2600, OUTAGE_TITLE)
    pr.is_pull = True
    assert _find("CI: runners losing forge connectivity on checkout", "", (), own, pr, exclude=[OWN_ISSUE]) == []


def test_candidates_are_strongest_first_and_capped():
    body = OUTAGE_LOG
    by_error = _issue(2168, "Something else entirely", body=body, age=timedelta(days=3))
    by_title = _issue(2515, "CI: runners losing forge connectivity on checkout", age=timedelta(hours=1))
    by_incident = _issue(2520, "ingest-ci: lint failed on master", labels=("ci-failure",), age=timedelta(hours=3))
    extras = [
        _issue(2530 + n, "CI: runners losing forge connectivity on checkout", age=timedelta(hours=4 + n))
        for n in range(6)
    ]
    hits = _find("CI: forge checkout outage on the runners", body, (), by_incident, by_title, by_error, *extras)
    assert len(hits) == MAX_CANDIDATES
    assert [h["why"] for h in hits][:2] == [WHY_ERROR_LINE, WHY_TITLE]
    assert hits[0]["number"] == 2168 and hits[1]["number"] == 2515
    assert hits[0].keys() == {"number", "title", "state", "labels", "created_at", "why"}


def test_describe_and_footer_shapes():
    hits = _find(
        "CI: runners losing forge connectivity on checkout",
        "",
        (),
        _issue(2511, OUTAGE_TITLE + " and then some more words", age=timedelta(hours=2)),
    )
    text = describe(hits, NOW)
    assert text == '#2511 "CI runners lose forge connectivity during checkout and then…" (title, open, 2h)'
    assert override_footer(hits, "different host, different error") == (
        "<sub>Checked against #2511 before filing — not a duplicate: different host, different error</sub>"
    )


# -------------------------------------------------------------- the handlers


class _Gitea:
    """Lists what it was seeded with; records what it was asked to create."""

    def __init__(self, listed: list[Issue] = ()):
        self.listed = list(listed)
        self.issues: list[SimpleNamespace] = []
        self.list_calls: list[tuple[str, str | None]] = []

    async def list_issues(self, repo, *, labels=None, state="open", since=None):
        self.list_calls.append((state, since))
        return [i for i in self.listed if state == "all" or i.state == state]

    async def create_issue(self, repo, *, title, body, labels=()):
        record = SimpleNamespace(number=900 + len(self.issues) + 1, title=title, body=body, labels=list(labels))
        self.issues.append(record)
        return record


def _live(number: int, title: str, **kwargs) -> Issue:
    """An issue stamped relative to the real clock: the handlers use `datetime.now`."""
    return _issue(number, title, base=datetime.now(UTC), **kwargs)


@pytest.fixture
def gitea() -> _Gitea:
    return _Gitea([_live(2511, OUTAGE_TITLE, labels=("ci-failure",), age=timedelta(hours=2))])


@pytest.fixture
def ctx(gitea: _Gitea):
    return SimpleNamespace(
        attempt_id="abcd.1",
        repo=REPO,
        issue=OWN_ISSUE,
        max_child_issues=5,
        store=SimpleNamespace(list_events=AsyncMock(return_value=[]), update_attempt_state=AsyncMock()),
        require_gitea=lambda: gitea,
        note=Mock(),
    )


def _noted(ctx) -> dict:
    merged: dict = {}
    for call in ctx.note.call_args_list:
        merged.update(call.kwargs)
    return merged


NEAR = "CI: runners losing forge connectivity on checkout"


@pytest.mark.asyncio
async def test_refusal_names_the_candidates_and_files_nothing(ctx, gitea):
    with pytest.raises(ToolError) as err:
        await gitea_ops.gitea_issue_create(ctx, {"title": NEAR, "body": "the runners cannot reach the forge"})
    text = str(err.value)
    assert text.startswith("gitea.issue.create refused: 1 likely duplicate(s) already open — ")
    assert '#2511 "CI runners lose forge connectivity during checkout" (title, open, 2h)' in text
    assert "gitea.comment instead" in text and "not_duplicate_of=[2511]" in text
    assert gitea.issues == []
    # One listing of open issues and one of the week's closed ones, per call.
    assert [state for state, _ in gitea.list_calls] == ["open", "closed"]
    assert gitea.list_calls[1][1] is not None


@pytest.mark.asyncio
async def test_override_with_every_candidate_and_a_reason_files_with_a_footer(ctx, gitea):
    result = await gitea_ops.gitea_issue_create(
        ctx,
        {
            "title": NEAR,
            "body": "Different host: staging runners, not prod.",
            "not_duplicate_of": [2511],
            "reason": "staging runners, #2511 is prod",
        },
    )
    assert result["ok"] is True and result["number"] == 901
    filed = gitea.issues[0]
    assert filed.body == (
        "Different host: staging runners, not prod.\n\n"
        "<sub>Checked against #2511 before filing — not a duplicate: staging runners, #2511 is prod</sub>\n"
    )
    assert filed.labels == ["from:agent"]
    noted = _noted(ctx)
    assert noted["dedup_candidates"] == [2511]
    assert noted["dedup_override"] == "staging runners, #2511 is prod"
    assert noted["issue"] == 901


@pytest.mark.asyncio
async def test_override_that_misses_a_candidate_still_refuses(ctx, gitea):
    gitea.listed.append(_live(2515, "CI: runners lose forge connectivity in checkout step", age=timedelta(hours=1)))
    with pytest.raises(ToolError) as err:
        await gitea_ops.gitea_issue_create(
            ctx, {"title": NEAR, "not_duplicate_of": [2511], "reason": "these are really different"}
        )
    text = str(err.value)
    assert "2 likely duplicate(s)" in text and "missing #2515" in text
    assert gitea.issues == []
    # Naming a number that was never a candidate is harmless, but does not cover the real one.
    with pytest.raises(ToolError):
        await gitea_ops.gitea_issue_create(
            ctx, {"title": NEAR, "not_duplicate_of": [2511, 99999], "reason": "these are really different"}
        )
    assert gitea.issues == []


@pytest.mark.asyncio
async def test_override_with_an_empty_or_short_reason_refuses(ctx, gitea):
    for reason in ("", "   ", "n/a", "because"):
        with pytest.raises(ToolError) as err:
            await gitea_ops.gitea_issue_create(ctx, {"title": NEAR, "not_duplicate_of": [2511], "reason": reason})
        assert f"reason must be at least {gitea_ops.MIN_OVERRIDE_REASON_CHARS} characters" in str(err.value)
    assert gitea.issues == []
    assert "dedup_override" not in _noted(ctx)


@pytest.mark.asyncio
async def test_not_duplicate_of_must_be_a_list_of_numbers(ctx, gitea):
    with pytest.raises(ToolError, match="list of issue numbers"):
        await gitea_ops.gitea_issue_create(ctx, {"title": NEAR, "not_duplicate_of": "2511", "reason": "long enough"})
    with pytest.raises(ToolError, match="list of issue numbers"):
        await gitea_ops.gitea_issue_create(ctx, {"title": NEAR, "not_duplicate_of": ["x"], "reason": "long enough"})
    assert gitea.issues == []


@pytest.mark.asyncio
async def test_partial_children_are_gated_too(ctx, gitea):
    result = await flow_ops.partial(ctx, {"done": "fixed the button", "remaining": [NEAR, "the legend overlaps"]})
    assert [c["title"] for c in result["children"]] == ["the legend overlaps"]
    assert result["dropped"] == 1 and result["filed_all"] is False
    assert result["errors"][0].startswith("ToolError: gitea.issue.create refused: 1 likely duplicate(s)")
    assert "#2511" in result["errors"][0]
    assert [i.title for i in gitea.issues] == ["the legend overlaps"]


@pytest.mark.asyncio
async def test_no_candidates_files_exactly_as_before(ctx, gitea):
    result = await gitea_ops.gitea_issue_create(
        ctx, {"title": "Map markers overlap at low zoom", "body": "steps: zoom out", "labels": ["bug"]}
    )
    assert result["ok"] is True
    filed = gitea.issues[0]
    assert (filed.title, filed.body, filed.labels) == (
        "Map markers overlap at low zoom",
        "steps: zoom out",
        ["bug", "from:agent"],
    )
    noted = _noted(ctx)
    assert noted == {"issue": 901}


@pytest.mark.asyncio
async def test_a_client_that_cannot_list_or_fails_to_list_does_not_block_the_filing(ctx, gitea):
    async def boom(repo, **kwargs):
        raise RuntimeError("gitea said 502")

    gitea.list_issues = boom
    await gitea_ops.gitea_issue_create(ctx, {"title": NEAR})
    assert _noted(ctx)["dedup_skipped"] == "RuntimeError: gitea said 502"

    ctx.note.reset_mock()
    minimal = SimpleNamespace(create_issue=gitea.create_issue)  # the bare `GiteaLike` of an older client
    ctx.require_gitea = lambda: minimal
    await gitea_ops.gitea_issue_create(ctx, {"title": NEAR})
    assert _noted(ctx)["dedup_skipped"] == "client cannot list issues"
    assert len(gitea.issues) == 2
