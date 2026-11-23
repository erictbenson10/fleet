"""How a merged PR is recognised as the resolution of an issue (fleet#416)."""

from __future__ import annotations

from fleet.resolution import (
    fleet_run_id,
    issue_mentioned,
    pr_text_supports_resolution,
    verb_prefixed_issue_ref,
)

REPO = "cornerstone/corner"


def test_fleet_run_id_reads_the_stamp() -> None:
    assert fleet_run_id("refs #12\n<!-- fleet:run=084b -->") == "084b"
    assert fleet_run_id("a human PR") is None


def test_verb_prefixed_refs_accepts_what_fleet_writes() -> None:
    assert verb_prefixed_issue_ref("refs #2308", 2308, repo=REPO)
    assert verb_prefixed_issue_ref("refs: #2308", 2308, repo=REPO)
    assert verb_prefixed_issue_ref(f"refs {REPO}#2308", 2308, repo=REPO)
    assert verb_prefixed_issue_ref("Fixes #2308", 2308, repo=REPO)
    assert verb_prefixed_issue_ref("closes #2308", 2308, repo=REPO)


def test_verb_prefixed_refs_reject_neighbours_and_foreign_repos() -> None:
    assert not verb_prefixed_issue_ref("refs #23080", 2308, repo=REPO)
    assert not verb_prefixed_issue_ref("refs other/repo#2308", 2308, repo=REPO)
    assert not verb_prefixed_issue_ref("prefixes #2308", 2308, repo=REPO)


def test_bare_mention_on_fleet_prose() -> None:
    body = "Both #2307 and #2308 are resolved by this PR's merge"
    assert issue_mentioned(body, 2308, repo=REPO)
    assert issue_mentioned(body, 2307, repo=REPO)
    assert not issue_mentioned(body, 23080, repo=REPO)
    assert not issue_mentioned("see other/repo#2308", 2308, repo=REPO)
    assert issue_mentioned(f"see {REPO}#2308", 2308, repo=REPO)


def test_corner_2308_shape_closes_on_prose_not_title() -> None:
    """PR #2309 named #2307 in the title and #2308 only in the body."""
    title = "logsweep: cluster the forge outage (refs #2307)"
    body = (
        "Both #2307 and #2308 are resolved by this PR's merge\n\n"
        "<!-- fleet:run=084b -->"
    )
    assert pr_text_supports_resolution(title, body, 2308, repo=REPO, fleet=True)
    assert pr_text_supports_resolution(title, body, 2307, repo=REPO, fleet=True)
    assert not pr_text_supports_resolution(title, body, 2308, repo=REPO, fleet=False)


def test_human_pr_still_needs_a_verb() -> None:
    assert not pr_text_supports_resolution(
        "fix the button", "see #12 in passing", 12, repo=REPO, fleet=False
    )
    assert pr_text_supports_resolution(
        "fix the button", "refs #12", 12, repo=REPO, fleet=False
    )


def test_title_is_a_fallback() -> None:
    assert pr_text_supports_resolution("refs #12", "no issue numbers here", 12, repo=REPO, fleet=False)
    assert pr_text_supports_resolution("mentions #12 only here", "", 12, repo=REPO, fleet=True)
    assert not pr_text_supports_resolution("mentions #12 only here", "", 12, repo=REPO, fleet=False)
