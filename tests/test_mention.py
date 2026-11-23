"""The `@fleet` mention trigger (docs/AUTOMATIONS.md §5.8).

A person writes `@fleet have another go at this` on an issue and a run opens on
*that* issue — no new issue, no label ceremony. The originator is the only one
that acts rather than proposes, so what is worth pinning down is everything it
must **not** do: start a second run on an issue that already has one, act twice
on one comment, or answer its own ack.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

import pytest
from wp2_support import REPO, critic_harness, make_config, make_origin, make_reconcile, seed_model

from fleet.config import AutomationConfig
from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.model import EventKind
from fleet.originators import load_originator
from fleet.originators.base import OriginateContext
from fleet.originators.mention import ACK_MARKER, ORIGINATOR, instruction_of, linked_issue, mentions_fleet
from fleet.sentinel import Sentinel


@pytest.fixture
async def world(store, tmp_path):
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    gitea.seed_issue(REPO, 2, "Something else", body="Also broken.", labels=["bug"])
    loop = make_reconcile(
        store,
        cfg,
        gitea,
        tmp_path,
        harness_factory=lambda a: FakeHarness([("sleep", 30.0)]),
        critic_factory=lambda a, pod: critic_harness("approved"),
    )
    return {"cfg": cfg, "store": store, "gitea": gitea, "loop": loop, "tmp_path": tmp_path}


def context(world, *, since: datetime | None = None) -> OriginateContext:
    automation = AutomationConfig(name="mention", originator="mention", poll_s=60, repos=[REPO])
    return OriginateContext(
        automation=automation,
        cfg=world["cfg"],
        store=world["store"],
        gitea=world["gitea"],
        now=datetime.now(UTC),
        since=since,
        log=logging.getLogger("fleet.test.mention"),
        queue_run=world["loop"].queue_run,
    )


def ack_bodies(gitea: FakeGitea, issue: int) -> list[str]:
    return [c.body for c in gitea.comments_for(REPO, issue) if ACK_MARKER in c.body]


# ------------------------------------------------------------------ the parsing


@pytest.mark.parametrize(
    "body,hit",
    [
        ("@fleet please look at this", True),
        ("hey @claude-bot can you retry", True),
        ("cc @fleet, when you get a chance", True),
        ("the @fleet.origins table", False),
        ("fleeting thought", False),
        ("mail me at ops@fleet.example.com", False),
        ("no mention at all", False),
    ],
)
def test_mentions_fleet_is_a_whole_word_match(body: str, hit: bool) -> None:
    assert mentions_fleet(body, ["fleet", "claude-bot"]) is hit


def test_the_instruction_drops_the_handle_and_keeps_everything_else() -> None:
    text = instruction_of("@fleet the button is dead:\n\n    Traceback (most recent call last)", ["fleet"])
    assert text.startswith("the button is dead:")
    assert "Traceback (most recent call last)" in text
    assert "@fleet" not in text


@pytest.mark.parametrize(
    "body,branch,issue",
    [
        ("Fixes the thing.\n\nrefs #1420", "", 1420),
        ("closes #77", "", 77),
        ("no link at all", "fix/issue-93-dead-button", 93),
        ("no link at all", "feat/whatever", None),
    ],
)
def test_a_pr_resolves_the_issue_it_is_for(body: str, branch: str, issue: int | None) -> None:
    assert linked_issue(body=body, branch=branch) == issue


# ------------------------------------------------------------------- the loop


async def test_a_mention_opens_a_run_with_the_comment_as_the_instruction(world) -> None:
    store, gitea = world["store"], world["gitea"]
    gitea.seed_comment(REPO, 1, "@fleet have another go — the fix is in the reducer", user="operator")

    assert await load_originator("mention").produce(context(world)) == []

    run = await store.get_open_run(REPO, 1)
    assert run is not None
    assert run.overrides["by"] == "mention:operator"
    assert run.overrides["instruction"] == "have another go — the fix is in the reducer"
    assert [a.n for a in await store.list_attempts()] == [1]
    assert any(run.id in body for body in ack_bodies(gitea, 1))


async def test_the_instruction_reaches_the_pod_through_context_md(world, tmp_path) -> None:
    """`runs.overrides.instruction` is not decoration: the pod reads it."""
    store, gitea, cfg = world["store"], world["gitea"], world["cfg"]
    gitea.seed_comment(REPO, 1, "@fleet start from the reducer, not the view", user="operator")
    await load_originator("mention").produce(context(world))

    run = await store.get_open_run(REPO, 1)
    attempt = (await store.list_attempts())[0]
    sentinel = Sentinel(
        store, cfg, gitea=gitea, node="test-node", origin_for=lambda r: str(tmp_path / "origins" / f"{r}.git")
    )
    sentinel._attempt_id = attempt.id  # noqa: SLF001 - the pack is written before run_attempt here
    ws = await sentinel.provision(run, attempt, branch=attempt.branch)
    text = (await sentinel.write_context_pack(run, attempt, ws)).read_text()

    assert "## Operator instruction" in text
    assert "start from the reducer, not the view" in text


async def test_a_mention_on_a_run_that_is_already_open_talks_to_the_pod(world) -> None:
    """Never a second run on one issue: the comment rides out as a `fleet say`."""
    store, gitea, loop = world["store"], world["gitea"], world["loop"]
    await loop.tick()  # issue 1 and 2 are both `bug`-labelled, so both start
    running = await store.list_attempts()
    assert running

    gitea.seed_comment(REPO, 1, "@fleet also check the empty-state", user="customer")
    await load_environment(world)

    run = await store.get_open_run(REPO, 1)
    attempt = await store.latest_attempt(run.id)
    pending = await store.pending_messages(attempt.id)
    assert [(m.payload["by"], m.payload["text"]) for m in pending] == [
        ("mention:customer", "also check the empty-state")
    ]
    assert [a.n for a in await store.list_attempts(run_id=run.id)] == [1]
    assert any(run.id in body for body in ack_bodies(gitea, 1))
    await loop.shutdown()


async def load_environment(world) -> None:
    """Fire the originator once, the way the loop will."""
    await load_originator("mention").produce(context(world))


async def test_the_bots_own_comment_is_never_a_trigger(world) -> None:
    """Otherwise the ack — which quotes nothing but still comes from fleet — loops."""
    store, gitea = world["store"], world["gitea"]
    gitea.seed_comment(REPO, 1, "@fleet retrying now", user="fleet-bot")
    gitea.seed_comment(REPO, 2, "@fleet retrying now", user="fleet")

    await load_environment(world)

    assert await store.get_open_run(REPO, 1) is None
    assert await store.get_open_run(REPO, 2) is None
    assert await store.list_runs(open_only=False) == []


async def test_a_mention_on_a_pull_request_runs_on_the_issue_it_refs(world) -> None:
    store, gitea = world["store"], world["gitea"]
    gitea.seed_pr(REPO, 5, body="Rewires the reducer.\n\nrefs #1", head_branch="fix/issue-1-dead-button")
    gitea.seed_comment(REPO, 5, "@fleet this needs a test", user="operator")

    await load_environment(world)

    run = await store.get_open_run(REPO, 1)
    assert run is not None and run.issue == 1
    assert run.overrides["instruction"] == "this needs a test"
    # The ack goes on the issue the run is on, which is where the work is.
    assert ack_bodies(gitea, 1) and not ack_bodies(gitea, 5)


async def test_a_pr_comment_with_no_resolvable_issue_is_dropped_once(world) -> None:
    store, gitea = world["store"], world["gitea"]
    gitea.seed_pr(REPO, 6, body="A chore.", head_branch="chore/tidy")
    gitea.seed_comment(REPO, 6, "@fleet look at this", user="operator")

    await load_environment(world)
    await load_environment(world)

    assert await store.list_runs(open_only=False) == []
    # Recorded, so the next poll does not re-log it forever.
    assert await store.get_origin(ORIGINATOR, "comment:1") is not None


async def test_one_comment_is_acted_on_exactly_once(world) -> None:
    """`since` is a coarse filter; the comment id in `fleet.origins` is the real one."""
    store, gitea = world["store"], world["gitea"]
    comment = gitea.seed_comment(REPO, 1, "@fleet have a look", user="operator")

    await load_environment(world)
    await load_environment(world)
    await load_environment(world)

    run = await store.get_open_run(REPO, 1)
    attempt = await store.latest_attempt(run.id)
    assert await store.pending_messages(attempt.id) == []
    assert len(ack_bodies(gitea, 1)) == 1
    assert await store.get_origin(ORIGINATOR, f"comment:{comment.id}") is not None


async def test_a_comment_without_a_mention_is_ignored(world) -> None:
    store, gitea = world["store"], world["gitea"]
    gitea.seed_comment(REPO, 1, "I saw this too on staging.", user="customer")

    await load_environment(world)

    assert await store.list_runs(open_only=False) == []
    assert ack_bodies(gitea, 1) == []


async def test_only_comments_newer_than_since_are_scanned(world) -> None:
    """The poll's cheap filter: yesterday's mention is not this minute's work."""
    store, gitea = world["store"], world["gitea"]
    gitea.seed_comment(REPO, 1, "@fleet look", user="operator", created_at="2025-01-01T00:00:00Z")

    await load_originator("mention").produce(context(world, since=datetime(2025, 6, 1, tzinfo=UTC)))

    assert await store.list_runs(open_only=False) == []


async def test_the_run_a_mention_opens_records_who_asked(world) -> None:
    store, gitea = world["store"], world["gitea"]
    gitea.seed_comment(REPO, 2, "@fleet please", user="customer")

    await load_environment(world)

    run = await store.get_open_run(REPO, 2)
    route = await store.get_route(REPO, 2)
    assert run.overrides["by"] == "mention:customer"
    assert route.decided_by == "human:mention:customer"
    events = await store.list_events(kind=EventKind.ATTEMPT_START, limit=10)
    assert events
