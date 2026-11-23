"""Exact forge reads cross the real MCP and policy boundary without listing a repo."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_mcp import REPO, call, call_err

from fleet.config import Config
from fleet.gitea import GiteaError
from fleet.model import Policy
from fleet.workflow import load_workflow

pytest_plugins = ["test_mcp"]


@pytest.fixture
def lookup(ctx):
    item = {
        "number": 1999,
        "title": "Current PR title",
        "body": "Complete current body",
        "head_sha": "current-head",
        "state": "closed",
    }
    remote = SimpleNamespace(
        get_pr=AsyncMock(return_value=item),
        get_issue=AsyncMock(return_value=item),
        list_comments=AsyncMock(return_value=[]),
        list_pulls=AsyncMock(side_effect=AssertionError("must not list the repository")),
        list_issues=AsyncMock(side_effect=AssertionError("must not list the repository")),
    )
    ctx.gitea = remote
    return remote


async def test_comment_reader_pages_newer_decisions_without_repeating_context(client, lookup):
    lookup.list_comments.return_value = [
        {"id": n, "body": f"decision {n}", "user": "reviewer", "created_at": "2026-09-13T00:00:00Z"}
        for n in [30, 10, 20]
    ]
    first = await call(client, "gitea.search", {"kind": "comments", "number": 1999, "after_id": 10, "limit": 1})
    assert [c["id"] for c in first["results"]] == [20]
    assert first["results"][0]["user"] == "reviewer"
    assert first["results"][0]["created_at"] == "2026-09-13T00:00:00Z"
    assert first["truncated"] is True and first["next_after_id"] == 20
    second = await call(
        client,
        "gitea.search",
        {
            "kind": "comments",
            "number": 1999,
            "after_id": first["next_after_id"],
            "limit": 1,
        },
    )
    assert [c["id"] for c in second["results"]] == [30]
    assert second["truncated"] is False and second["next_after_id"] is None
    lookup.list_comments.assert_awaited_with(REPO, 1999, since=None)
    lookup.list_issues.assert_not_awaited()
    lookup.get_issue.assert_not_awaited()


async def test_comment_reader_masks_credential_echoes_and_uses_a_context_budget(client, lookup):
    lookup.list_comments.return_value = [
        {"id": 1, "body": "Authorization: token do-not-return-this\n" + "x" * 20000},
        {"id": 2, "body": "y" * 20000},
    ]
    result = await call(client, "gitea.search", {"kind": "comments", "number": 1999})
    assert len(result["results"]) == 1
    assert "do-not-return-this" not in result["results"][0]["body"]
    assert result["results"][0]["body"].endswith("x" * 20000)
    assert result["truncated"] is True and result["next_after_id"] == 1


async def test_one_large_comment_is_returned_whole_and_the_cursor_advances(client, lookup):
    lookup.list_comments.return_value = [{"id": 1, "body": "x" * 40000}, {"id": 2, "body": "next"}]
    result = await call(client, "gitea.search", {"kind": "comments", "number": 1999})
    assert result["results"] == [{"id": 1, "body": "x" * 40000}]
    assert result["next_after_id"] == 1 and result["truncated"] is True


async def test_comment_time_filter_reaches_client_and_empty_thread_has_no_next_page(client, lookup):
    from datetime import UTC, datetime

    result = await call(
        client,
        "gitea.search",
        {
            "kind": "comments",
            "number": 1999,
            "since": "2026-09-13T00:00:00Z",
            "after_id": 10,
        },
    )
    lookup.list_comments.assert_awaited_once_with(REPO, 1999, since=datetime(2026, 9, 13, tzinfo=UTC))
    assert result["count"] == 0 and result["results"] == []
    assert result["truncated"] is False and result["next_after_id"] is None


@pytest.mark.parametrize(
    "workflow,stage",
    [
        ("triage", "fix"),
        ("bugfix", "review"),
        ("bugfix", "adversarial-review"),
    ],
)
async def test_existing_readonly_workflows_can_read_thread_decisions(client, lookup, ctx, store, workflow, stage):
    path = Path(__file__).resolve().parents[1] / "workflows" / f"{workflow}.yaml"
    pod = load_workflow(path, Config()).stage(stage).pod
    await store.set_policy(ctx.attempt_id, Policy(tools=pod.tools))
    ctx.readonly_workspace = True
    lookup.list_comments.return_value = [{"id": 12, "body": "**[codex · review]** Accept the scoped change."}]
    result = await call(client, "gitea.search", {"kind": "comments", "number": 1999})
    assert result["results"][0]["body"] == "**[codex · review]** Accept the scoped change."
    lookup.list_comments.assert_awaited_once_with(REPO, 1999, since=None)


@pytest.mark.parametrize(
    "args",
    [
        {"kind": "comments"},
        {"kind": "comments", "number": 1, "after_id": -1},
        {"kind": "comments", "number": 1, "after_id": True},
        {"kind": "comments", "number": 1, "after_id": "2"},
        {"kind": "comments", "number": 1, "limit": -1},
        {"kind": "comments", "number": 1, "since": "yesterday"},
        {"kind": "comments", "number": 1, "since": "2026-09-13"},
        {"kind": "issues", "number": 1, "after_id": 1},
    ],
)
async def test_invalid_comment_reads_fail_before_forge_io(client, lookup, args):
    assert await call_err(client, "gitea.search", args)
    lookup.list_comments.assert_not_awaited()
    lookup.get_issue.assert_not_awaited()


@pytest.mark.parametrize("status", [403, 404])
async def test_comment_read_is_fail_closed_and_keeps_existing_policy(client, lookup, ctx, store, status):
    lookup.list_comments.side_effect = GiteaError(status, "thread unavailable")
    assert "thread unavailable" in await call_err(client, "gitea.search", {"kind": "comments", "number": 1})
    lookup.list_comments.reset_mock()
    await store.set_policy(ctx.attempt_id, Policy(tools=["git.status"]))
    denied = await call_err(client, "gitea.search", {"kind": "comments", "number": 1})
    assert "denied: gitea.search not in policy" in denied
    lookup.list_comments.assert_not_awaited()


@pytest.mark.parametrize("kind,method", [("pulls", "get_pr"), ("issues", "get_issue")])
async def test_number_fetches_one_closed_item_with_current_metadata(client, lookup, kind, method):
    result = await call(client, "gitea.search", {"kind": kind, "number": 1999})
    assert result["count"] == 1 and result["truncated"] is False
    assert result["results"] == [
        {
            "number": 1999,
            "title": "Current PR title",
            "body": "Complete current body",
            "head_sha": "current-head",
            "state": "closed",
        }
    ]
    getattr(lookup, method).assert_awaited_once_with(REPO, 1999)
    lookup.list_pulls.assert_not_awaited()
    lookup.list_issues.assert_not_awaited()


@pytest.mark.parametrize("value", [0, -1, True, 1.5, "1999"])
async def test_mcp_rejects_invalid_lookup_numbers_before_forge_io(client, lookup, value):
    assert await call_err(client, "gitea.search", {"number": value})
    lookup.get_issue.assert_not_awaited()
    lookup.list_issues.assert_not_awaited()


async def test_missing_exact_item_never_falls_back_to_a_listing(client, lookup):
    lookup.get_pr.side_effect = GiteaError(404, "requested PR not found")
    assert "not found" in await call_err(client, "gitea.search", {"kind": "pulls", "number": 1999})
    lookup.list_pulls.assert_not_awaited()


async def test_existing_listing_filters_and_result_limit_are_preserved(client, lookup):
    lookup.list_issues.side_effect = None
    lookup.list_issues.return_value = [
        {"number": 1, "updated_at": "2026-09-01"},
        {"number": 2, "updated_at": "2026-09-12"},
        {"number": 3, "updated_at": "2026-09-13"},
    ]
    result = await call(client, "gitea.search", {"state": "all", "labels": ["bug"], "since": "2026-09-10", "limit": 1})
    assert result["results"] == [{"number": 2, "updated_at": "2026-09-12"}]
    assert result["count"] == 1 and result["truncated"] is True
    lookup.list_issues.assert_awaited_once_with(REPO, labels=["bug"], state="all")
    lookup.get_issue.assert_not_awaited()


async def test_exact_lookup_keeps_the_attempt_tool_allowlist(client, lookup, ctx, store):
    await store.set_policy(ctx.attempt_id, Policy(tools=["git.status"]))
    assert "denied: gitea.search not in policy" in await call_err(client, "gitea.search", {"number": 1999})
    lookup.get_issue.assert_not_awaited()


@pytest.mark.parametrize("workflow", ["bugfix", "feature", "supervised-bugfix", "supervised-feature", "consolidate"])
async def test_code_review_policy_can_read_its_pr_through_the_broker(client, lookup, ctx, store, workflow):
    path = Path(__file__).resolve().parents[1] / "workflows" / f"{workflow}.yaml"
    pod = load_workflow(path, Config()).stage("review").pod
    await store.set_policy(ctx.attempt_id, Policy(tools=pod.tools))
    ctx.readonly_workspace = True
    result = await call(client, "gitea.search", {"kind": "pulls", "number": 1999})
    assert result["results"][0]["head_sha"] == "current-head"
    lookup.get_pr.assert_awaited_once_with(REPO, 1999)


@pytest.mark.parametrize(
    "workflow,stage", [("bugfix", "adversarial-review"), ("feature", "adversarial-review"), ("consolidate", "review")]
)
async def test_review_stage_can_record_a_session_bound_verdict_through_mcp(client, ctx, store, workflow, stage):
    path = Path(__file__).resolve().parents[1] / "workflows" / f"{workflow}.yaml"
    pod = load_workflow(path, Config()).stage(stage).pod
    ctx.readonly_workspace = True
    await store.set_policy(ctx.attempt_id, Policy(tools=pod.tools))
    assert "no active reviewer session" in await call_err(
        client,
        "review.verdict",
        {
            "verdict": "approved",
            "reason": "Inspected the current diff and CI evidence",
        },
    )
    await store.set_policy(ctx.attempt_id, Policy(tools=pod.tools, review_session="current-review"))
    result = await call(
        client,
        "review.verdict",
        {
            "verdict": "approved",
            "reason": "Inspected the current diff and CI evidence",
        },
    )
    records = await store.list_events(ctx.attempt_id, kind="review.result")
    assert len(records) == 1
    assert records[0].payload["session"] == "current-review"
    assert records[0].payload["head_sha"] == result["head_sha"]
    assert len(result["head_sha"]) == 40
