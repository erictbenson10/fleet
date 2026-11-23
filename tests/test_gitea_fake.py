"""Tests for the Gitea adapter: FakeGitea semantics + GiteaClient wire behaviour."""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

import fleet.gitea as gitea_mod
from fleet.gitea import (
    _MAX_PAGES,
    CIStatus,
    Comment,
    FakeGitea,
    GiteaClient,
    GiteaError,
    Issue,
    PullRequest,
    _normalize_title,
    _reduce_state,
)

REPO = "org/repo"
TOKEN = "s3cret-token"


# --------------------------------------------------------------------------- helpers


class Recorder:
    """Collects requests and replays a scripted list of responses."""

    def __init__(self, routes: list[tuple[str, Any]]) -> None:
        self.routes = routes
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        for method_path, response in self.routes:
            method, path = method_path.split(" ", 1)
            if request.method == method and request.url.path == path:
                return response(request) if callable(response) else response
        raise AssertionError(f"no route for {request.method} {request.url.path}")

    @property
    def paths(self) -> list[str]:
        return [f"{r.method} {r.url.path}" for r in self.requests]


def make_client(handler: Any) -> tuple[GiteaClient, httpx.AsyncClient]:
    """Build a GiteaClient wired to a MockTransport handler."""
    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return GiteaClient("https://git.example.com/", TOKEN, client=http), http


def body_of(request: httpx.Request) -> Any:
    """Decode a request's JSON body."""
    return json.loads(request.content)


def issue_json(number: int, title: str, labels: list[str] | None = None, **over: Any) -> dict[str, Any]:
    """A Gitea-shaped issue payload (labels are objects, body may be null)."""
    payload: dict[str, Any] = {
        "number": number,
        "title": title,
        "body": None,
        "labels": [{"id": 100 + i, "name": name} for i, name in enumerate(labels or [])],
        "state": "open",
        "comments": 0,
        "updated_at": "2026-01-01T00:00:00Z",
    }
    payload.update(over)
    return payload


def pr_json(number: int, branch: str, **over: Any) -> dict[str, Any]:
    """A Gitea-shaped pull payload (branch/sha nested under `head`)."""
    payload: dict[str, Any] = {
        "number": number,
        "title": "t",
        "body": "b",
        "head": {"ref": branch, "sha": "deadbeef"},
        "state": "open",
        "merged": False,
        "html_url": f"https://git.example.com/{REPO}/pulls/{number}",
    }
    payload.update(over)
    return payload


def paginated_pulls(
    prs: list[dict[str, Any]], default_limit: int = 20
) -> Callable[[httpx.Request], httpx.Response]:
    """A Gitea-shaped open-PR listing that honours `limit`/`page` and reports totals.

    Gitea's default page size is smaller than a fleet repo's open-PR backlog,
    so a lookup that reads one page does not see the whole list.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        limit = int(request.url.params.get("limit", str(default_limit)))
        page = int(request.url.params.get("page", "1"))
        start = (page - 1) * limit
        return httpx.Response(
            200, json=prs[start : start + limit], headers={"X-Total-Count": str(len(prs))}
        )

    return handler


# --------------------------------------------------------------------------- pure helpers


def test_normalize_title_collapses_case_punctuation_whitespace() -> None:
    assert _normalize_title("Fix: Map   crash!") == "fix map crash"
    assert _normalize_title("fix map crash") == "fix map crash"
    assert _normalize_title("  FIX -- map_crash  ") == "fix map crash"
    assert _normalize_title("Fix map crash") != _normalize_title("Fix map crashes")


@pytest.mark.parametrize(
    ("contexts", "expected"),
    [
        ({}, "unknown"),
        ({"a": "success"}, "success"),
        ({"a": "skipped"}, "success"),
        ({"a": "skipped", "b": "success"}, "success"),
        ({"a": "success", "b": "pending"}, "pending"),
        ({"a": "skipped", "b": "pending"}, "pending"),
        ({"a": "pending", "b": "failure"}, "failure"),
        ({"a": "success", "b": "error"}, "error"),
        ({"a": "weird"}, "unknown"),
    ],
)
def test_reduce_state_rules(contexts: dict[str, str], expected: str) -> None:
    assert _reduce_state(contexts) == expected


# --------------------------------------------------------------------------- FakeGitea


@pytest.mark.asyncio
async def test_seed_and_list_issues_label_filter() -> None:
    fake = FakeGitea()
    fake.seed_issue(REPO, 1, "Bug A", labels=["bug", "urgent"])
    fake.seed_issue(REPO, 2, "Bug B", labels=["bug"])
    fake.seed_issue(REPO, 3, "Feature C", labels=["enhancement"])

    assert len(await fake.list_issues(REPO)) == 3
    urgent = await fake.list_issues(REPO, labels=["urgent"])
    assert [i.number for i in urgent] == [1]
    bugs = await fake.list_issues(REPO, labels=["bug"])
    assert [i.number for i in bugs] == [1, 2]
    # Multiple labels are ANDed, matching Gitea's repo issue listing.
    both = await fake.list_issues(REPO, labels=["bug", "urgent"])
    assert [i.number for i in both] == [1]


@pytest.mark.asyncio
async def test_fake_list_issues_state_filter_and_close() -> None:
    fake = FakeGitea()
    fake.seed_issue(REPO, 1, "One")
    fake.seed_issue(REPO, 2, "Two")

    await fake.close_issue(REPO, 2)
    assert [i.number for i in await fake.list_issues(REPO)] == [1]
    assert [i.number for i in await fake.list_issues(REPO, state="closed")] == [2]
    assert [i.number for i in await fake.list_issues(REPO, state="all")] == [1, 2]


@pytest.mark.asyncio
async def test_fake_get_issue_missing_raises_gitea_error() -> None:
    fake = FakeGitea()
    with pytest.raises(GiteaError) as exc:
        await fake.get_issue(REPO, 99)
    assert exc.value.status == 404


@pytest.mark.asyncio
async def test_fake_reads_return_copies_not_internal_objects() -> None:
    fake = FakeGitea()
    fake.seed_issue(REPO, 1, "One", labels=["bug"])

    got = await fake.get_issue(REPO, 1)
    got.labels.append("tampered")
    got.title = "tampered"

    fresh = await fake.get_issue(REPO, 1)
    assert fresh.labels == ["bug"]
    assert fresh.title == "One"


@pytest.mark.asyncio
async def test_comment_with_marker_prepends_html_comment() -> None:
    fake = FakeGitea()
    fake.seed_issue(REPO, 1, "Test issue")

    c = await fake.comment(REPO, 1, "hello world", marker="fleet:run=42")
    assert c.body == "<!-- fleet:run=42 -->\nhello world"

    plain = await fake.comment(REPO, 1, "no marker")
    assert plain.body == "no marker"

    comments = await fake.list_comments(REPO, 1)
    assert [x.body for x in comments] == ["<!-- fleet:run=42 -->\nhello world", "no marker"]
    assert fake.comments_for(REPO, 1) == comments
    # The issue's comment counter tracks the store.
    assert (await fake.get_issue(REPO, 1)).comments == 2


@pytest.mark.asyncio
async def test_set_labels_add_remove_returns_final_set() -> None:
    fake = FakeGitea()
    fake.seed_issue(REPO, 1, "Issue", labels=["a", "b"])

    final = await fake.set_labels(REPO, 1, add=["c"], remove=["a"])
    assert final == ["b", "c"]
    assert fake.labels_for(REPO, 1) == ["b", "c"]
    # Labels are reflected on the issue itself, which is what admission reads.
    assert (await fake.get_issue(REPO, 1)).labels == ["b", "c"]


@pytest.mark.asyncio
async def test_open_or_update_pr_same_head_returns_same_number_updated_body() -> None:
    fake = FakeGitea()

    pr1 = await fake.open_or_update_pr(REPO, head="fix-thing", base="main", title="Fix thing", body="v1")
    pr2 = await fake.open_or_update_pr(REPO, head="fix-thing", base="main", title="Fix thing v2", body="v2")

    assert pr1.number == pr2.number
    assert pr2.body == "v2"
    assert pr2.title == "Fix thing v2"
    assert len(fake.prs[REPO]) == 1

    other = await fake.open_or_update_pr(REPO, head="other", base="main", title="Other", body="x")
    assert other.number != pr1.number
    assert len(fake.prs[REPO]) == 2


@pytest.mark.asyncio
async def test_fake_get_pr_for_branch_and_merge() -> None:
    fake = FakeGitea()
    assert await fake.get_pr_for_branch(REPO, "nope") is None

    pr = await fake.open_or_update_pr(REPO, head="feat", base="main", title="T", body="B")
    found = await fake.get_pr_for_branch(REPO, "feat")
    assert found is not None and found.number == pr.number

    assert await fake.merge_pr(REPO, pr.number) is True
    assert fake.prs[REPO][0].merged is True
    assert await fake.get_pr_for_branch(REPO, "feat") is None
    # Merging again (or an unknown number) is False, not an exception.
    assert await fake.merge_pr(REPO, pr.number) is False
    assert await fake.merge_pr(REPO, 999) is False


@pytest.mark.asyncio
async def test_create_issue_dedups_on_normalized_title() -> None:
    fake = FakeGitea()
    fake.seed_issue(REPO, 1, "Fix: Map crash!")

    existing = await fake.create_issue(REPO, title="fix map crash", body="details")
    assert existing.number == 1
    assert existing.body == ""  # the existing issue is returned untouched

    new = await fake.create_issue(REPO, title="Add feature X", body="", labels=["from:agent"])
    assert new.number == 2
    assert new.labels == ["from:agent"]

    # A closed issue does not suppress creation.
    await fake.close_issue(REPO, 1)
    fresh = await fake.create_issue(REPO, title="Fix map crash", body="again")
    assert fresh.number == 3


@pytest.mark.asyncio
async def test_combined_status_reduction_rules() -> None:
    fake = FakeGitea()

    fake.set_ci(REPO, "sha1", "success", {"lint": "skipped", "build": "success"})
    assert (await fake.combined_status(REPO, "sha1")).state == "success"

    # The declared state is ignored; the contexts decide (pending beats success).
    fake.set_ci(REPO, "sha2", "success", {"lint": "success", "build": "pending"})
    assert (await fake.combined_status(REPO, "sha2")).state == "pending"

    # failure beats pending
    fake.set_ci(REPO, "sha3", "pending", {"lint": "pending", "build": "failure"})
    assert (await fake.combined_status(REPO, "sha3")).state == "failure"

    fake.set_ci(REPO, "sha4", "failure", {})
    assert (await fake.combined_status(REPO, "sha4")).state == "unknown"

    empty = await fake.combined_status(REPO, "nonexistent")
    assert empty.state == "unknown"
    assert empty.contexts == {}

    # set_ci without contexts records one 'default' context.
    fake.set_ci(REPO, "sha5", "failure")
    s5 = await fake.combined_status(REPO, "sha5")
    assert s5.state == "failure"
    assert s5.contexts == {"default": "failure"}


@pytest.mark.asyncio
async def test_branch_exists_false_by_default() -> None:
    fake = FakeGitea()
    assert await fake.branch_exists(REPO, "main") is False
    fake.seed_branch(REPO, "main")
    assert await fake.branch_exists(REPO, "main") is True
    assert await fake.branch_exists(REPO, "other") is False


@pytest.mark.asyncio
async def test_fake_ensure_labels_records_calls_and_creates_nothing() -> None:
    """The fake applies any label name on demand, so ensure_labels is a no-op —
    but the daemon's startup call is recorded for the tests that assert it."""
    fake = FakeGitea()
    assert await fake.ensure_labels(REPO, ["from:agent", "review:held", "from:agent"]) == []
    assert fake.ensure_calls == [(REPO, ("from:agent", "review:held"))]
    fake.fail("ensure_labels")
    with pytest.raises(GiteaError):
        await fake.ensure_labels(REPO, ["bug"])
    assert fake.calls.get("ensure_labels") == 2


def test_fake_has_the_whole_client_surface() -> None:
    """FakeGitea must expose every GiteaClient method with the same signature."""
    for name, member in vars(GiteaClient).items():
        if name.startswith("_") or not inspect.iscoroutinefunction(member):
            continue
        fake_member = getattr(FakeGitea, name, None)
        assert fake_member is not None, f"FakeGitea is missing {name}"
        assert inspect.signature(fake_member) == inspect.signature(member), f"signature drift on {name}"


# --------------------------------------------------------------------------- GiteaClient


@pytest.mark.asyncio
async def test_gitea_client_auth_header_and_combined_status_path() -> None:
    """Authorization header shape, the combined endpoint, and Gitea's `status` key."""
    rec = Recorder(
        [
            (
                "GET /api/v1/repos/org/repo/commits/abc123/status",
                httpx.Response(
                    200,
                    json={
                        "sha": "abc123",
                        "state": "pending",  # the combined field is deliberately re-derived
                        "total_count": 3,
                        "statuses": [
                            {"context": "build", "status": "success"},
                            {"context": "lint", "status": "skipped"},
                            {"context": "e2e", "status": "pending"},
                        ],
                    },
                ),
            )
        ]
    )
    client, http = make_client(rec)

    status = await client.combined_status(REPO, "abc123")

    assert status.state == "pending"
    assert status.contexts == {"build": "success", "lint": "skipped", "e2e": "pending"}
    assert rec.paths == ["GET /api/v1/repos/org/repo/commits/abc123/status"]
    assert "/statuses" not in str(rec.requests[0].url)  # combined, singular
    assert rec.requests[0].headers["Authorization"] == f"token {TOKEN}"
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_combined_status_all_skipped_is_success_and_empty_is_unknown() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/sha_skipped/status"):
            # 'state' key instead of 'status': older/other Gitea serializations.
            return httpx.Response(200, json={"statuses": [{"context": "ci", "state": "skipped"}]})
        return httpx.Response(200, json={"state": "", "statuses": []})

    client, http = make_client(handler)
    assert (await client.combined_status(REPO, "sha_skipped")).state == "success"
    assert (await client.combined_status(REPO, "sha_none")).state == "unknown"
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_parses_gitea_wire_shapes() -> None:
    """Labels are objects, body may be null, comment users are objects."""
    rec = Recorder(
        [
            (
                "GET /api/v1/repos/org/repo/issues/7",
                httpx.Response(200, json=issue_json(7, "Broken", ["bug", "priority:high"], comments=2)),
            ),
            (
                "GET /api/v1/repos/org/repo/issues/7/comments",
                httpx.Response(
                    200,
                    json=[
                        {"id": 2, "body": "second", "user": {"login": "bob"}, "created_at": "2026-01-02T00:00:00Z"},
                        {"id": 1, "body": "first", "user": {"login": "alice"}, "created_at": "2026-01-01T00:00:00Z"},
                    ],
                ),
            ),
        ]
    )
    client, http = make_client(rec)

    issue = await client.get_issue(REPO, 7)
    assert isinstance(issue, Issue)
    assert issue.labels == ["bug", "priority:high"]
    assert issue.body == ""  # null body coerced, not a validation error
    assert issue.comments == 2

    comments = await client.list_comments(REPO, 7)
    assert [c.id for c in comments] == [1, 2]  # chronological
    assert [c.user for c in comments] == ["alice", "bob"]
    assert isinstance(comments[0], Comment)
    await http.aclose()


def test_pr_from_api_mergeable_null_is_unknown_not_a_verdict() -> None:
    """The stale-base sweep (#408) must act on a PR the server has not judged.

    The pulls list endpoint can leave `mergeable` null, the way it leaves
    `merged` null; absent and null both mean "no verdict yet" and must parse
    as mergeable. Only an explicit `false` — a server that says "cannot be
    merged" — is one this fleet acts on.
    """
    payload = {"number": 7, "head": {"ref": "b", "sha": "s"}, "base": {"ref": "master"}}
    assert gitea_mod._pr_from_api(dict(payload)).mergeable is True  # absent
    assert gitea_mod._pr_from_api({**payload, "mergeable": None}).mergeable is True  # null
    assert gitea_mod._pr_from_api({**payload, "mergeable": True}).mergeable is True
    assert gitea_mod._pr_from_api({**payload, "mergeable": False}).mergeable is False


@pytest.mark.asyncio
async def test_gitea_client_list_issues_paginates_until_short_page() -> None:
    calls: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        calls.append(params)
        page = int(params["page"])
        if page == 1:
            return httpx.Response(200, json=[issue_json(n, f"I{n}") for n in range(1, 51)])
        if page == 2:
            return httpx.Response(200, json=[issue_json(n, f"I{n}") for n in range(51, 54)])
        raise AssertionError("must stop after the short page")

    client, http = make_client(handler)
    issues = await client.list_issues(REPO, labels=["bug", "ready"], state="open")

    assert len(issues) == 53
    assert len(calls) == 2
    assert calls[0]["limit"] == "50"
    assert calls[0]["labels"] == "bug,ready"
    assert calls[0]["state"] == "open"
    assert calls[0]["type"] == "issues"  # PRs must not pollute the issue list
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_parses_label_objects_into_names() -> None:
    """Gitea returns labels as objects; the loop's trigger check reads `Issue.labels`.

    If this parse ever returned `[]`, every issue would look untriggered — and
    the reverse mistake (trusting the server's `labels=` filter instead of these
    names) is what opened runs on unlabelled issues.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        if int(dict(request.url.params)["page"]) > 1:
            return httpx.Response(200, json=[])
        return httpx.Response(
            200,
            json=[
                issue_json(1, "Labelled", labels=["fleet", "area:client"]),
                {**issue_json(2, "No labels key"), "labels": None},
                {**issue_json(3, "Odd shapes"), "labels": [{"id": 1}, {"name": "bug"}, "chore", ""]},
            ],
        )

    client, http = make_client(handler)
    issues = await client.list_issues(REPO, labels=["fleet"])
    assert [i.labels for i in issues] == [["fleet", "area:client"], [], ["bug", "chore"]]
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_comment_marker_and_body() -> None:
    rec = Recorder(
        [
            (
                "POST /api/v1/repos/org/repo/issues/3/comments",
                lambda req: httpx.Response(
                    201,
                    json={
                        "id": 11,
                        "body": body_of(req)["body"],
                        "user": {"login": "claude-bot"},
                        "created_at": "2026-01-01T00:00:00Z",
                    },
                ),
            )
        ]
    )
    client, http = make_client(rec)
    created = await client.comment(REPO, 3, "done", marker="fleet:run=9")
    assert created.body == "<!-- fleet:run=9 -->\ndone"
    assert created.user == "claude-bot"
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_set_labels_resolves_names_to_ids() -> None:
    posted: list[Any] = []
    deleted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == "/api/v1/repos/org/repo/labels":
            return httpx.Response(200, json=[{"id": 5, "name": "in-progress"}, {"id": 6, "name": "queued"}])
        if request.method == "POST" and path == "/api/v1/repos/org/repo/issues/4/labels":
            posted.append(body_of(request))
            return httpx.Response(200, json=[{"id": 5, "name": "in-progress"}])
        if request.method == "DELETE" and path.startswith("/api/v1/repos/org/repo/issues/4/labels/"):
            deleted.append(path.rsplit("/", 1)[-1])
            return httpx.Response(204)
        if request.method == "GET" and path == "/api/v1/repos/org/repo/issues/4":
            return httpx.Response(200, json=issue_json(4, "T", ["in-progress"]))
        raise AssertionError(f"unexpected {request.method} {path}")

    client, http = make_client(handler)
    final = await client.set_labels(REPO, 4, add=["in-progress"], remove=["queued"])

    assert posted == [{"labels": [5]}]  # ids, not names
    assert deleted == ["6"]  # delete by id
    assert final == ["in-progress"]
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_set_labels_refreshes_cache_then_errors_on_unknown_label() -> None:
    label_pages = [
        [{"id": 5, "name": "in-progress"}],
        [{"id": 5, "name": "in-progress"}, {"id": 7, "name": "just-created"}],
    ]
    fetches = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/repos/org/repo/labels":
            payload = label_pages[min(fetches["n"], len(label_pages) - 1)]
            fetches["n"] += 1
            return httpx.Response(200, json=payload)
        if request.method == "POST":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=issue_json(4, "T", ["in-progress", "just-created"]))

    client, http = make_client(handler)

    # A label created after the cache was warmed is found on refresh.
    await client.set_labels(REPO, 4, add=["in-progress"])
    final = await client.set_labels(REPO, 4, add=["just-created"])
    assert final == ["in-progress", "just-created"]

    # A label the repo genuinely does not have is an error, never a silent drop.
    with pytest.raises(GiteaError) as exc:
        await client.set_labels(REPO, 4, add=["nonexistent"])
    assert exc.value.status == 404
    assert "nonexistent" in exc.value.message
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_ensure_labels_creates_only_the_missing_ones() -> None:
    """#106: one idempotent POST per missing label; a re-run creates nothing.

    A park label 404s against a repo that lacks it (a park with no human
    signal), so fleetd creates the labels it applies on every startup.
    """
    import re

    labels: dict[int, str] = {5: "from:agent", 6: "bug"}
    state = {"next_id": 100}
    posted: list[dict[str, Any]] = []
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        paths.append(f"{request.method} {path}")
        if request.method == "GET" and path == f"/api/v1/repos/{REPO}/labels":
            return httpx.Response(200, json=[{"id": i, "name": n} for i, n in labels.items()])
        if request.method == "POST" and path == f"/api/v1/repos/{REPO}/labels":
            body = body_of(request)
            posted.append(body)
            state["next_id"] += 1
            labels[state["next_id"]] = body["name"]
            return httpx.Response(201, json={"id": state["next_id"], "name": body["name"], "color": body["color"]})
        raise AssertionError(f"unexpected {request.method} {path}")

    client, http = make_client(handler)

    created = await client.ensure_labels(REPO, ["from:agent", "review:held", "review:advisory"])
    assert created == ["review:held", "review:advisory"]  # the existing one is never touched
    assert [b["name"] for b in posted] == ["review:held", "review:advisory"]
    assert all(re.fullmatch(r"[0-9a-f]{6}", b["color"]) for b in posted)  # Gitea wants #less hex

    # The created label is usable immediately: the cache already knows its id.
    assert (await client._label_map(REPO))["review:held"] == 101
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_ensure_labels_is_idempotent_on_a_rerun() -> None:
    """The second startup sees the labels it created: zero POSTs."""
    labels: dict[int, str] = {}
    state = {"next_id": 100}
    posts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == f"/api/v1/repos/{REPO}/labels":
            return httpx.Response(200, json=[{"id": i, "name": n} for i, n in labels.items()])
        if request.method == "POST" and path == f"/api/v1/repos/{REPO}/labels":
            body = body_of(request)
            state["next_id"] += 1
            labels[state["next_id"]] = body["name"]
            posts["n"] += 1
            return httpx.Response(201, json={"id": state["next_id"], "name": body["name"], "color": "000000"})
        raise AssertionError(f"unexpected {request.method} {path}")

    client, http = make_client(handler)
    wanted = ["from:agent", "review:held", "review:advisory", "agent-ready"]
    assert await client.ensure_labels(REPO, wanted) == wanted
    assert posts["n"] == 4
    assert await client.ensure_labels(REPO, wanted) == []
    assert posts["n"] == 4, "re-running must not POST again"
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_ensure_labels_skips_labels_the_token_cannot_create(caplog) -> None:
    """A repo the token cannot write: the create 403s. The other labels are still
    created and the daemon is not told to die — the park will show labelled=false."""
    import logging

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == f"/api/v1/repos/{REPO}/labels":
            return httpx.Response(200, json=[])
        if request.method == "POST" and path == f"/api/v1/repos/{REPO}/labels":
            name = body_of(request)["name"]
            if name == "review:held":
                return httpx.Response(403, json={"message": "must have Admin role"})
            return httpx.Response(201, json={"id": 11, "name": name, "color": "000000"})
        raise AssertionError(f"unexpected {request.method} {path}")

    client, http = make_client(handler)
    with caplog.at_level(logging.WARNING, logger="fleet.gitea"):
        created = await client.ensure_labels(REPO, ["review:held", "from:agent"])
    assert created == ["from:agent"]
    assert any("review:held" in r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING), caplog.text
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_open_or_update_pr_409_patches_existing() -> None:
    rec = Recorder(
        [
            ("POST /api/v1/repos/org/repo/pulls", httpx.Response(409, json={"message": "pull request already exists"})),
            (
                "GET /api/v1/repos/org/repo/pulls",
                httpx.Response(200, json=[pr_json(2, "other-branch"), pr_json(12, "feat/x")]),
            ),
            (
                "PATCH /api/v1/repos/org/repo/pulls/12",
                httpx.Response(200, json=pr_json(12, "feat/x", title="New title", body="New body")),
            ),
        ]
    )
    client, http = make_client(rec)

    pr = await client.open_or_update_pr(REPO, head="feat/x", base="master", title="New title", body="New body")

    assert isinstance(pr, PullRequest)
    assert pr.number == 12  # the PR for *our* head, not the first in the list
    assert pr.head_branch == "feat/x"
    assert pr.head_sha == "deadbeef"
    assert pr.body == "New body"
    assert rec.paths == [
        "POST /api/v1/repos/org/repo/pulls",
        "GET /api/v1/repos/org/repo/pulls",
        "PATCH /api/v1/repos/org/repo/pulls/12",
    ]
    lookup = rec.requests[1].url.params
    assert lookup["state"] == "open"
    assert lookup["head"] == "org:feat/x"
    assert body_of(rec.requests[2]) == {"title": "New title", "body": "New body"}
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_open_or_update_pr_409_finds_pr_past_first_page() -> None:
    """The 409's existing PR sits past the first page of the open listing.

    A fleet repo carries one open PR per parked run, so a retrying branch's
    PR can sit well past the first page. The 409 fallback must read the whole
    listing and match `head.ref`, not just the first page — or it re-raises
    the 409 and the loop pushes into it again and again (cornerstone/fleet#280).
    """
    prs = [pr_json(n, f"fix/issue-{n}-old") for n in range(1, 56)]
    prs[52] = pr_json(53, "fix/issue-280-retry")

    rec = Recorder(
        [
            (
                "POST /api/v1/repos/org/repo/pulls",
                httpx.Response(409, json={"message": "pull request already exists for these targets"}),
            ),
            ("GET /api/v1/repos/org/repo/pulls", paginated_pulls(prs)),
            (
                "PATCH /api/v1/repos/org/repo/pulls/53",
                httpx.Response(200, json=pr_json(53, "fix/issue-280-retry", title="New title", body="New body")),
            ),
        ]
    )
    client, http = make_client(rec)

    pr = await client.open_or_update_pr(
        REPO, head="fix/issue-280-retry", base="master", title="New title", body="New body"
    )

    assert pr.number == 53  # the existing PR for our head, found past page one
    assert pr.head_branch == "fix/issue-280-retry"
    assert pr.body == "New body"
    assert "PATCH /api/v1/repos/org/repo/pulls/53" in rec.paths
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_get_pr_for_branch_finds_pr_past_first_page() -> None:
    """`get_pr_for_branch` sees the same full listing as the 409 fallback does."""
    prs = [pr_json(n, f"fix/issue-{n}-old") for n in range(1, 56)]
    prs[52] = pr_json(53, "fix/issue-280-retry")

    client, http = make_client(paginated_pulls(prs))
    pr = await client.get_pr_for_branch(REPO, "fix/issue-280-retry")

    assert pr is not None, "the branch's open PR exists; one page of the listing is not the list"
    assert pr.number == 53
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_open_pr_first_time_returns_created_pr() -> None:
    rec = Recorder([("POST /api/v1/repos/org/repo/pulls", httpx.Response(201, json=pr_json(1, "feat/x")))])
    client, http = make_client(rec)
    pr = await client.open_or_update_pr(REPO, head="feat/x", base="master", title="T", body="B")
    assert pr.number == 1
    assert rec.paths == ["POST /api/v1/repos/org/repo/pulls"]
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_open_pr_non_409_error_propagates() -> None:
    rec = Recorder([("POST /api/v1/repos/org/repo/pulls", httpx.Response(422, json={"message": "base is invalid"}))])
    client, http = make_client(rec)
    with pytest.raises(GiteaError) as exc:
        await client.open_or_update_pr(REPO, head="h", base="nope", title="T", body="B")
    assert exc.value.status == 422
    assert exc.value.message == "base is invalid"
    assert rec.paths == ["POST /api/v1/repos/org/repo/pulls"]  # no lookup, no PATCH
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_get_pr_for_branch_none_and_404() -> None:
    client, http = make_client(lambda request: httpx.Response(200, json=[]))
    assert await client.get_pr_for_branch(REPO, "feat/x") is None
    await http.aclose()

    client, http = make_client(lambda request: httpx.Response(404, json={"message": "repo not found"}))
    assert await client.get_pr_for_branch(REPO, "feat/x") is None  # 404 is contractual
    await http.aclose()

    client, http = make_client(lambda request: httpx.Response(500, json={"message": "boom"}))
    with pytest.raises(GiteaError):
        await client.get_pr_for_branch(REPO, "feat/x")
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_get_pr_for_branch_filters_head_client_side() -> None:
    """Older Gitea ignores the head filter, so the client must filter too."""
    client, http = make_client(
        lambda request: httpx.Response(200, json=[pr_json(1, "someone-else"), pr_json(2, "mine")])
    )
    pr = await client.get_pr_for_branch(REPO, "mine")
    assert pr is not None and pr.number == 2
    assert await client.get_pr_for_branch(REPO, "absent") is None
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_merge_pr_sends_do_style() -> None:
    bodies: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(body_of(request))
        return httpx.Response(200)

    client, http = make_client(handler)
    assert await client.merge_pr(REPO, 5) is True
    assert await client.merge_pr(REPO, 5, style="rebase", title="Squashed title") is True
    assert bodies[0] == {"Do": "squash"}
    assert bodies[1] == {"Do": "rebase", "MergeTitleField": "Squashed title"}
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_create_issue_dedups_before_posting() -> None:
    posts: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/v1/repos/org/repo/issues":
            return httpx.Response(200, json=[issue_json(3, "Fix: Map crash!", ["bug"])])
        posts.append(request)
        return httpx.Response(201, json=issue_json(99, "new"))

    client, http = make_client(handler)
    found = await client.create_issue(REPO, title="fix   map crash", body="whatever")
    assert found.number == 3
    assert posts == []  # nothing was created
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_create_issue_creates_with_label_ids_when_new() -> None:
    sent: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == "/api/v1/repos/org/repo/issues":
            return httpx.Response(200, json=[])
        if request.method == "GET" and path == "/api/v1/repos/org/repo/labels":
            return httpx.Response(200, json=[{"id": 9, "name": "from:agent"}])
        sent.append(body_of(request))
        return httpx.Response(201, json=issue_json(4, "Brand new", ["from:agent"]))

    client, http = make_client(handler)
    created = await client.create_issue(REPO, title="Brand new", body="body", labels=["from:agent"])
    assert created.number == 4
    assert sent == [{"title": "Brand new", "body": "body", "labels": [9]}]
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_close_issue_patches_state() -> None:
    rec = Recorder([("PATCH /api/v1/repos/org/repo/issues/8", httpx.Response(200, json=issue_json(8, "x")))])
    client, http = make_client(rec)
    assert await client.close_issue(REPO, 8) is None
    assert body_of(rec.requests[0]) == {"state": "closed"}
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_branch_exists_404_is_not_an_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/branches/master"):
            return httpx.Response(200, json={"name": "master"})
        if request.url.path.endswith("/branches/gone"):
            return httpx.Response(404, json={"message": "branch does not exist"})
        return httpx.Response(500, json={"message": "boom"})

    client, http = make_client(handler)
    assert await client.branch_exists(REPO, "master") is True
    assert await client.branch_exists(REPO, "gone") is False
    with pytest.raises(GiteaError) as exc:
        await client.branch_exists(REPO, "explode")
    assert exc.value.status == 500
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_retries_idempotent_gets_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gitea_mod, "_BACKOFFS", (0.0, 0.0, 0.0))
    attempts = {"get": 0, "post": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            attempts["get"] += 1
            if attempts["get"] < 4:
                raise httpx.ConnectError("boom", request=request)
            return httpx.Response(200, json={"name": "master"})
        attempts["post"] += 1
        raise httpx.ConnectError("boom", request=request)

    client, http = make_client(handler)

    assert await client.branch_exists(REPO, "master") is True
    assert attempts["get"] == 4  # initial + 3 retries

    with pytest.raises(httpx.ConnectError):
        await client.comment(REPO, 1, "hi")
    assert attempts["post"] == 1  # writes are never retried
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_gives_up_after_three_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gitea_mod, "_BACKOFFS", (0.0, 0.0, 0.0))
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        raise httpx.ConnectError("boom", request=request)

    client, http = make_client(handler)
    with pytest.raises(httpx.ConnectError):
        await client.get_issue(REPO, 1)
    assert calls["n"] == 4
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_error_carries_status_and_message_without_the_token() -> None:
    client, http = make_client(
        lambda request: httpx.Response(403, json={"message": "token does not have required scope"})
    )
    with pytest.raises(GiteaError) as exc:
        await client.get_issue(REPO, 1)

    err = exc.value
    assert err.status == 403
    assert err.message == "token does not have required scope"
    assert TOKEN not in str(err)
    assert TOKEN not in repr(err)
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_does_not_mutate_injected_client_headers() -> None:
    """The token rides on the request, never on a shared AsyncClient."""
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"name": "master"})))
    client = GiteaClient("https://git.example.com", TOKEN, client=http)
    await client.branch_exists(REPO, "master")
    assert "authorization" not in {k.lower() for k in http.headers}
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_base_url_trailing_slash_is_normalized() -> None:
    rec = Recorder([("GET /api/v1/repos/org/repo/branches/master", httpx.Response(200, json={"name": "master"}))])
    client, http = make_client(rec)  # constructed with a trailing slash
    assert await client.branch_exists(REPO, "master") is True
    assert str(rec.requests[0].url).startswith("https://git.example.com/api/v1/")
    await http.aclose()


def test_ci_status_model_shape() -> None:
    s = CIStatus(state="success", contexts={"build": "skipped"})
    assert s.state == "success"
    assert s.contexts == {"build": "skipped"}


async def test_ci_diagnostics_scope_latest_run_and_bounded_job_logs():
    def handler(request):
        path = request.url.path
        if path.endswith("/actions/runs"):
            return httpx.Response(
                200,
                json={
                    "workflow_runs": [
                        {"id": 3, "head_sha": "head", "path": "ci.yml"},
                        {"id": 2, "head_sha": "head", "path": "ci.yml"},
                        {"id": 1, "head_sha": "old", "path": "other.yml"},
                    ]
                },
            )
        if path.endswith("/actions/runs/3/jobs"):
            return httpx.Response(
                200, json={"jobs": [{"id": 7, "run_id": 3, "head_sha": "head", "status": "failure", "name": "tests"}]}
            )
        if path.endswith("/actions/jobs/7"):
            return httpx.Response(200, json={"head_sha": "head"})
        if path.endswith("/actions/jobs/7/logs"):
            return httpx.Response(200, text="x" * 20000 + "FAILED tests/test_gate.py")
        raise AssertionError(path)

    client, http = make_client(handler)
    result = await client.ci_diagnostics(REPO, "head")
    assert len(result["jobs"]) == 1
    assert result["jobs"][0]["run_id"] == 3
    assert len(result["jobs"][0]["log_excerpt"]) == 12000
    assert result["jobs"][0]["log_excerpt"].endswith("FAILED tests/test_gate.py")
    with pytest.raises(GiteaError, match="current head"):
        await client.job_log(REPO, 7, sha="another-head")
    await http.aclose()


async def test_combined_status_keeps_newest_duplicate_context():
    client, http = make_client(
        lambda request: httpx.Response(
            200,
            json={
                "statuses": [
                    {"context": "tests", "status": "success", "id": 9},
                    {"context": "tests", "status": "failure", "id": 8},
                ]
            },
        )
    )
    assert (await client.combined_status(REPO, "head")).state == "success"
    await http.aclose()


async def test_merge_request_is_bound_to_the_approved_head():
    bodies = []

    def handler(request):
        payload = body_of(request)
        bodies.append(payload)
        return httpx.Response(409, json={"message": "head out of date"})

    client, http = make_client(handler)
    with pytest.raises(GiteaError) as conflict:
        await client.merge_pr(REPO, 5, expected_head="approved-sha")
    assert conflict.value.status == 409
    assert bodies == [{"Do": "squash", "head_commit_id": "approved-sha"}]
    await http.aclose()


async def test_fake_provider_refuses_a_push_after_review_without_merging_it():
    fake = FakeGitea()
    pr = await fake.open_or_update_pr(REPO, head="fix", base="master", title="Fix", body="refs #1")
    approved_sha = pr.head_sha
    fake.prs[REPO][0].head_sha = "pushed-after-review"
    with pytest.raises(GiteaError) as conflict:
        await fake.merge_pr(REPO, pr.number, expected_head=approved_sha)
    assert conflict.value.status == 409
    assert not fake.prs[REPO][0].merged
    assert fake.prs[REPO][0].state == "open"
    assert await fake.merge_pr(REPO, pr.number, expected_head="pushed-after-review") is True

# --------------------------------------------------------------------------- actions API


def run_json(run_id: int, path: str, **over: Any) -> dict[str, Any]:
    """A Gitea-shaped `workflow_runs[]` entry.

    The shape is copied from a live 2026-09-04 response on
    `git.example.internal`: `head_branch` is present on push runs and *absent*
    on pull-request runs, the workflow is only ever named inside `path`, and
    the actor is a full user object.
    """
    payload: dict[str, Any] = {
        "id": run_id,
        "run_number": run_id,
        "path": path,
        "event": "push",
        "head_sha": "9f437f92e7f536b94752ee21d1370d08626afdf4",
        "display_title": "fix(deploy): stop reinstalling the retired LLM (#1529)",
        "status": "completed",
        "conclusion": "failure",
        "started_at": "2026-09-04T21:59:06-07:00",
        "completed_at": "2026-09-04T22:08:22-07:00",
        "html_url": f"https://git.example.com/org/repo/actions/runs/{run_id}",
        "actor": {"login": "rickbob", "username": "rickbob"},
    }
    payload.update(over)
    return payload


@pytest.mark.asyncio
async def test_gitea_client_list_action_runs_shapes_and_client_side_filters() -> None:
    """`path` names the workflow and the ref; branch/since are filtered here, not by Gitea."""
    rec = Recorder(
        [
            (
                "GET /api/v1/repos/org/repo/actions/runs",
                httpx.Response(
                    200,
                    json={
                        "total_count": 484,
                        "workflow_runs": [
                            run_json(2410, "ci.yml@refs/heads/master", head_branch="master"),
                            # A PR run: Gitea omits head_branch entirely.
                            run_json(2230, "ci.yml@refs/pull/1474/head"),
                            run_json(
                                2099,
                                "ci.yml@refs/heads/master",
                                head_branch="master",
                                started_at="2026-09-02T23:05:25-07:00",
                                completed_at="2026-09-02T23:14:00-07:00",
                            ),
                        ],
                    },
                ),
            )
        ]
    )
    client, http = make_client(rec)

    runs = await client.list_action_runs(REPO, status="failure")
    assert [(r.id, r.workflow, r.branch) for r in runs] == [
        (2410, "ci", "master"),
        (2230, "ci", None),
        (2099, "ci", "master"),
    ]
    assert runs[0].actor == "rickbob"
    assert runs[0].title.startswith("fix(deploy):")
    assert dict(rec.requests[0].url.params) == {"limit": "50", "status": "failure"}

    on_master = await client.list_action_runs(REPO, status="failure", branch="master")
    assert [r.id for r in on_master] == [2410, 2099]

    since = datetime(2026, 9, 4, 0, 0, tzinfo=UTC)
    assert [r.id for r in await client.list_action_runs(REPO, branch="master", since=since)] == [2410]
    await http.aclose()


@pytest.mark.asyncio
async def test_gitea_client_action_jobs_and_log_tail_paths() -> None:
    """Jobs come from the run; logs come from `/actions/jobs/{id}/logs` as text/plain."""
    log = "\n".join(f"2026-09-05T05:0{i}:00.000Z line {i}" for i in range(6))
    rec = Recorder(
        [
            (
                "GET /api/v1/repos/org/repo/actions/runs/2410/jobs",
                httpx.Response(
                    200,
                    json={
                        "total_count": 2,
                        "jobs": [
                            {
                                "id": 19972,
                                "run_id": 2410,
                                "name": "deploy-staging",
                                "status": "completed",
                                "conclusion": "failure",
                                "started_at": "2026-09-05T05:03:31Z",
                                "completed_at": "2026-09-05T05:08:22Z",
                                "html_url": "https://git.example.com/org/repo/actions/runs/2410/jobs/19972",
                            },
                            {"id": 19963, "run_id": 2410, "name": "ingest-ci", "conclusion": "success"},
                        ],
                    },
                ),
            ),
            (
                "GET /api/v1/repos/org/repo/actions/jobs/19972/logs",
                httpx.Response(200, text=log, headers={"content-type": "text/plain; charset=utf-8"}),
            ),
        ]
    )
    client, http = make_client(rec)

    jobs = await client.list_action_jobs(REPO, 2410)
    assert [(j.id, j.name, j.conclusion) for j in jobs] == [
        (19972, "deploy-staging", "failure"),
        (19963, "ingest-ci", "success"),
    ]

    tail = await client.action_job_log_tail(REPO, 2410, 19972, 2)
    assert tail == ["2026-09-05T05:04:00.000Z line 4", "2026-09-05T05:05:00.000Z line 5"]
    # The run id is not in the log path — Gitea 404s `/runs/{run}/jobs/{job}/logs`.
    assert rec.paths[-1] == "GET /api/v1/repos/org/repo/actions/jobs/19972/logs"
    await http.aclose()


@pytest.mark.asyncio
async def test_fake_actions_surface_matches_the_client_filters() -> None:
    """FakeGitea sorts newest id first and applies the same branch/status/since filters."""
    fake = FakeGitea()
    fake.seed_action_run(REPO, 2099, branch="master", completed_at="2026-09-02T23:14:00Z")
    fake.seed_action_run(REPO, 2230, branch=None, completed_at="2026-09-04T20:00:00Z")
    fake.seed_action_run(REPO, 2410, branch="master", completed_at="2026-09-04T22:08:22Z")
    fake.seed_action_job(REPO, 2410, 19972, "deploy-staging", log=["a", "b", "c"])

    assert [r.id for r in await fake.list_action_runs(REPO, status="failure")] == [2410, 2230, 2099]
    assert [r.id for r in await fake.list_action_runs(REPO, branch="master")] == [2410, 2099]
    since = datetime(2026, 9, 4, 0, 0, tzinfo=UTC)
    assert [r.id for r in await fake.list_action_runs(REPO, branch="master", since=since)] == [2410]
    assert [r.id for r in await fake.list_action_runs(REPO, limit=1)] == [2410]
    assert await fake.action_job_log_tail(REPO, 2410, 19972, 2) == ["b", "c"]

    fake.fail("action_job_log_tail:19972")
    with pytest.raises(GiteaError):
        await fake.action_job_log_tail(REPO, 2410, 19972, 2)

# ------------------------------------------------- #152: pagination that ends


def comment_json(cid: int) -> dict[str, Any]:
    """A Gitea-shaped issue comment."""
    return {
        "id": cid,
        "body": f"comment {cid}" + "x" * 200,
        "user": {"login": "someone"},
        "created_at": "2026-09-05T00:00:00Z",
        "updated_at": "2026-09-05T00:00:00Z",
    }


async def test_list_comments_ends_when_gitea_ignores_pagination() -> None:
    """The #152 leak, in one test.

    `/issues/{n}/comments` accepts `limit` and `page` and honours neither: every
    page is the whole comment list (verified against git.example.internal on
    2026-09-05 — pages 1, 2, 7 and 500 of `cornerstone/corner#861` are byte-for-
    byte the same 89 comments, `X-Total-Count: 89`). Before the fix this looped
    for ever, appending 89 dicts per request: ~14.6 GB of RSS and an OOM kill
    every twenty minutes.
    """
    all_comments = [comment_json(i) for i in range(89)]
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        assert calls["n"] <= 20, "still paginating: the loop does not terminate"
        return httpx.Response(200, json=all_comments, headers={"X-Total-Count": "89"})

    client, http = make_client(handler)
    try:
        comments = await client.list_comments(REPO, 861)
    finally:
        await http.aclose()

    assert len(comments) == 89  # not 89 x however many pages were fetched
    assert len({c.id for c in comments}) == 89
    assert calls["n"] == 1  # X-Total-Count answers it in one request


async def test_paginate_stops_on_a_full_page_of_duplicates_without_a_total() -> None:
    """No `X-Total-Count`? A page that adds nothing new is still the end."""
    page = [comment_json(i) for i in range(50)]
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        assert calls["n"] <= 20, "still paginating: the loop does not terminate"
        return httpx.Response(200, json=page)

    client, http = make_client(handler)
    try:
        with pytest.raises(GiteaError, match="no progress"):
            await client.list_comments(REPO, 861)
    finally:
        await http.aclose()

    # Incomplete listings fail closed; duplicates cannot prove completion.
    assert calls["n"] == 2  # one full page, one that repeats it


async def test_paginate_gives_up_at_the_page_ceiling() -> None:
    """A server with no total and endlessly fresh ids is bounded by `_MAX_PAGES`."""
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        assert calls["n"] <= _MAX_PAGES, "still paginating past the ceiling"
        first = calls["n"] * 1000
        return httpx.Response(200, json=[comment_json(first + i) for i in range(50)])

    client, http = make_client(handler)
    try:
        with pytest.raises(GiteaError, match="pages"):
            await client.list_comments(REPO, 861)
    finally:
        await http.aclose()

    assert calls["n"] == _MAX_PAGES


async def test_paginate_still_walks_a_genuinely_paged_collection() -> None:
    """The fix must not break the endpoints that do honour `page`."""
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        page = int(dict(request.url.params)["page"])
        calls.append(page)
        if page == 1:
            return httpx.Response(200, json=[issue_json(n, f"issue {n}") for n in range(1, 51)])
        return httpx.Response(200, json=[issue_json(n, f"issue {n}") for n in range(51, 61)])

    client, http = make_client(handler)
    try:
        issues = await client.list_issues(REPO)
    finally:
        await http.aclose()

    assert calls == [1, 2]
    assert [i.number for i in issues] == list(range(1, 61))
