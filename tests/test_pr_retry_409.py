"""cornerstone/fleet#280 — a retry attempt on a branch whose earlier attempt
left an open PR must adopt that PR, not loop on Gitea 409.

Run 7323 saw the defect: attempt 1 opened PR #144 and parked (review held);
attempt 2 was admitted on the same head branch, did its work, pushed, then
re-created the PR and got `Gitea 409: pull request already exists for these
targets`. The loop recorded `push/PR failed` and re-queued the same attempt —
three times in the incident, holding the pod and its KV reservation for over
an hour — and the run never reached review, because no PR number was ever
bound to the retry.

The Gitea here is the *real* `GiteaClient` against a scripted transport: its
open-PR listing is paginated exactly like Gitea's, and the branch's PR sits
past the first page — the shape of a fleet repo that carries one open PR per
parked run. `FakeGitea` cannot stand in for it: its `open_or_update_pr` never
409s, so it cannot show the failure at all.
"""

from __future__ import annotations

import json

import httpx
from wp2_support import (
    REPO,
    fixing_harness,
    make_attempt,
    make_config,
    make_origin,
    make_reconcile,
    seed_model,
    seed_route,
)

from fleet.gitea import GiteaClient
from fleet.model import EventKind, State

BRANCH = "fix/issue-1-dead-package-report-button"
EXISTING_PR = 53  # the PR attempt 1 left open; it sits past the first page


def _pr_payload(number: int, branch: str) -> dict:
    return {
        "number": number,
        "title": f"fix: old issue {number}",
        "body": "refs #1",
        "head": {"ref": branch, "sha": f"sha-{number}"},
        "state": "open",
        "merged": False,
        "html_url": f"https://gitea.test/{REPO}/pulls/{number}",
    }


def _mock_gitea() -> tuple[GiteaClient, httpx.AsyncClient, dict]:
    """Gitea with 55 open PRs; `BRANCH`'s is the 53rd; PR create is a 409."""
    open_prs = [_pr_payload(n, f"fix/issue-{n}-old") for n in range(1, 56)]
    open_prs[EXISTING_PR - 1] = _pr_payload(EXISTING_PR, BRANCH)
    state: dict = {"posts": 0, "patches": []}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == f"/api/v1/repos/{REPO}/issues/1":
            return httpx.Response(
                200,
                json={
                    "number": 1,
                    "title": "Dead package report button",
                    "body": "It does nothing.",
                    "labels": [{"id": 1, "name": "bug"}],
                    "state": "open",
                    "comments": 0,
                    "updated_at": "2026-01-01T00:00:00Z",
                },
            )
        if request.method == "GET" and path == f"/api/v1/repos/{REPO}/issues/1/comments":
            return httpx.Response(200, json=[])
        if request.method == "POST" and path == f"/api/v1/repos/{REPO}/pulls":
            state["posts"] += 1
            return httpx.Response(409, json={"message": "pull request already exists for these targets"})
        if request.method == "GET" and path == f"/api/v1/repos/{REPO}/pulls":
            limit = int(request.url.params.get("limit", "20"))
            page = int(request.url.params.get("page", "1"))
            start = (page - 1) * limit
            return httpx.Response(
                200, json=open_prs[start : start + limit], headers={"X-Total-Count": str(len(open_prs))}
            )
        if request.method == "PATCH" and path == f"/api/v1/repos/{REPO}/pulls/{EXISTING_PR}":
            state["patches"].append(json.loads(request.content))
            return httpx.Response(200, json=_pr_payload(EXISTING_PR, BRANCH))
        raise AssertionError(f"unexpected {request.method} {path}?{request.url.params}")

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = GiteaClient("https://gitea.test/", "test-token", client=http)
    return client, http, state


async def test_retry_attempt_adopts_the_open_pr_left_by_its_predecessor(store, tmp_path) -> None:
    """Second attempt on a run whose earlier attempt left an open PR: it pushes,
    sees the 409, binds the existing PR number, and proceeds to the CI stage —
    with no `push/PR failed` failure events at all."""
    make_origin(tmp_path, branch=BRANCH)
    cfg = make_config(tmp_path)
    await seed_model(store)
    await seed_route(store)
    client, http, state = _mock_gitea()

    # Attempt 1 did its work, pushed the branch, opened the PR — and parked on a
    # held review. Its PR is still open; the branch is still ahead of base.
    run, a1 = await make_attempt(store, branch=BRANCH, state=State.PARKED)
    await store.update_attempt_state(a1.id, State.PARKED, reason="review held; superseded by attempt 2")
    # Attempt 2 was admitted on the same head branch, as a retry always is.
    a2 = await store.create_attempt(run.id, 2, branch=BRANCH, harness="fake", node="test-node")

    loop = make_reconcile(store, cfg, client, tmp_path, harness_factory=lambda a: fixing_harness())
    await loop.admit_queued()
    await loop.wait_idle()
    # A second pass must not redo anything: the attempt is past push.
    await loop.admit_queued()
    await loop.wait_idle()

    a2 = await store.get_attempt(a2.id)
    assert a2.state is State.CI_WAIT, f"the retry must get past push (it is {a2.state}: {a2.reason})"
    assert a2.failure_class is None

    # The 409 was seen, and the existing PR was adopted — its number is bound
    # to the retry's ledger, which is what lets the pipeline continue.
    assert state["posts"] == 1, "one create, refused by Gitea"
    assert state["patches"], "the existing PR was adopted (title/body updated), not re-created"
    bound = [
        e.payload.get("pr")
        for e in await store.list_events(attempt_id=a2.id, kind=EventKind.PUSH, limit=20)
        if e.payload.get("pr") is not None
    ]
    assert bound == [EXISTING_PR], f"the retry must bind the existing PR number, bound={bound}"

    # No `push/PR failed` — not once, not repeated.
    failures = await store.list_events(attempt_id=a2.id, kind=EventKind.FAILURE, limit=20)
    assert failures == [], [e.payload.get("reason") for e in failures]
    assert "push/PR failed" not in (a2.reason or "")
    await http.aclose()
