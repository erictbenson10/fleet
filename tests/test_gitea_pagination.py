"""Regression tests for capped and non-paginating Gitea list endpoints."""

import httpx
import pytest

import fleet.gitea as gitea_mod
from fleet.gitea import GiteaClient, GiteaError


async def listing(handler):
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = GiteaClient("https://git.example.com", "test-token", client=http)
        return await client.list_comments("org/repo", 861)


@pytest.mark.asyncio
async def test_comments_endpoint_returning_all_89_comments_stops_after_one_request():
    calls = []

    def handler(request):
        calls.append(request)
        assert len(calls) == 1
        return httpx.Response(200, headers={"X-Total-Count": "89"}, json=[{"id": i} for i in range(89)])

    assert len(await listing(handler)) == 89
    assert len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("metadata", ["total", "link"])
async def test_server_page_cap_does_not_truncate_listing(metadata):
    calls = []

    def handler(request):
        page = int(request.url.params["page"])
        calls.append(page)
        assert request.url.params["limit"] == "50"
        headers = {"X-Total-Count": "5"} if metadata == "total" else {}
        if metadata == "link" and page < 3:
            headers["Link"] = f'<https://untrusted.example/comments?page={page + 1}>; rel="next"'
        assert request.url.host == "git.example.com"
        return httpx.Response(200, headers=headers, json=[{"id": i} for i in range((page - 1) * 2, min(page * 2, 5))])

    assert [comment.id for comment in await listing(handler)] == list(range(5))
    assert calls == [1, 2, 3]


@pytest.mark.asyncio
@pytest.mark.parametrize("headers", [{}, {"X-Total-Count": "200"}, {"X-Total-Count": "invalid"}])
async def test_repeated_page_fails_without_appending_duplicates(headers):
    calls = []

    def handler(request):
        page = int(request.url.params["page"])
        calls.append(page)
        assert page <= 2
        # Changed bodies do not fool the identity-based no-progress guard.
        return httpx.Response(200, headers=headers, json=[{"id": i, "body": str(page)} for i in range(50)])

    with pytest.raises(GiteaError, match="no progress at page 2"):
        await listing(handler)
    assert calls == [1, 2]


@pytest.mark.asyncio
async def test_overlapping_pages_are_deduplicated_and_total_uses_unique_count():
    pages = [[1, 2], [2, 3], [4, 5]]

    def handler(request):
        page = int(request.url.params["page"])
        return httpx.Response(200, headers={"X-Total-Count": "5"}, json=[{"id": i} for i in pages[page - 1]])

    assert [comment.id for comment in await listing(handler)] == [1, 2, 3, 4, 5]


@pytest.mark.asyncio
async def test_endless_unique_pages_fail_at_hard_page_limit(monkeypatch):
    monkeypatch.setattr(gitea_mod, "_MAX_PAGES", 3)
    calls = []

    def handler(request):
        page = int(request.url.params["page"])
        calls.append(page)
        return httpx.Response(200, json=[{"id": page * 50 + i} for i in range(50)])

    with pytest.raises(GiteaError, match="exceeded 3 pages"):
        await listing(handler)
    assert calls == [1, 2, 3]


@pytest.mark.asyncio
async def test_oversized_listing_fails_at_item_limit(monkeypatch):
    monkeypatch.setattr(gitea_mod, "_MAX_ITEMS", 2)
    with pytest.raises(GiteaError, match="exceeded 2 items"):
        await listing(lambda request: httpx.Response(200, json=[{"id": i} for i in range(3)]))


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{"message": "not a list"}, [1], False])
async def test_invalid_list_response_fails_explicitly(payload):
    with pytest.raises(GiteaError, match="invalid list response"):
        await listing(lambda request: httpx.Response(200, json=payload))


@pytest.mark.asyncio
async def test_empty_page_before_advertised_total_fails_closed():
    with pytest.raises(GiteaError, match="ended before all items"):
        await listing(lambda request: httpx.Response(200, headers={"X-Total-Count": "5"}, json=[]))
