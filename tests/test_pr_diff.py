"""The validated PR diff read the adversary classifier trusts (#342).

The real client is exercised against a mocked transport — the full forge
boundary, including `_paginate` and the before/after identity checks. The
rules under test: read every page, refuse a PR that moved while the diff was
being read, require the file count to agree with the PR's own metadata, and
fail closed instead of returning a diff that a failed or partial read could
pass for — a lookup error must never read as "this PR touches nothing".
"""

import httpx
import pytest

from fleet.gitea import GiteaClient, GiteaError, PRDiff, validate_pr_diff

REPO = "org/repo"
NUM = 7
PAGE_LIMIT = "50"


def pr_payload(*, head="head-1", base="base-1", changed=3) -> dict:
    return {
        "number": NUM,
        "title": "resumed fix",
        "body": "",
        "head": {"ref": "fix/issue-1", "sha": head},
        "base": {"ref": "master", "sha": base},
        "changed_files": changed,
        "state": "open",
        "merged": False,
        "html_url": f"https://git.example.com/{REPO}/pulls/{NUM}",
    }


def file_entry(name: str, *, previous: str | None = None) -> dict:
    item = {"filename": name, "status": "renamed" if previous else "modified", "additions": 1, "deletions": 1}
    if previous:
        item["previous_filename"] = previous
    return item


async def read_diff(
    files: list[dict],
    *,
    head: str = "head-1",
    base: str = "base-1",
    changed: int | None = None,
    second_head: str | None = None,
    second_base: str | None = None,
    files_response=None,
):
    """Serve one PR (and its files pages) over a mock transport and read it."""
    calls = {"pr": 0, "pages": []}
    if changed is None:
        changed = len(files)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        assert request.url.host == "git.example.com"
        if path == f"/api/v1/repos/{REPO}/pulls/{NUM}":
            calls["pr"] += 1
            # The second identity read sees the "after" state — the race tests
            # move the PR there, exactly as a push or base merge would.
            h = second_head if (calls["pr"] > 1 and second_head) else head
            b = second_base if (calls["pr"] > 1 and second_base) else base
            return httpx.Response(200, json=pr_payload(head=h, base=b, changed=changed))
        if path == f"/api/v1/repos/{REPO}/pulls/{NUM}/files":
            page = int(request.url.params["page"])
            calls["pages"].append(page)
            assert request.url.params["limit"] == PAGE_LIMIT
            if files_response is not None:
                return files_response(request)
            items = files[(page - 1) * int(PAGE_LIMIT) : page * int(PAGE_LIMIT)]
            return httpx.Response(200, json=items)
        raise AssertionError(f"unexpected request {request.method} {path}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = GiteaClient("https://git.example.com", "test-token", client=http)
        result = await client.pr_changed_files(REPO, NUM)
    return result, calls


@pytest.mark.asyncio
async def test_a_multi_page_diff_is_read_in_full_and_identity_checked_twice():
    files = [file_entry(f"src/file{i:02d}.py") for i in range(75)]
    result, calls = await read_diff(files)
    assert isinstance(result, PRDiff)
    assert result.files == tuple(sorted(f"src/file{i:02d}.py" for i in range(75)))
    assert calls["pages"] == [1, 2]  # 50 + 25, not a first page
    assert calls["pr"] == 2  # head/base checked before and after the read
    assert (result.head_sha, result.base_sha) == ("head-1", "base-1")
    assert result.number == NUM


@pytest.mark.asyncio
@pytest.mark.parametrize("metadata", ["total", "link"])
async def test_a_server_page_cap_does_not_truncate_the_diff(metadata):
    # A server that serves only 25 files per page still has to return all 60.
    files = [file_entry(f"src/file{i:02d}.py") for i in range(60)]
    captured = {}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == f"/api/v1/repos/{REPO}/pulls/{NUM}":
            captured["pr"] = captured.get("pr", 0) + 1
            return httpx.Response(200, json=pr_payload(changed=60))
        page = int(request.url.params["page"])
        captured.setdefault("pages", []).append(page)
        headers = {"X-Total-Count": "60"} if metadata == "total" else {}
        if metadata == "link" and page < 3:
            headers["Link"] = f"<https://untrusted.example/files?page={page + 1}>; rel=\"next\""
        items = files[(page - 1) * 25 : page * 25]
        return httpx.Response(200, headers=headers, json=items)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = GiteaClient("https://git.example.com", "test-token", client=http)
        result = await client.pr_changed_files(REPO, NUM)
    assert len(result.files) == 60
    assert captured["pages"] == [1, 2, 3]


@pytest.mark.asyncio
async def test_a_rename_contributes_both_sides():
    files = [file_entry("lib/resolution.py", previous="ingest/ingest/lib/resolution.py")]
    result, _ = await read_diff(files)
    assert result.files == ("ingest/ingest/lib/resolution.py", "lib/resolution.py")


@pytest.mark.asyncio
async def test_a_head_move_mid_read_raises():
    with pytest.raises(GiteaError, match="moved while its diff was being read"):
        await read_diff([file_entry("src/a.py")], second_head="head-2")


@pytest.mark.asyncio
async def test_a_base_move_mid_read_raises():
    with pytest.raises(GiteaError, match="moved while its diff was being read"):
        await read_diff([file_entry("src/a.py")], second_base="base-2")


@pytest.mark.asyncio
async def test_a_file_count_the_metadata_disagrees_with_raises():
    files = [file_entry(f"src/a{i}.py") for i in range(3)]
    with pytest.raises(GiteaError, match="not authoritative"):
        await read_diff(files, changed=2)


@pytest.mark.asyncio
async def test_zero_metadata_with_a_non_empty_diff_raises():
    """An uncomputed `changed_files` cannot bless a diff it was not given."""
    with pytest.raises(GiteaError, match="not authoritative"):
        await read_diff([file_entry("src/a.py")], changed=0)


@pytest.mark.asyncio
async def test_an_entry_without_a_filename_raises():
    with pytest.raises(GiteaError, match="missing its filename"):
        await read_diff([{"status": "modified", "additions": 1}], changed=1)


@pytest.mark.asyncio
async def test_a_clean_empty_diff_reads_empty():
    result, calls = await read_diff([], changed=0)
    assert result.files == ()
    assert calls["pages"] == [1]
    assert calls["pr"] == 2


@pytest.mark.asyncio
async def test_a_failed_files_lookup_raises_instead_of_reading_empty():
    with pytest.raises(GiteaError, match="boom"):
        await read_diff(
            [file_entry("src/a.py")],
            files_response=lambda request: httpx.Response(502, json={"message": "boom"}),
        )


@pytest.mark.asyncio
async def test_a_missing_pr_raises():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(404, json={"message": "not found"}))
    ) as http:
        client = GiteaClient("https://git.example.com", "test-token", client=http)
        with pytest.raises(GiteaError):
            await client.pr_changed_files(REPO, NUM)


@pytest.mark.asyncio
@pytest.mark.parametrize("head,base", [("", ""), ("", "base-1"), ("head-1", "")])
async def test_missing_identity_cannot_certify_a_diff(head: str, base: str):
    """The parser defaults a missing SHA to ""; equal blanks are not an unchanged PR.

    Both identity reads come back blank, so the move check passes on equality
    — the only thing that can stop the read certifying is the presence of an
    identity at all.
    """
    with pytest.raises(GiteaError, match="identity is missing"):
        await read_diff([file_entry("src/a.py")], head=head, base=base)
    # The dangerous shape is the blank-identity *empty* diff: it must not read
    # as a clean "this PR touches nothing".
    with pytest.raises(GiteaError, match="identity is missing"):
        await read_diff([], head=head, base=base, changed=0)


def test_duplicate_paths_deduplicate_but_the_count_still_comes_from_entries():
    items = [file_entry("src/a.py"), file_entry("src/b.py", previous="src/a.py")]
    diff = validate_pr_diff(
        number=NUM,
        head_sha="h",
        base_sha="b",
        changed_files=2,
        items=items,
        after_head_sha="h",
        after_base_sha="b",
    )
    assert diff.files == ("src/a.py", "src/b.py")
