import httpx
import pytest

from fleet.gitea import GiteaClient
from fleet.mcp_tools.context import ToolContext

UUID = "985dd47e-2a40-48a6-ad64-7edeef60e4be"
PNG = b"\x89PNG\r\n\x1a\n" + b"screenshot bytes"
ASSET = {
    "id": 228,
    "uuid": UUID,
    "name": "screenshot.png",
    "size": len(PNG),
    "browser_download_url": f"https://git.example.internal/attachments/{UUID}",
}


def payload(assets=None):
    return {
        "number": 1531,
        "title": "property boundary and building",
        "body": "bug-modal report",
        "assets": [ASSET] if assets is None else assets,
    }


async def test_issue_preserves_assets_even_without_markdown_links():
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload()))) as http:
        issue = await GiteaClient("http://relay:3080", "secret", client=http).get_issue("cornerstone/corner", 1531)
    assert issue.assets[0].uuid == UUID
    assert issue.assets[0].name == "screenshot.png"


async def test_download_uses_authenticated_relay_not_public_asset_host():
    requests = []

    def serve(request):
        requests.append(request)
        if request.url.path.startswith("/api/v1/"):
            return httpx.Response(200, json=payload())
        return httpx.Response(200, content=PNG, headers={"content-type": "image/png"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as http:
        client = GiteaClient("http://relay:3080", "secret", client=http)
        issue = await client.get_issue("cornerstone/corner", 1531)
        assert await client.download_attachment(issue.assets[0]) == PNG
    assert str(requests[-1].url) == f"http://relay:3080/attachments/{UUID}"
    assert requests[-1].headers["authorization"] == "token secret"


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(302, headers={"location": "https://elsewhere.example/login"}),
        httpx.Response(403, text="denied"),
        httpx.Response(200, text="<html>login</html>", headers={"content-type": "text/html"}),
        httpx.Response(200, content=b""),
    ],
)
async def test_download_rejects_error_login_redirect_and_empty_responses(response):
    from fleet.gitea import Attachment, GiteaError

    requests = []

    def serve(request):
        requests.append(request)
        return response

    async with httpx.AsyncClient(transport=httpx.MockTransport(serve), follow_redirects=True) as http:
        client = GiteaClient("http://relay:3080", "secret", client=http)
        with pytest.raises(GiteaError):
            await client.download_attachment(Attachment(**ASSET))
    assert len(requests) == 1


async def test_download_enforces_actual_byte_limit():
    from fleet.gitea import Attachment, GiteaError

    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=PNG))) as http:
        client = GiteaClient("http://relay:3080", "secret", client=http)
        with pytest.raises(GiteaError, match="limit"):
            await client.download_attachment(Attachment(**{**ASSET, "size": 1}), max_bytes=8)


async def test_download_rejects_non_uuid_before_network():
    from fleet.gitea import Attachment, GiteaError

    def serve(_):
        pytest.fail("invalid attachment must never reach the network")

    async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as http:
        client = GiteaClient("http://relay:3080", "secret", client=http)
        with pytest.raises(GiteaError):
            await client.download_attachment(Attachment(**{**ASSET, "uuid": "../../admin"}))


async def test_stage_gives_pod_readable_local_paths_and_preserves_duplicate_names(tmp_path):
    import subprocess

    from fleet.gitea import Attachment, FakeGitea
    from fleet.issue_attachments import stage_issue_attachments

    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    fake = FakeGitea()
    first = Attachment(**{**ASSET, "name": "../../screenshot.png"})
    second = Attachment(**{**ASSET, "id": 229, "uuid": "a85dd47e-2a40-48a6-ad64-7edeef60e4be"})
    issue = fake.seed_issue("org/repo", 1531, "Bug", assets=[first, second])
    fake.attachment_bytes[first.uuid] = PNG
    fake.attachment_bytes[second.uuid] = b"second image"
    ctx = ToolContext(store=None, attempt_id="test.1", workdir=tmp_path)
    text = "\n".join(await stage_issue_attachments(fake, issue, ctx))
    files = list((tmp_path / ".fleet/artifacts").glob("issue-attachments-*/*"))
    assert len(files) == 2
    assert {p.read_bytes() for p in files} == {PNG, b"second image"}
    assert all(str(p.relative_to(tmp_path)) in text for p in files)
    assert all(p.stat().st_mode & 0o004 for p in files)
    assert "Inspect" in text and "reporter" in text
    assert subprocess.run(["git", "status", "--porcelain"], cwd=tmp_path, capture_output=True).stdout == b""


async def test_stage_discloses_failure_and_continues_other_attachments(tmp_path):
    from fleet.gitea import Attachment, FakeGitea
    from fleet.issue_attachments import stage_issue_attachments

    fake = FakeGitea()
    first = Attachment(**ASSET)
    second = Attachment(**{**ASSET, "id": 229, "uuid": "a85dd47e-2a40-48a6-ad64-7edeef60e4be"})
    issue = fake.seed_issue("org/repo", 1531, "Bug", assets=[first, second])
    fake.attachment_bytes[second.uuid] = PNG
    ctx = ToolContext(store=None, attempt_id="test.1", workdir=tmp_path)
    text = "\n".join(await stage_issue_attachments(fake, issue, ctx))
    assert "unavailable" in text and "404" in text
    files = list((tmp_path / ".fleet/artifacts").glob("issue-attachments-*/*"))
    assert len(files) == 1 and files[0].read_bytes() == PNG


async def test_stage_refuses_symlink_outside_workspace(tmp_path):
    from fleet.gitea import Attachment, FakeGitea
    from fleet.issue_attachments import stage_issue_attachments

    outside = tmp_path / "outside"
    outside.mkdir()
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / ".fleet").symlink_to(outside, target_is_directory=True)
    fake = FakeGitea()
    issue = fake.seed_issue("org/repo", 1531, "Bug", assets=[Attachment(**ASSET)])
    fake.attachment_bytes[UUID] = PNG
    ctx = ToolContext(store=None, attempt_id="test.1", workdir=workspace)
    text = "\n".join(await stage_issue_attachments(fake, issue, ctx))
    assert "unavailable" in text
    assert list(outside.iterdir()) == []
