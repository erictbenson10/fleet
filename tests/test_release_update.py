"""#138: a deploy that went green cuts a release, and the CLI knows about it.

The deploy job in `.gitea/workflows/ci.yml` is fenced for pods, so what lives in
this repo is the tested half of the loop: the Gitea release API on
`GiteaClient`, `fleet release-cut <sha>` (the command the deploy job calls on
green), and `fleet update`, which pulls the newest release forward through the
drain path. The version line in `fleet status` / `fleet watch` is covered in
`test_cli_status.py` and `test_api.py`.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from fleet.cli import cli
from fleet.gitea import FakeGitea, GiteaClient, GiteaError

REPO = "org/repo"
TOKEN = "s3cret-token"
SHA_A = "a" * 40
SHA_B = "b" * 40


# --------------------------------------------------------------------------- helpers


class Recorder:
    """Collects requests and replays a scripted list of responses (as in test_gitea_fake)."""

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


def make_client(handler: Any) -> GiteaClient:
    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return GiteaClient("https://git.example.com/", TOKEN, client=http)


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


class FakeFleetClient:
    """Records pause/resume; `status()` replays a scripted list of active-pod frames."""

    def __init__(self, active_frames: list[list[dict]]) -> None:
        self.frames = list(active_frames)
        self.calls: list[tuple] = []

    def pause(self, by: str, drain: bool = False) -> dict:
        self.calls.append(("pause", by, drain))
        return {"ok": True}

    def resume(self, by: str) -> dict:
        self.calls.append(("resume", by))
        return {"ok": True}

    def status(self) -> dict:
        frame = self.frames.pop(0) if len(self.frames) > 1 else self.frames[-1]
        return {"active": frame}


# --------------------------------------------------------------- release API


async def test_create_release_posts_tag_body_and_target() -> None:
    route = ("POST /api/v1/repos/org/repo/releases", httpx.Response(201, json={"id": 7, "tag_name": "fleet-v1"}))
    rec = Recorder([route])
    client = make_client(rec)
    try:
        out = await client.create_release(REPO, "fleet-v1", "fleet-v1", "the subject", target_commitish=SHA_A)
    finally:
        await client.aclose()
    assert out["tag_name"] == "fleet-v1"
    assert len(rec.requests) == 1
    body = json.loads(rec.requests[0].content)
    assert body["tag_name"] == "fleet-v1"
    assert body["target_commitish"] == SHA_A
    assert body["body"] == "the subject"
    assert rec.requests[0].headers["authorization"] == f"token {TOKEN}"


async def test_list_releases_reads_the_releases_endpoint() -> None:
    newest_first = [
        {"id": 2, "tag_name": "fleet-v2", "target_commitish": SHA_B},
        {"id": 1, "tag_name": "fleet-v1", "target_commitish": SHA_A},
    ]
    rec = Recorder([("GET /api/v1/repos/org/repo/releases", httpx.Response(200, json=newest_first))])
    client = make_client(rec)
    try:
        releases = await client.list_releases(REPO)
    finally:
        await client.aclose()
    assert [r["tag_name"] for r in releases] == ["fleet-v2", "fleet-v1"]


async def test_fake_gitea_releases_round_trip_and_tag_conflict() -> None:
    fake = FakeGitea()
    fake.seed_release(REPO, tag_name="fleet-v1", target_commitish=SHA_A)
    assert [r["tag_name"] for r in await fake.list_releases(REPO)] == ["fleet-v1"]
    await fake.create_release(REPO, "fleet-v2", "fleet-v2", body="next", target_commitish=SHA_B)
    assert [r["tag_name"] for r in await fake.list_releases(REPO)] == ["fleet-v2", "fleet-v1"]
    with pytest.raises(GiteaError):
        await fake.create_release(REPO, "fleet-v1", "fleet-v1", target_commitish=SHA_B)


# ---------------------------------------------------------------- update hint


def test_update_hint_when_behind() -> None:
    from fleet.cli.release import update_hint

    hint = update_hint(SHA_A, {"tag_name": "fleet-v2", "target_commitish": SHA_B})
    assert hint is not None
    assert SHA_A[:7] in hint and SHA_B[:7] in hint and "fleet-v2" in hint
    assert "fleet update" in hint


def test_update_hint_is_silent_when_current_or_unknown() -> None:
    from fleet.cli.release import update_hint

    latest = {"tag_name": "fleet-v2", "target_commitish": SHA_B}
    assert update_hint(SHA_B, latest) is None  # already on the newest release
    assert update_hint(None, latest) is None  # no .last-good-sha to compare from
    assert update_hint(SHA_A, None) is None  # no releases cut yet


# ------------------------------------------------------------------ the plan


def test_update_plan_delegates_to_serialized_ci_supervisor():
    from fleet.cli.release import plan_update_steps
    steps = plan_update_steps("/opt/fleet", "fleet-v2")
    assert steps == [["git", "fetch", "-q", "origin", "--tags"],
                     ["python3", "/opt/fleet/deploy/rollout.py", "--root", "/opt/fleet", "fleet-v2"]]


@pytest.mark.parametrize("failure", [False, True])
async def test_update_preserves_operator_pauses_and_delegates_recovery(tmp_path, failure):
    import click

    from fleet.cli.release import run_update
    client = FakeFleetClient([[{"id": "queued-backlog"}]])
    gitea = FakeGitea()
    gitea.seed_release(REPO, tag_name="fleet-v2", target_commitish=SHA_B)
    (tmp_path / ".last-good-sha").write_text(SHA_A)
    ran = []
    def runner(step, *_):
        ran.append(step)
        return 1 if failure and step[0] == "python3" else 0
    kwargs = dict(client=client, gitea=gitea, repo=REPO, root=tmp_path, by="operator", runner=runner)
    if failure:
        with pytest.raises(click.ClickException, match="supervisor recovery"):
            await run_update(**kwargs)
    else:
        await run_update(**kwargs)
    assert client.calls == []  # No resume that would erase an existing operator pause.
    assert len(ran) == 2 and ran[-1][-1] == "fleet-v2"
    assert (tmp_path / ".last-good-sha").read_text() == SHA_A  # Only supervisor smoke can mark good.


def test_checkout_discovery_keeps_uv_symlink_location(tmp_path, monkeypatch):
    import sys

    from fleet.versions import checkout_root
    executable = tmp_path / ".venv/bin/python"
    executable.parent.mkdir(parents=True)
    executable.symlink_to(sys.executable)
    monkeypatch.delenv("FLEET_CHECKOUT", raising=False)
    monkeypatch.setattr(sys, "executable", str(executable))
    assert checkout_root() == tmp_path


async def test_run_update_refuses_when_no_release_exists(tmp_path: Path) -> None:
    import click

    from fleet.cli.release import run_update

    fleet_client = FakeFleetClient(active_frames=[[]])
    gitea = FakeGitea()  # no releases seeded
    with pytest.raises(click.ClickException):
        await run_update(
            client=fleet_client,
            gitea=gitea,
            repo=REPO,
            root=str(tmp_path),
            by="operator",
            poll_s=0,
            runner=lambda *a: 0,
            health=lambda: True,
        )
    assert fleet_client.calls == [], "no pause when there is nothing to update to"


# ------------------------------------------------------------------ the CLI


def invoke(runner: CliRunner, *args: str) -> Any:
    return runner.invoke(cli, ["--by", "operator", *args], catch_exceptions=False)


def test_fleet_update_dry_run_lists_the_steps(runner, monkeypatch, tmp_path: Path) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / ".last-good-sha").write_text(SHA_A)
    monkeypatch.setenv("FLEET_CHECKOUT", str(checkout))
    result = invoke(runner, "update", "--tag", "fleet-v2", "--dry-run")
    assert result.exit_code == 0, result.output
    assert "fleet-v2" in result.output
    assert "rollout.py" in result.output
    assert "rollback on failure" in result.output
    # a dry run is a read: it must not have paused the fleet or drained anything
    assert "draining" not in result.output


def test_fleet_update_is_a_registered_command(runner: CliRunner) -> None:
    result = invoke(runner, "update", "--help")
    assert result.exit_code == 0
    assert "drain" in result.output


def test_release_cut_cuts_fleet_vN_for_the_sha(runner, monkeypatch, tmp_path: Path) -> None:
    import subprocess

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "master"], cwd=checkout, check=True)
    (checkout / "README.md").write_text("x\n")
    subprocess.run(["git", "add", "-A"], cwd=checkout, check=True)
    subprocess.run(
        ["git", "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q", "-m", "the deployed subject"],
        cwd=checkout,
        check=True,
    )
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=checkout, capture_output=True, text=True, check=True
    ).stdout.strip()
    monkeypatch.setenv("FLEET_CHECKOUT", str(checkout))
    monkeypatch.setenv("GITEA_TOKEN", TOKEN)
    monkeypatch.setenv("GITEA_URL", "https://git.example.com/")
    monkeypatch.setenv("FLEET_REPO", REPO)

    fake = FakeGitea()
    from fleet.cli import release as release_mod

    monkeypatch.setattr(release_mod, "GiteaClient", lambda *a, **k: fake)
    result = invoke(runner, "release-cut", sha)
    assert result.exit_code == 0, result.output
    created = fake.created_releases(REPO)
    assert len(created) == 1
    assert created[0]["tag_name"] == "fleet-v1"
    assert created[0]["target_commitish"] == sha
    assert created[0]["body"] == "the deployed subject"
    assert "fleet-v1" in result.output

    # the same sha again is a no-op, not a second tag
    again = invoke(runner, "release-cut", sha)
    assert again.exit_code == 0, again.output
    assert len(fake.created_releases(REPO)) == 1


# ------------------------------------------------------------- release-cut tag
#
# cornerstone/fleet#382: the deploy's `release-cut` died with
# `Gitea 409: Release is has no Tag` after the code was already deployed. The
# next tag was named from `len(releases) + 1`, but the release listing is
# page-capped (Gitea returns 50 per page), so once there are more releases than
# one page — or the `fleet-vN` series has a gap — the count no longer tracks the
# real sequence and `fleet-v<count+1>` collides with a release that already
# exists. Gitea answers that with the 409. The next number must come from the
# HIGHEST existing `fleet-vN`, and the history must be read in full.


def _git_sha_with_commit(tmp_path: Path) -> str:
    """A throwaway checkout with one commit; returns its SHA."""
    import subprocess

    checkout = tmp_path / "checkout"
    checkout.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "master"], cwd=checkout, check=True)
    (checkout / "README.md").write_text("x\n")
    subprocess.run(["git", "add", "-A"], cwd=checkout, check=True)
    subprocess.run(
        ["git", "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q", "-m", "the deployed subject"],
        cwd=checkout,
        check=True,
    )
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=checkout, capture_output=True, text=True, check=True
    ).stdout.strip()


async def test_list_all_releases_paginates_past_the_page_cap() -> None:
    # Gitea caps each listing page (observed 50) and a single `limit=100` read
    # returns only the first page, dropping the tail. `list_all_releases` walks
    # the pages off `X-Total-Count` so the caller sees every release.
    page1 = [{"id": i + 1, "tag_name": f"fleet-v{51 - i}", "target_commitish": "c" * 40} for i in range(50)]
    page2 = [{"id": 51, "tag_name": "fleet-v1", "target_commitish": "c" * 40}]

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/repos/org/repo/releases"
        page = int(request.url.params.get("page", "1"))
        body = page1 if page == 1 else page2 if page == 2 else []
        return httpx.Response(200, json=body, headers={"X-Total-Count": "51"})

    client = make_client(handler)
    try:
        releases = await client.list_all_releases(REPO)
    finally:
        await client.aclose()
    assert [r["tag_name"] for r in releases] == [f"fleet-v{n}" for n in range(51, 0, -1)]
    assert releases[-1]["tag_name"] == "fleet-v1"  # the page-2 (oldest) release survived


def test_release_cut_numbers_from_highest_tag_not_count(runner, monkeypatch, tmp_path: Path) -> None:
    # The next tag is the highest existing `fleet-vN` + 1, not `len(releases)+1`.
    # With a gap (numbers 2 and 3, only 2 releases) the count-based name
    # `fleet-v3` collides with the existing release and Gitea 409s (#382).
    sha = _git_sha_with_commit(tmp_path)
    monkeypatch.setenv("FLEET_CHECKOUT", str(tmp_path / "checkout"))
    monkeypatch.setenv("GITEA_TOKEN", TOKEN)
    monkeypatch.setenv("GITEA_URL", "https://git.example.com/")
    monkeypatch.setenv("FLEET_REPO", REPO)

    fake = FakeGitea()
    # Gapped series: fleet-v2 and fleet-v3 exist (no fleet-v1), none at `sha`.
    fake.seed_release(REPO, tag_name="fleet-v2", target_commitish="2" * 40, name="fleet-v2", body="two")
    fake.seed_release(REPO, tag_name="fleet-v3", target_commitish="3" * 40, name="fleet-v3", body="three")
    from fleet.cli import release as release_mod

    monkeypatch.setattr(release_mod, "GiteaClient", lambda *a, **k: fake)
    result = invoke(runner, "release-cut", sha)
    assert result.exit_code == 0, result.output
    tags = [r["tag_name"] for r in fake.created_releases(REPO)]
    assert tags == ["fleet-v2", "fleet-v3", "fleet-v4"], tags  # fleet-v4, not a second fleet-v3
    assert len(tags) == 3


def test_release_cut_is_idempotent_for_an_oldest_release(runner, monkeypatch, tmp_path: Path) -> None:
    # The idempotency check reads the FULL history: re-cutting an already
    # deployed SHA that is the oldest release (beyond the first page) is a
    # no-op, not a second tag.
    sha = _git_sha_with_commit(tmp_path)
    monkeypatch.setenv("FLEET_CHECKOUT", str(tmp_path / "checkout"))
    monkeypatch.setenv("GITEA_TOKEN", TOKEN)
    monkeypatch.setenv("GITEA_URL", "https://git.example.com/")
    monkeypatch.setenv("FLEET_REPO", REPO)

    fake = FakeGitea()
    # Gitea caps each listing page at 50 even when `limit=100` is requested —
    # the live-repo truncation behind #382: a one-page read sees only the 50
    # newest releases. Cap the fake's one-page read the same way, so the old
    # count-based CLI (which made exactly that read) cannot see the oldest
    # release here; `list_all_releases` stays complete, as on the real client.
    one_page = fake.list_releases
    async def list_releases_capped(repo: str, *, limit: int = 100) -> list[dict[str, Any]]:
        return await one_page(repo, limit=min(limit, 50))
    fake.list_releases = list_releases_capped
    # Seed fleet-v1 first so it is the oldest; the deployed `sha` sits on it.
    fake.seed_release(REPO, tag_name="fleet-v1", target_commitish=sha, name="fleet-v1", body="the deployed subject")
    for i in range(2, 52):
        fake.seed_release(REPO, tag_name=f"fleet-v{i}", target_commitish="d" * 40, name=f"fleet-v{i}", body=f"r{i}")
    from fleet.cli import release as release_mod

    monkeypatch.setattr(release_mod, "GiteaClient", lambda *a, **k: fake)
    result = invoke(runner, "release-cut", sha)
    assert result.exit_code == 0, result.output
    tags = [r["tag_name"] for r in fake.created_releases(REPO)]
    assert len(tags) == 51  # no fleet-v52: the oldest release already covers this sha
    assert "fleet-v52" not in tags
