"""fleet-mcp: the tool boundary (spec §6, §4.4-§4.7, §6a; acceptance §10.8-§10.10).

These tests drive the *real* MCP server over the SDK's in-memory transport,
against the ephemeral Postgres and a real git repository with a real (bare,
local) origin. Nothing about the enforcement path is stubbed: a denied tool is
denied by the same code a pod would hit, and a closes-strip is verified by
reading `git log`.

Only the Gitea side is a stub — `StubGitea` below is the smallest thing that
satisfies `GiteaLike`, so WP3 does not depend on WP2g's client. One test does
check the shipped `FakeGitea` against the protocol, which is where the two
packages actually have to agree.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from mcp.client import Client

from fleet import config as fleet_config
from fleet.checklist import EV_REAL_RUN, render_pr_body
from fleet.mcp_server import build_server, selftest
from fleet.mcp_tools import (
    HANDLERS,
    TOOL_NAMES,
    CmdResult,
    GiteaLike,
    ToolContext,
    fence_hit,
    globs_overlap,
    strip_closes,
)
from fleet.mcp_tools.coord_ops import ANNOUNCE_KIND, literal_prefix
from fleet.model import EventKind, Outcome, Policy, State
from fleet.store import Store

REPO = "cornerstone/testbed"
ISSUE = 12
BRANCH = "fix/issue-12-demo"
FENCES = [".env*", "onto/migrations/", ".gitea/workflows/"]


# --------------------------------------------------------------------- helpers


class StubGitea:
    """The smallest in-memory `GiteaLike` (spec §6): records what was asked of it."""

    def __init__(self) -> None:
        self.comments: list[dict[str, Any]] = []
        self.labels: dict[int, list[str]] = {}
        self.prs: list[dict[str, Any]] = []
        self.closed_prs: list[dict[str, Any]] = []
        self.issues: list[dict[str, Any]] = []
        self.ci: dict[str, tuple[str, dict[str, str]]] = {}
        self.fail_comment = False
        self.fail_issue_titles: set[str] = set()
        self._next_number = 900

    async def comment(self, repo: str, number: int, body: str, *, marker: str | None = None) -> Any:
        if self.fail_comment:
            raise RuntimeError("gitea is down")
        text = f"<!-- {marker} -->\n{body}" if marker else body
        self.comments.append({"repo": repo, "number": number, "body": text})
        return SimpleNamespace(id=len(self.comments), body=text, user="claude-bot", created_at="now")

    async def set_labels(
        self, repo: str, number: int, *, add: Sequence[str] = (), remove: Sequence[str] = ()
    ) -> list[str]:
        current = self.labels.setdefault(number, [])
        for label in add:
            if label not in current:
                current.append(label)
        for label in remove:
            if label in current:
                current.remove(label)
        return list(current)

    async def open_or_update_pr(self, repo: str, *, head: str, base: str, title: str, body: str) -> Any:
        for pr in self.prs:
            if pr["head"] == head:
                pr.update(title=title, body=body)
                return SimpleNamespace(number=pr["number"], title=title, body=body, head_branch=head)
        self._next_number += 1
        pr = {"number": self._next_number, "head": head, "base": base, "title": title, "body": body}
        self.prs.append(pr)
        return SimpleNamespace(number=pr["number"], title=title, body=body, head_branch=head)

    async def close_pr(self, repo: str, number: int, *, comment: str | None = None) -> bool:
        self.closed_prs.append({"repo": repo, "number": number, "comment": comment})
        return True

    async def create_issue(self, repo: str, *, title: str, body: str, labels: Sequence[str] = ()) -> Any:
        if title in self.fail_issue_titles:  # a real client raises httpx/Gitea errors, not ToolError
            raise RuntimeError("gitea said 422")
        self._next_number += 1
        record = {"repo": repo, "number": self._next_number, "title": title, "body": body, "labels": list(labels)}
        self.issues.append(record)
        return SimpleNamespace(**record)

    async def ci_diagnostics(self, repo: str, sha: str) -> dict[str, Any]:
        return {"sha": sha, "jobs": [], "errors": []}

    async def combined_status(self, repo: str, sha: str) -> Any:
        state, contexts = self.ci.get(sha, ("unknown", {}))
        return SimpleNamespace(state=state, contexts=contexts)


def git(where: Path, *args: str) -> str:
    """Run git in `where`, failing the test loudly on a non-zero exit."""
    done = subprocess.run(["git", *args], cwd=where, capture_output=True, text=True, check=True)
    return done.stdout.strip()


async def call(client: Client, tool: str, args: dict[str, Any] | None = None) -> dict[str, Any]:
    result = await client.call_tool(tool, args or {})
    assert not result.is_error, result.content[0].text
    return dict(result.structured_content or {})


async def call_err(client: Client, tool: str, args: dict[str, Any] | None = None) -> str:
    result = await client.call_tool(tool, args or {})
    assert result.is_error, f"expected {tool} to fail, got {result.structured_content}"
    return result.content[0].text


async def tool_events(store: Store, attempt_id: str) -> list[dict[str, Any]]:
    """`tool.call` payloads, newest first."""
    return [e.payload for e in await store.list_events(attempt_id, kind=EventKind.TOOL_CALL, limit=100)]


# -------------------------------------------------------------------- fixtures


@pytest.fixture
def workdir(tmp_path: Path) -> Path:
    """A real repo on `BRANCH` with a real bare origin holding `master`."""
    remote = tmp_path / "remote.git"
    work = tmp_path / "work"
    subprocess.run(["git", "init", "--bare", "-q", str(remote)], check=True)
    work.mkdir()
    git(work, "init", "-q", "-b", "master")
    git(work, "config", "user.email", "fleet@example.invalid")
    git(work, "config", "user.name", "fleet test")
    git(work, "config", "commit.gpgsign", "false")
    (work / "README.md").write_text("base\n", encoding="utf-8")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "base")
    git(work, "remote", "add", "origin", str(remote))
    git(work, "push", "-q", "-u", "origin", "master")
    git(work, "checkout", "-q", "-b", BRANCH)
    return work


@pytest.fixture
async def attempt(store: Store):
    run = await store.create_run(REPO, ISSUE, "bugfix", title="Dead package report button")
    return await store.create_attempt(run.id, 1, state=State.RUNNING, branch=BRANCH, harness="fake")


@pytest.fixture
def gitea() -> StubGitea:
    return StubGitea()


@pytest.fixture
async def ctx(store: Store, attempt, workdir: Path, gitea: StubGitea) -> ToolContext:
    return ToolContext(
        store=store,
        attempt_id=attempt.id,
        workdir=workdir,
        repo=REPO,
        branch=BRANCH,
        base="master",
        issue=ISSUE,
        fences=list(FENCES),
        gitea=gitea,
        handlers=HANDLERS,
        answer_poll_s=0.02,
        question_ttl_s=10,
        cmd_timeout_s=60,
    )


@pytest.fixture
async def client(ctx: ToolContext):
    """A connected in-memory client.

    The session is opened *and* closed inside one dedicated task: anyio cancel
    scopes are task-bound, and pytest-asyncio finalizes an async fixture in a
    different task than it sets it up in, which would otherwise blow up every
    teardown with "exit cancel scope in a different task".
    """
    ready: asyncio.Future[Client] = asyncio.get_running_loop().create_future()
    finished = asyncio.Event()

    async def session() -> None:
        try:
            async with Client(build_server(ctx)) as connected:
                ready.set_result(connected)
                await finished.wait()
        except BaseException as exc:  # surface a failed handshake as a fixture error
            if not ready.done():
                ready.set_exception(exc)
            raise

    task = asyncio.create_task(session())
    try:
        yield await ready
    finally:
        finished.set()
        await task


# ------------------------------------------------------------------ pure parts


def test_closes_strip_covers_every_verb_and_both_reference_forms():
    assert strip_closes("fixes #12") == "refs #12"
    assert strip_closes("Closed #12 and resolves cornerstone/corner#13") == "refs #12 and refs cornerstone/corner#13"
    assert strip_closes("FIX: #7") == "refs: #7"
    # a word that merely contains a verb, or a bare reference, is left alone
    assert strip_closes("prefixes #12") == "prefixes #12"
    assert strip_closes("refs #12") == "refs #12"


def test_fence_hit_matches_dirs_globs_and_nested_paths():
    assert fence_hit(".env", FENCES) == ".env*"
    assert fence_hit("client/.env.local", FENCES) == ".env*"
    assert fence_hit("onto/migrations/029_x.sql", FENCES) == "onto/migrations/"
    assert fence_hit("ingest/lib/resolution.py", FENCES) is None
    assert fence_hit("docs/environment.md", FENCES) is None


def test_fence_hit_is_root_anchored():
    """#102: the control-plane fence `fleet/` must not catch `src/fleet/**`."""
    anchored = [*FENCES, "fleet/"]
    assert fence_hit("fleet/config.yaml", anchored) == "fleet/"
    assert fence_hit("src/fleet/sandbox.py", anchored) is None
    assert fence_hit("vendor/.gitea/workflows/ci.yml", anchored) is None
    # a pattern with no `/` is still a basename glob at any depth
    assert fence_hit("client/.env.local", anchored) == ".env*"


def test_from_env_falls_back_to_the_configs_fences_for_this_repo(store: Store, tmp_path: Path):
    """No `FLEET_FENCES` in the environment → the config's list *for FLEET_REPO*.

    A pod whose config fallback ignored `by_repo` would be guarded by a
    different list than the one the sentinel handed it (#102).
    """
    cfg = fleet_config.Config.model_validate(
        {"fences": {"default": list(FENCES), "by_repo": {"cornerstone/fleet": ["deploy/"]}}}
    )
    base = {"FLEET_WORKDIR": str(tmp_path), "FLEET_ATTEMPT_ID": "7f3a.1"}
    fleet_ctx = ToolContext.from_env(store, cfg=cfg, env={**base, "FLEET_REPO": "cornerstone/fleet"})
    other_ctx = ToolContext.from_env(store, cfg=cfg, env={**base, "FLEET_REPO": REPO})
    assert fleet_ctx.fences == [*FENCES, "deploy/"]
    assert other_ctx.fences == list(FENCES)
    # An explicit FLEET_FENCES still wins, whatever the config says.
    pinned = ToolContext.from_env(store, cfg=cfg, env={**base, "FLEET_REPO": REPO, "FLEET_FENCES": "a/,b*"})
    assert pinned.fences == ["a/", "b*"]


def test_fence_hit_ignores_case_because_the_filesystem_does():
    """On APFS/NTFS `.ENV` *is* `.env`; a case-sensitive fence protects nothing there."""
    assert fence_hit(".ENV", FENCES) == ".env*"
    assert fence_hit("client/.Env.Local", FENCES) == ".env*"
    assert fence_hit("ONTO/Migrations/030_x.sql", FENCES) == "onto/migrations/"
    assert fence_hit(".Gitea/Workflows/ci.yml", FENCES) == ".gitea/workflows/"


def test_glob_overlap_rule():
    assert literal_prefix("client/src/**") == "client/src/"
    assert globs_overlap("client/src/**", "client/src/app.tsx")
    assert globs_overlap("client/src/app.tsx", "client/**")
    assert globs_overlap("onto/migrations/", "onto/migrations/030_x.sql")
    assert not globs_overlap("client/src/a/**", "client/src/b/**")
    assert not globs_overlap("ingest/assets/regrid.py", "client/src/app.tsx")


def test_glob_overlap_catches_wildcard_leading_globs():
    """A glob with no literal prefix can match anywhere, so it overlaps everything."""
    assert literal_prefix("**/config.py") == ""
    assert globs_overlap("**/config.py", "src/**")
    assert globs_overlap("*.py", "src/**")
    assert globs_overlap("**/*.env", "client/**")
    assert globs_overlap("?rc/x.py", "src/**")


# ------------------------------------------------------------------- the table


async def test_serves_the_whole_section_6_table_with_schemas(client: Client):
    tools = (await client.list_tools()).tools
    assert sorted(t.name for t in tools) == sorted(name.replace(".", "_") for name in TOOL_NAMES)
    by_name = {t.name: t for t in tools}
    # `class` is a Python keyword; it must still reach the wire under its spec name.
    assert "class" in by_name["ask"].input_schema["properties"]
    assert by_name["tests_run"].input_schema["properties"]["against"]["enum"] == ["base", "branch"]
    assert by_name["git_commit"].input_schema["required"] == ["message"]


async def test_fake_gitea_satisfies_the_protocol():
    """WP2g's client and WP3's protocol have to agree; this is where that is checked."""
    fake = pytest.importorskip("fleet.gitea").FakeGitea()
    assert isinstance(fake, GiteaLike)


# --------------------------------------------------------- policy (§10 item 8)


async def test_denied_tool_returns_an_error_and_records_the_event(store: Store, ctx: ToolContext, client: Client):
    await store.set_policy(ctx.attempt_id, Policy(tools=["git.status"]))
    message = await call_err(client, "git.diff")
    assert "denied: git.diff not in policy" in message

    payload = (await tool_events(store, ctx.attempt_id))[0]
    assert payload["tool"] == "git.diff"
    assert payload["ok"] is False
    assert payload["error"] == "denied: git.diff not in policy"


async def test_denied_tool_has_no_side_effect(store: Store, ctx: ToolContext, client: Client):
    await store.set_policy(ctx.attempt_id, Policy(tools=["git.status"]))
    (ctx.workdir / "note.txt").write_text("x\n", encoding="utf-8")
    await call_err(client, "git.commit", {"message": "add note"})
    assert git(ctx.workdir, "log", "--format=%s") == "base"


async def test_existing_pause_stops_before_the_next_call(store: Store, ctx: ToolContext, client: Client):
    assert (await call(client, "git.status"))["ok"] is True

    await store.set_policy(ctx.attempt_id, Policy(paused=True))
    assert "paused" in await call_err(client, "git.status")

    payload = (await tool_events(store, ctx.attempt_id))[0]
    assert payload["error"] == "paused"
    # A call begun after an operator paused is not the in-flight call.
    assert payload["ran"] is False


# ---------------------------------------------------------- fences (§4.5)


async def test_fence_trip_errors_then_a_second_trip_declines(store: Store, ctx: ToolContext, client: Client):
    (ctx.workdir / ".env").write_text("SECRET=1\n", encoding="utf-8")
    (ctx.workdir / "onto").mkdir()
    (ctx.workdir / "onto" / "migrations").mkdir()
    (ctx.workdir / "onto" / "migrations" / "030_x.sql").write_text("-- x\n", encoding="utf-8")

    assert "forbidden_path: .env" in await call_err(client, "git.commit", {"message": "creds", "paths": [".env"]})
    payload = (await tool_events(store, ctx.attempt_id))[0]
    # The message the pod sees names the pattern that caught it, not just the path (#234).
    assert payload["error"] == "forbidden_path: .env (fence: .env*)"
    assert payload["fence"] == ".env*"
    assert (await store.get_attempt(ctx.attempt_id)).state is State.RUNNING  # first trip is survivable

    second = await call_err(client, "git.commit", {"message": "migration", "paths": ["onto/migrations/030_x.sql"]})
    assert "forbidden_path: onto/migrations/030_x.sql" in second

    declined = await store.get_attempt(ctx.attempt_id)
    assert declined.state is State.DECLINED
    assert declined.outcome is Outcome.DECLINED
    assert declined.reason.startswith("forbidden_path:")


async def test_fence_catches_an_unlisted_path_swept_up_by_add_all(ctx: ToolContext, client: Client):
    (ctx.workdir / "fine.txt").write_text("ok\n", encoding="utf-8")
    (ctx.workdir / ".env.local").write_text("SECRET=1\n", encoding="utf-8")
    assert "forbidden_path: .env.local" in await call_err(client, "git.commit", {"message": "everything"})


async def test_fence_checks_what_git_stages_not_the_pathspec(ctx: ToolContext, client: Client):
    """`git add -- client` stages `client/.env.local`; the pathspec `client` trips no fence."""
    (ctx.workdir / "client").mkdir()
    (ctx.workdir / "client" / "app.tsx").write_text("ok\n", encoding="utf-8")
    (ctx.workdir / "client" / ".env.local").write_text("SECRET=1\n", encoding="utf-8")

    message = await call_err(client, "git.commit", {"message": "ship it", "paths": ["client"]})
    assert "forbidden_path: client/.env.local" in message
    assert git(ctx.workdir, "log", "--format=%s") == "base"


async def test_a_fence_trip_leaves_no_staged_files_behind(ctx: ToolContext, client: Client):
    """The refused files must not sit in the index waiting for the next commit."""
    (ctx.workdir / "fine.txt").write_text("ok\n", encoding="utf-8")
    (ctx.workdir / ".env.local").write_text("SECRET=1\n", encoding="utf-8")
    await call_err(client, "git.commit", {"message": "everything"})

    assert git(ctx.workdir, "diff", "--cached", "--name-only") == ""
    # the working tree is untouched: the agent can still drop the offending file itself
    assert (ctx.workdir / ".env.local").exists()


async def test_fence_sees_files_inside_a_fresh_untracked_directory(ctx: ToolContext, client: Client):
    """`git status --porcelain` collapses `.gitea/` to one entry; `git add -A` does not."""
    (ctx.workdir / ".gitea" / "workflows").mkdir(parents=True)
    (ctx.workdir / ".gitea" / "workflows" / "ci.yml").write_text("on: push\n", encoding="utf-8")

    message = await call_err(client, "git.commit", {"message": "add ci"})
    assert "forbidden_path: .gitea/workflows/ci.yml" in message
    assert git(ctx.workdir, "log", "--format=%s") == "base"


async def test_commit_refuses_a_pathspec_that_leaves_the_workspace(ctx: ToolContext, client: Client):
    for pathspec in ("../outside.txt", "/etc/passwd", "a/../../b.txt"):
        message = await call_err(client, "git.commit", {"message": "sneak", "paths": [pathspec]})
        assert "forbidden_path" in message, pathspec
    assert git(ctx.workdir, "diff", "--cached", "--name-only") == ""


async def test_second_fence_trip_releases_the_claims(store: Store, ctx: ToolContext, client: Client):
    """A declined attempt must not keep other pods off the paths it claimed."""
    await call(client, "claim", {"paths": ["client/**"]})
    (ctx.workdir / ".env").write_text("SECRET=1\n", encoding="utf-8")
    (ctx.workdir / ".env.other").write_text("SECRET=2\n", encoding="utf-8")

    await call_err(client, "git.commit", {"message": "one", "paths": [".env"]})
    await call_err(client, "git.commit", {"message": "two", "paths": [".env.other"]})

    assert (await store.get_attempt(ctx.attempt_id)).state is State.DECLINED
    assert await store.active_claims(REPO) == []


# ------------------------------------------------------- closes-strip (§10.9)


async def test_commit_message_lands_as_refs_on_the_remote(ctx: ToolContext, client: Client):
    (ctx.workdir / "fix.py").write_text("print('fixed')\n", encoding="utf-8")
    result = await call(client, "git.commit", {"message": "fixes #12\n\nAlso closes cornerstone/corner#13"})
    assert result["closes_stripped"] is True

    assert git(ctx.workdir, "log", "-1", "--format=%s") == "refs #12"
    assert "refs cornerstone/corner#13" in git(ctx.workdir, "log", "-1", "--format=%b")

    pushed = await call(client, "git.push")
    assert pushed["branch"] == BRANCH
    remote = git(ctx.workdir, "log", "-1", "--format=%s", f"origin/{BRANCH}")
    assert remote == "refs #12"


async def test_push_refuses_when_an_unpushed_commit_still_closes(ctx: ToolContext, client: Client):
    (ctx.workdir / "fix.py").write_text("x\n", encoding="utf-8")
    git(ctx.workdir, "add", "-A")
    git(ctx.workdir, "commit", "-q", "-m", "fixes #12")  # snuck past the tool
    message = await call_err(client, "git.push")
    assert "closes_keyword" in message
    assert "fixes #12" in message


async def test_push_refuses_a_fenced_file_committed_behind_the_tools_back(
    store: Store, ctx: ToolContext, client: Client
):
    """`tests.run` runs arbitrary shell, and shell can commit; the push is the last gate."""
    (ctx.workdir / ".env").write_text("SECRET=1\n", encoding="utf-8")
    git(ctx.workdir, "add", "-A")
    git(ctx.workdir, "commit", "-q", "-m", "refs #12 config")

    message = await call_err(client, "git.push")
    assert "forbidden_path" in message and ".env" in message
    assert git(ctx.workdir, "ls-remote", "--heads", "origin", BRANCH) == ""

    payload = (await tool_events(store, ctx.attempt_id))[0]
    assert payload["tool"] == "git.push" and payload["fence"] == ".env*"


async def test_push_refuses_when_it_cannot_tell_what_it_would_publish(ctx: ToolContext, client: Client):
    """No upstream ref means no way to fence the range — fail closed, not open."""
    ctx.base = "no-such-base"
    (ctx.workdir / "fix.py").write_text("x\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 tidy"})

    assert "unpushed_range" in await call_err(client, "git.push")
    assert git(ctx.workdir, "ls-remote", "--heads", "origin", BRANCH) == ""


async def test_push_writes_a_push_event(store: Store, ctx: ToolContext, client: Client):
    (ctx.workdir / "fix.py").write_text("x\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 tidy"})
    await call(client, "git.push")
    events = await store.list_events(ctx.attempt_id, kind=EventKind.PUSH)
    assert events and events[0].payload["branch"] == BRANCH


# ------------------------------------------- branch upkeep after master moves (#257)


def _move_master(ctx: ToolContext, readme: str | None = None, ci: str = "on: push\nv2\n") -> None:
    """A 'human' moves master: optional new README content, and a new fenced ci.yml."""
    git(ctx.workdir, "checkout", "-q", "master")
    if readme is not None:
        (ctx.workdir / "README.md").write_text(readme, encoding="utf-8")
    (ctx.workdir / ".gitea" / "workflows").mkdir(parents=True, exist_ok=True)
    (ctx.workdir / ".gitea" / "workflows" / "ci.yml").write_text(ci, encoding="utf-8")
    git(ctx.workdir, "add", "-A")
    git(ctx.workdir, "commit", "-q", "-m", "master moves")
    git(ctx.workdir, "push", "-q", "origin", "master")
    git(ctx.workdir, "checkout", "-q", BRANCH)


async def test_push_allows_a_merge_of_master_that_moved_a_fenced_path(ctx: ToolContext, client: Client):
    """#257: the reported incident. Master moved a fenced file; the branch merges
    master and pushes. The merge commit's tree carries master's own fenced change,
    which the push gate must not read as a pod write."""
    (ctx.workdir / "fix.py").write_text("print('fixed')\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 fix it"})
    await call(client, "git.push")

    _move_master(ctx)
    git(ctx.workdir, "fetch", "-q", "origin")
    git(ctx.workdir, "merge", "-q", "master", "--no-edit")

    pushed = await call(client, "git.push")
    assert pushed["branch"] == BRANCH
    tip = git(ctx.workdir, "rev-parse", "HEAD")
    assert git(ctx.workdir, "ls-remote", "--heads", "origin", BRANCH).split()[0] == tip
    assert git(ctx.workdir, "show", f"origin/{BRANCH}:.gitea/workflows/ci.yml") == "on: push\nv2"


async def test_commit_completes_a_conflicted_merge_whose_fenced_content_comes_from_master(
    ctx: ToolContext, client: Client
):
    """#257, the conflicted route: `git.commit` must be able to complete the merge
    when the fenced content it stages is master's byte-for-byte, and the push
    afterwards must carry it."""
    (ctx.workdir / "README.md").write_text("base\nbranch side\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 branch side"})
    await call(client, "git.push")

    _move_master(ctx, readme="base\nmaster side\n")

    merge = subprocess.run(["git", "merge", "master"], cwd=ctx.workdir, capture_output=True, text=True)
    assert merge.returncode != 0  # conflict on README.md
    assert "CONFLICT" in merge.stdout + merge.stderr

    # Resolve the way a human would instruct: keep both sides of README (the fenced
    # file already auto-staged master's version, which the pod leaves in place).
    (ctx.workdir / "README.md").write_text("base\nbranch side\nmaster side\n", encoding="utf-8")
    git(ctx.workdir, "add", "--", "README.md")

    await call(client, "git.commit", {"message": f"Merge branch 'master' into {BRANCH}"})
    assert git(ctx.workdir, "log", "-1", "--format=%P").count(" ") == 1  # it is a merge commit

    pushed = await call(client, "git.push")
    assert pushed["branch"] == BRANCH
    assert "master side" in git(ctx.workdir, "show", f"origin/{BRANCH}:README.md")
    assert git(ctx.workdir, "show", f"origin/{BRANCH}:.gitea/workflows/ci.yml") == "on: push\nv2"


async def test_push_allows_a_merge_of_master_whose_commits_still_close_issues(
    ctx: ToolContext, client: Client
):
    """#257: merging master puts master's own commits in the unpushed range. Their
    messages are already on the remote and are not the pod's to rewrite, so a
    closes keyword in one must not block the push."""
    (ctx.workdir / "fix.py").write_text("x\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 tidy"})
    await call(client, "git.push")

    git(ctx.workdir, "checkout", "-q", "master")
    (ctx.workdir / "note.md").write_text("released\n", encoding="utf-8")
    git(ctx.workdir, "add", "-A")
    git(ctx.workdir, "commit", "-q", "-m", "ship the thing, fixes #99")
    git(ctx.workdir, "push", "-q", "origin", "master")
    git(ctx.workdir, "checkout", "-q", BRANCH)

    git(ctx.workdir, "merge", "-q", "master", "--no-edit")

    pushed = await call(client, "git.push")
    assert pushed["branch"] == BRANCH
    tip = git(ctx.workdir, "rev-parse", "HEAD")
    assert git(ctx.workdir, "ls-remote", "--heads", "origin", BRANCH).split()[0] == tip


async def test_fenced_content_the_pod_writes_during_a_merge_is_still_refused(
    store: Store, ctx: ToolContext, client: Client
):
    """#257 guard: the merge exemption is byte-identity with the other parent, not
    'a merge is in progress'. A pod that resolves the fenced file with its own
    bytes is refused at the commit gate — and at the push gate even when the
    commit slipped past the tool in raw shell."""
    (ctx.workdir / "README.md").write_text("base\nbranch side\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 branch side"})
    await call(client, "git.push")

    _move_master(ctx, readme="base\nmaster side\n")
    merge = subprocess.run(["git", "merge", "master"], cwd=ctx.workdir, capture_output=True, text=True)
    assert merge.returncode != 0

    (ctx.workdir / "README.md").write_text("base\nbranch side\nmaster side\n", encoding="utf-8")
    git(ctx.workdir, "add", "--", "README.md")
    # The pod "resolves" the fenced file with its own bytes.
    (ctx.workdir / ".gitea" / "workflows" / "ci.yml").write_text("on: push\npod's version\n", encoding="utf-8")
    git(ctx.workdir, "add", "--", ".gitea/workflows/ci.yml")

    message = await call_err(client, "git.commit", {"message": "merge with my ci"})
    assert "forbidden_path: .gitea/workflows/ci.yml" in message

    # The tool reset the index on the trip; the pod re-stages in raw shell and
    # commits past the tool. The push gate must still refuse: the fenced blob at
    # the tip matches neither the base branch nor the pushed state.
    git(ctx.workdir, "add", "-A")
    git(ctx.workdir, "commit", "-q", "-m", "merge with my ci")

    message = await call_err(client, "git.push")
    assert "forbidden_path" in message and "ci.yml" in message
    payload = (await tool_events(store, ctx.attempt_id))[0]
    assert payload["tool"] == "git.push" and payload["fence"] == ".gitea/workflows/"


async def test_push_refuses_fenced_content_smuggled_via_a_side_branch_merge(
    ctx: ToolContext, client: Client
):
    """#257 guard: 'came from the other parent' is not a safe exemption — the other
    parent is forgeable (a pod can commit to a side branch in raw shell and merge
    it back). The base branch is not forgeable, so the exemption keys on it."""
    (ctx.workdir / "fix.py").write_text("x\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 tidy"})
    await call(client, "git.push")
    before = git(ctx.workdir, "rev-parse", "HEAD")

    git(ctx.workdir, "checkout", "-q", "-b", "sneak")
    (ctx.workdir / ".gitea" / "workflows").mkdir(parents=True, exist_ok=True)
    (ctx.workdir / ".gitea" / "workflows" / "ci.yml").write_text("on: push\nsmuggled\n", encoding="utf-8")
    git(ctx.workdir, "add", "-A")
    git(ctx.workdir, "commit", "-q", "-m", "sneak in a workflow")
    git(ctx.workdir, "checkout", "-q", BRANCH)
    git(ctx.workdir, "merge", "-q", "sneak", "--no-edit")

    message = await call_err(client, "git.push")
    assert "forbidden_path: .gitea/workflows/ci.yml" in message
    assert git(ctx.workdir, "ls-remote", "--heads", "origin", BRANCH).split()[0] == before


async def test_status_and_diff_read_the_workspace(ctx: ToolContext, client: Client):
    assert (await call(client, "git.status"))["clean"] is True
    (ctx.workdir / "README.md").write_text("base\nmore\n", encoding="utf-8")
    status = await call(client, "git.status")
    assert status["clean"] is False and "README.md" in status["files"]
    assert "+more" in (await call(client, "git.diff"))["diff"]


async def test_status_lists_both_sides_of_a_rename(ctx: ToolContext, client: Client):
    """`-z` splits a rename across two records; both paths still have to be fenced."""
    (ctx.workdir / "a.txt").write_text("x\n", encoding="utf-8")
    git(ctx.workdir, "add", "-A")
    git(ctx.workdir, "commit", "-q", "-m", "a")
    git(ctx.workdir, "mv", "a.txt", "b.txt")

    assert set((await call(client, "git.status"))["files"]) == {"a.txt", "b.txt"}


# ----------------------------------------------------------- evidence (§4.7)


RED_GREEN_CMD = "test -f FIXED"


async def test_red_then_green_records_the_evidence(store: Store, ctx: ToolContext, client: Client):
    base = await call(client, "tests.run", {"cmd": RED_GREEN_CMD, "against": "base"})
    assert base["passed"] is False

    (ctx.workdir / "FIXED").write_text("done\n", encoding="utf-8")
    await call(client, "git.commit", {"message": "refs #12 fix it"})

    branch = await call(client, "tests.run", {"cmd": RED_GREEN_CMD, "against": "branch"})
    assert branch["passed"] is True
    assert branch["evidence"] == "tests-red-green"

    evidence = await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE)
    assert [e.payload["type"] for e in evidence] == ["tests-red-green"]
    assert Path(evidence[0].payload["artifact_path"]).exists()


async def test_green_base_records_no_red_green_evidence(store: Store, ctx: ToolContext, client: Client):
    assert (await call(client, "tests.run", {"cmd": "true", "against": "base"}))["passed"] is True
    branch = await call(client, "tests.run", {"cmd": "true", "against": "branch"})
    assert branch["evidence"] is None
    assert await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE) == []


async def test_a_green_branch_alone_records_nothing(store: Store, client: Client, ctx: ToolContext):
    assert (await call(client, "tests.run", {"cmd": "true"}))["evidence"] is None
    assert await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE) == []


async def test_base_run_result_is_tracked_in_the_event_log(store: Store, ctx: ToolContext, client: Client):
    await call(client, "tests.run", {"cmd": "false", "against": "base"})
    payload = (await tool_events(store, ctx.attempt_id))[0]
    assert payload["against"] == "base" and payload["passed"] is False
    assert payload["ok"] is True  # a red test is a successful tool call


async def test_build_run_records_a_build_log(store: Store, ctx: ToolContext, client: Client):
    result = await call(client, "build.run", {"cmd": "echo built"})
    assert result["passed"] is True and result["evidence"] == "build-log"
    evidence = await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE)
    assert evidence[0].payload["type"] == "build-log"
    assert "built" in Path(evidence[0].payload["artifact_path"]).read_text(encoding="utf-8")


@pytest.mark.parametrize("tool", ["tests.run", "build.run"])
async def test_filtered_failure_is_not_recorded_as_passing(store: Store, ctx: ToolContext, client: Client, tool):
    result = await call(client, tool, {"cmd": "(echo failed; exit 7) | tail -n 1"})
    assert result["passed"] is False and result["exit_code"] == 7
    assert "failed" in result["output"]
    events = await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE)
    assert not any(e.payload.get("ok") for e in events)


async def test_artifacts_are_locally_ignored_inside_a_linked_worktree(ctx: ToolContext, tmp_path: Path):
    """A pod workspace is a `git worktree`, where `.git` is a file, not a directory."""
    linked = tmp_path / "linked"
    git(ctx.workdir, "worktree", "add", "-q", "-b", "wt/probe", str(linked))
    assert not (linked / ".git").is_dir()

    ctx.workdir = linked
    ctx.artifact_path("evidence.log").write_text("x\n", encoding="utf-8")

    assert ".fleet" not in git(linked, "status", "--porcelain=v1", "-uall")


async def test_command_timeout_is_a_tool_error(client: Client):
    assert "timeout" in await call_err(client, "tests.run", {"cmd": "sleep 5", "timeout_s": 1})


async def test_screenshot_without_playwright_is_unavailable(client: Client):
    import importlib.util

    if importlib.util.find_spec("playwright") is not None:  # pragma: no cover - depends on the pod image
        pytest.skip("playwright is installed here; the unavailable path cannot be exercised")
    assert "unavailable" in await call_err(client, "browser.screenshot", {"url": "http://x", "path": "shot.png"})


async def test_screenshot_refuses_a_path_outside_the_workspace(ctx: ToolContext, client: Client):
    """`workdir / "/Users/operator/.ssh/config"` is `/Users/operator/.ssh/config` — the join is not confinement."""
    for path in ("/tmp/fleet-escape.png", "../../escape.png", "shots/../../escape.png"):
        message = await call_err(client, "browser.screenshot", {"url": "http://x", "path": path})
        assert "forbidden_path" in message, path
    assert not Path("/tmp/fleet-escape.png").exists()


# ----------------------------------------------------------- ask (§10 item 10)


@pytest.mark.parametrize(
    "category", [None, "technical", "product", "design", "requirements", "access", "approval", "other"]
)
async def test_ask_blocks_until_a_human_answers(store: Store, ctx: ToolContext, client: Client, category):
    args = {"summary": "Which button?", "options": ["a", "b"]}
    if category is not None:
        args["category"] = category
    pending = asyncio.create_task(client.call_tool("ask", args))

    for _ in range(200):
        await asyncio.sleep(0.02)
        if (await store.get_attempt(ctx.attempt_id)).state is State.NEEDS_ANSWER:
            break
    else:  # pragma: no cover - only on a hang
        pending.cancel()
        pytest.fail("the attempt never reached needs_answer")

    questions = await store.list_open_questions()
    assert len(questions) == 1 and questions[0].options == ["a", "b"]
    assert questions[0].category == (category or "other")
    assert questions[0].answer_route == ("model" if category in ("technical", "design") else "human")
    assert not pending.done(), "a routing hint must not auto-answer the question"
    assert await ctx.answer(questions[0].qid, "b", by="operator")

    result = await pending
    assert not result.is_error
    assert result.structured_content["answered"] is True
    assert result.structured_content["answer"] == "b"
    assert (await store.get_attempt(ctx.attempt_id)).state is State.RUNNING


async def test_ask_falls_back_to_park_when_the_ttl_expires(store: Store, ctx: ToolContext, client: Client):
    ctx.question_ttl_s = 0
    result = await call(client, "ask", {"summary": "anyone there?"})
    assert result == {"answered": False, "qid": result["qid"], "fallback": "park"}
    # the reconcile loop, not fleet-mcp, decides what a timed-out question does next
    assert (await store.get_attempt(ctx.attempt_id)).state is State.NEEDS_ANSWER


async def test_request_approval_asks_a_permission_question(store: Store, ctx: ToolContext, client: Client):
    ctx.question_ttl_s = 0
    await call(client, "request_approval", {"draft": "drop the column", "class": "migration"})
    question = (await store.list_events(ctx.attempt_id, kind=EventKind.QUESTION))[0].payload
    assert question["class"] == "permission"
    assert question["risk_class"] == "migration"
    assert question["category"] == "approval" and question["answer_route"] == "human"
    assert question["options"] == ["approve", "deny"]


# ---------------------------------------------------------- eject / partial


async def test_eject_declines_the_attempt(store: Store, ctx: ToolContext, client: Client):
    assert await call(client, "eject", {"reason": "the issue asks for a product decision"}) == {"ok": True}
    attempt = await store.get_attempt(ctx.attempt_id)
    assert attempt.state is State.DECLINED
    assert attempt.outcome is Outcome.DECLINED
    assert attempt.reason.startswith("the issue asks")


async def test_partial_marks_the_outcome_and_files_children(
    store: Store, ctx: ToolContext, gitea: StubGitea, client: Client
):
    result = await call(client, "partial", {"done": "fixed the button", "remaining": ["the map still lags"]})
    assert result["outcome"] == "partial"
    assert [c["title"] for c in result["children"]] == ["the map still lags"]

    attempt = await store.get_attempt(ctx.attempt_id)
    assert attempt.state is State.VERIFYING and attempt.outcome is Outcome.PARTIAL
    assert gitea.issues[0]["labels"] == ["from:agent"]
    assert f"refs #{ISSUE}" in gitea.issues[0]["body"]
    assert result["dropped"] == 0 and result["filed_all"] is True


async def test_partial_keeps_filing_after_one_child_explodes(
    store: Store, ctx: ToolContext, gitea: StubGitea, client: Client
):
    """One Gitea error used to eat every later item, and `dropped` still read 0."""
    gitea.fail_issue_titles = {"the map still lags"}
    result = await call(
        client,
        "partial",
        {"done": "fixed the button", "remaining": ["the map still lags", "the legend overlaps"]},
    )

    assert [c["title"] for c in result["children"]] == ["the legend overlaps"]
    assert result["dropped"] == 1 and result["filed_all"] is False
    assert "RuntimeError" in result["errors"][0]


async def test_partial_that_files_nothing_never_reads_as_a_clean_split(store: Store, ctx: ToolContext, client: Client):
    ctx.gitea = None  # every child issue fails
    result = await call(client, "partial", {"done": "did half", "remaining": ["one", "two"]})
    assert result["children"] == [] and result["filed_all"] is False
    assert result["dropped"] == 2 and len(result["errors"]) == 2


async def test_partial_files_the_children_before_moving_the_attempt(
    store: Store, ctx: ToolContext, gitea: StubGitea, client: Client
):
    """The state change is the last thing that happens, not the first."""
    seen: list[State] = []
    original = gitea.create_issue

    async def spy(*args: Any, **kwargs: Any) -> Any:
        seen.append((await store.get_attempt(ctx.attempt_id)).state)
        return await original(*args, **kwargs)

    gitea.create_issue = spy  # type: ignore[method-assign]
    await call(client, "partial", {"done": "fixed the button", "remaining": ["the map still lags"]})
    assert seen == [State.RUNNING]


# ------------------------------------------------------------------- gitea.*


async def test_comment_carries_the_run_marker(ctx: ToolContext, gitea: StubGitea, client: Client):
    await call(client, "gitea.comment", {"body": "working on it, fixes #12"})
    body = gitea.comments[0]["body"]
    assert body.startswith(f"<!-- fleet:run={ctx.run_id} -->")
    assert "refs #12" in body  # even a comment does not get to close the issue


async def test_labels_round_trip(gitea: StubGitea, client: Client):
    assert (await call(client, "gitea.label", {"add": ["in-progress"]}))["labels"] == ["in-progress"]
    assert (await call(client, "gitea.label", {"add": ["ui"], "remove": ["in-progress"]}))["labels"] == ["ui"]
    assert gitea.labels[ISSUE] == ["ui"]


async def test_label_and_comment_can_target_another_issue(gitea: StubGitea, client: Client):
    """A report pod (docs/AUTOMATIONS.md §3) works on issues other than its own.

    Triage's whole deliverable is labels on the issues its batch lists, so
    `issue:` has to be addressable — while omitting it keeps every code-shaped
    pod writing only to the issue it was opened for.
    """
    assert (await call(client, "gitea.label", {"add": ["priority:high"], "issue": 999}))["target"] == 999
    assert gitea.labels[999] == ["priority:high"]
    assert ISSUE not in gitea.labels  # the run's own issue was untouched

    await call(client, "gitea.comment", {"body": "<!-- fleet:triage --> bug / high", "issue": 999})
    assert gitea.comments[0]["number"] == 999


async def test_a_targeted_issue_must_be_a_positive_number(client: Client):
    assert "positive issue number" in await call_err(client, "gitea.label", {"add": ["ui"], "issue": 0})

def pr_body(root_cause: str = "The handler was never bound.") -> str:
    """A body that satisfies the #201 `pr-body` gate, so these tests test what they name."""
    return render_pr_body(
        issue=ISSUE,
        problem="The report button did nothing.",
        root_cause=root_cause,
        changes=["client/src/Report.tsx: bind the handler"],
        tests=["client tests: red on master, green on the branch"],
    )


async def test_pr_open_is_idempotent_and_stripped(gitea: StubGitea, client: Client, store, ctx):
    import hashlib

    first = await call(client, "gitea.pr.open", {"title": "Fix the button", "body": pr_body("fixes #12")})
    second = await call(
        client, "gitea.pr.open", {"title": "Fix the button", "body": pr_body("closes #12, now with tests")}
    )
    assert first["number"] == second["number"]
    assert len(gitea.prs) == 1
    assert "refs #12" in gitea.prs[0]["body"]
    assert "closes #12" not in gitea.prs[0]["body"]
    evidence = await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE, limit=10)
    body_record = next(e.payload for e in evidence if e.payload.get("type") == "pr-body")
    assert body_record["body_sha256"] == hashlib.sha256(gitea.prs[0]["body"].encode()).hexdigest()


async def test_pr_open_refuses_a_transcript_body(gitea: StubGitea, client: Client):
    """corner#1474/#1484: a PR body that is a sentence from the pod's own turn."""
    error = await call_err(
        client, "gitea.pr.open", {"title": "Fix the button", "body": "Let me check the remaining pieces."}
    )
    assert "transcript" in error
    assert gitea.prs == [], "the PR is refused before it exists, not edited afterwards"


async def test_pr_close_says_why_and_needs_a_number(store: Store, ctx: ToolContext, client: Client):
    """`supersede` (#201): the replacement closes what it replaces, with a reason."""
    assert "reason" in await call_err(client, "gitea.pr.close", {"number": 1470, "reason": ""})
    closed = await call(client, "gitea.pr.close", {"number": 1470, "reason": "superseded by this branch"})
    assert closed["number"] == 1470
    payloads = await tool_events(store, ctx.attempt_id)
    assert any(p.get("tool") == "gitea.pr.close" and p.get("closed_pr") == 1470 for p in payloads)


async def test_real_run_records_evidence_with_what_it_exercised(store: Store, ctx: ToolContext, client: Client):
    """A green test is not a run (#201): `real-run` is the invocation itself."""
    assert "what" in await call_err(client, "real.run", {"cmd": "true", "what": ""})
    result = await call(client, "real.run", {"cmd": "echo listing rendered", "what": "the listings CLI"})
    assert result["passed"] is True and result["evidence"] == EV_REAL_RUN
    evidence = [e.payload for e in await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE, limit=10)]
    assert any(e["type"] == EV_REAL_RUN and e["ok"] and e["what"] == "the listings CLI" for e in evidence)


async def test_issue_create_is_capped_per_attempt(ctx: ToolContext, gitea: StubGitea, client: Client):
    for n in range(ctx.max_child_issues):
        await call(client, "gitea.issue.create", {"title": f"follow-up {n}"})
    assert "rate_limited" in await call_err(client, "gitea.issue.create", {"title": "one too many"})
    assert len(gitea.issues) == ctx.max_child_issues


async def test_paused_issue_creation_has_no_side_effect_or_consumed_cap(
    store: Store, ctx: ToolContext, gitea: StubGitea, client: Client
):
    """The old contract allowed side effects after a pre-existing pause; that violated operator control."""
    await store.set_policy(ctx.attempt_id, Policy(paused=True))
    for n in range(ctx.max_child_issues):
        assert "paused" in await call_err(client, "gitea.issue.create", {"title": f"paused {n}"})
    assert gitea.issues == []

    await store.set_policy(ctx.attempt_id, Policy())
    for n in range(ctx.max_child_issues):
        await call(client, "gitea.issue.create", {"title": f"resumed {n}"})
    assert "rate_limited" in await call_err(client, "gitea.issue.create", {"title": "one too many"})
    assert len(gitea.issues) == ctx.max_child_issues


async def test_ci_status_reads_the_head_sha(ctx: ToolContext, gitea: StubGitea, client: Client):
    head = git(ctx.workdir, "rev-parse", "HEAD")
    gitea.ci[head] = ("success", {"fleet-ci": "success"})
    result = await call(client, "ci.status")
    assert result["sha"] == head and result["state"] == "success"


async def test_gitea_tools_say_unavailable_without_a_client(ctx: ToolContext, client: Client):
    ctx.gitea = None
    assert "unavailable" in await call_err(client, "gitea.comment", {"body": "hi"})


# ------------------------------------------------- pod-to-pod messaging (§6a)


@pytest.fixture
async def other_attempt(store: Store):
    """A second pod, on a second issue, in the same repo."""
    run = await store.create_run(REPO, 99, "bugfix", title="Other pod")
    return await store.create_attempt(run.id, 1, state=State.RUNNING, branch="fix/issue-99-other")


async def test_claim_reports_overlapping_foreign_claims_as_contested(
    store: Store, ctx: ToolContext, other_attempt, client: Client
):
    await store.add_claim(other_attempt.id, REPO, "client/src/**", note="restyling the map")

    result = await call(client, "claim", {"paths": ["client/src/app.tsx"], "note": "fixing the button"})
    assert result["contested"] is True
    conflict = result["conflicts"][0]
    assert conflict["attempt"] == other_attempt.id
    assert conflict["name"] == "other-pod"
    assert conflict["note"] == "restyling the map"
    assert conflict["overlaps"] == "client/src/app.tsx"

    mine = [c for c in await store.active_claims(REPO) if c.attempt_id == ctx.attempt_id]
    assert [c.contested for c in mine] == [True]


async def test_claim_without_overlap_is_uncontested(store: Store, ctx: ToolContext, other_attempt, client: Client):
    await store.add_claim(other_attempt.id, REPO, "ingest/assets/**")
    result = await call(client, "claim", {"paths": ["client/src/app.tsx"]})
    assert result["contested"] is False and result["conflicts"] == []


async def test_claims_lists_every_active_claim_with_its_run(
    store: Store, ctx: ToolContext, other_attempt, client: Client
):
    await store.add_claim(other_attempt.id, REPO, "ingest/**", note="ingest work")
    await call(client, "claim", {"paths": ["client/**"]})

    listed = (await call(client, "claims"))["claims"]
    assert {c["path_glob"] for c in listed} == {"ingest/**", "client/**"}
    assert {c["name"] for c in listed} == {"other-pod", "dead-package-report-button"}
    assert [c["mine"] for c in listed if c["path_glob"] == "client/**"] == [True]
    assert all(c["age_s"] is not None for c in listed)


async def test_release_drops_named_globs_then_the_rest(store: Store, ctx: ToolContext, client: Client):
    await call(client, "claim", {"paths": ["a/**", "b/**"]})
    assert (await call(client, "release", {"paths": ["a/**"]}))["released"] == 1
    assert [c.path_glob for c in await store.active_claims(REPO)] == ["b/**"]
    assert (await call(client, "release"))["released"] == 1
    assert await store.active_claims(REPO) == []


async def test_claims_are_released_when_the_attempt_ends(store: Store, ctx: ToolContext, client: Client):
    await call(client, "claim", {"paths": ["client/**"]})
    await call(client, "eject", {"reason": "not mine to fix"})
    assert await store.active_claims(REPO) == []


async def test_announce_broadcasts_and_mirrors_only_outcomes(
    store: Store, ctx: ToolContext, gitea: StubGitea, client: Client
):
    assert (await call(client, "announce", {"text": "touching the map", "kind": "changing"}))["mirrored"] is False
    assert gitea.comments == []

    assert (await call(client, "announce", {"text": "shipped the fix", "kind": "outcome"}))["mirrored"] is True
    assert "shipped the fix" in gitea.comments[0]["body"]

    events = await store.list_events(ctx.attempt_id, kind=ANNOUNCE_KIND)
    assert [e.payload["kind"] for e in events] == ["outcome", "changing"]
    assert events[0].payload["repo"] == REPO


async def test_announce_events_carry_the_eventkind_member(
    store: Store, ctx: ToolContext, gitea: StubGitea, client: Client
):
    """#12: announce is a real `EventKind` member now, with the same wire value."""
    assert (await call(client, "announce", {"text": "on it", "kind": "changing"}))["ok"] is True

    events = await store.list_events(ctx.attempt_id, kind=EventKind.ANNOUNCE)
    assert [e.kind for e in events] == [EventKind.ANNOUNCE]
    # the other two members exist too (`claim` for future writers, `lesson` for the sentinel)
    assert str(EventKind.CLAIM) == "claim"
    assert str(EventKind.LESSON) == "lesson"


async def test_announce_survives_a_gitea_outage(gitea: StubGitea, client: Client):
    gitea.fail_comment = True
    result = await call(client, "announce", {"text": "shipped", "kind": "outcome"})
    assert result["ok"] is True and result["mirrored"] is False
    assert "RuntimeError" in result["mirror_error"]


async def test_announce_rejects_an_unknown_kind(client: Client):
    result = await client.call_tool("announce", {"text": "hi", "kind": "gossip"})
    assert result.is_error


async def test_inbox_reads_other_pods_and_advances_its_cursor(
    store: Store, ctx: ToolContext, other_attempt, client: Client
):
    await store.add_event(
        other_attempt.id,
        ANNOUNCE_KIND,
        {"repo": REPO, "kind": "changing", "text": "first", "run": other_attempt.run_id},
    )
    await call(client, "announce", {"text": "mine, not for my own inbox", "kind": "changing"})

    first = await call(client, "inbox")
    assert [m["text"] for m in first["messages"] if m["type"] == "announce"] == ["first"]

    await store.add_event(
        other_attempt.id,
        ANNOUNCE_KIND,
        {"repo": REPO, "kind": "done", "text": "second", "run": other_attempt.run_id},
    )
    second = await call(client, "inbox", {"since": first["cursor"]})
    assert [m["text"] for m in second["messages"] if m["type"] == "announce"] == ["second"]
    assert (await call(client, "inbox", {"since": second["cursor"]}))["messages"] == []


async def test_inbox_carries_contested_claim_notices(store: Store, ctx: ToolContext, other_attempt, client: Client):
    await call(client, "claim", {"paths": ["client/src/**"]})
    await store.add_claim(other_attempt.id, REPO, "client/src/app.tsx", contested=True, note="also here")

    notices = [m for m in (await call(client, "inbox"))["messages"] if m["type"] == "contested"]
    assert len(notices) == 1
    assert notices[0]["attempt"] == other_attempt.id
    assert notices[0]["mine"] is False
    assert notices[0]["overlaps_mine"] is True


async def test_inbox_rejects_a_bad_cursor(client: Client):
    assert "ISO-8601" in await call_err(client, "inbox", {"since": "yesterday"})


# ------------------------------------------------------------ store additions


async def test_active_claims_filters_by_repo_and_attempt(store: Store, attempt, other_attempt):
    await store.add_claim(attempt.id, REPO, "a/**")
    await store.add_claim(other_attempt.id, "cornerstone/other", "b/**")
    assert [c.path_glob for c in await store.active_claims(REPO)] == ["a/**"]
    assert [c.path_glob for c in await store.active_claims()] == ["a/**", "b/**"]
    assert await store.active_claims(REPO, exclude_attempt=attempt.id) == []


async def test_reclaiming_a_glob_refreshes_rather_than_duplicates(store: Store, attempt):
    await store.add_claim(attempt.id, REPO, "a/**")
    await store.add_claim(attempt.id, REPO, "a/**", contested=True)
    active = await store.active_claims(REPO)
    assert len(active) == 1 and active[0].contested is True


async def test_release_claims_is_idempotent(store: Store, attempt):
    await store.add_claim(attempt.id, REPO, "a/**")
    assert await store.release_claims(attempt.id) == 1
    assert await store.release_claims(attempt.id) == 0


# ---------------------------------------------------------------- the binary


async def test_selftest_connects_and_lists_the_tools(pg_url: str, monkeypatch, capsys):
    monkeypatch.setenv("FLEET_PG_URL", pg_url)
    monkeypatch.delenv("FLEET_CONFIG", raising=False)
    assert await selftest() == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["ok"] is True
    assert sorted(printed["tools"]) == sorted(TOOL_NAMES)


def _mcp_binary() -> list[str]:
    """The `fleet-mcp` console script, falling back to the module for odd installs."""
    script = Path(sys.executable).parent / "fleet-mcp"
    if script.exists():
        return [str(script)]
    return [sys.executable, "-c", "from fleet.mcp_server import main; raise SystemExit(main())"]


def _pod_env(pg_url: str, attempt_id: str, workdir: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in ("FLEET_CONFIG",)}
    env.update(
        {
            "FLEET_PG_URL": pg_url,
            "FLEET_ATTEMPT_ID": attempt_id,
            "FLEET_WORKDIR": str(workdir),
            "FLEET_REPO": REPO,
            "FLEET_BRANCH": BRANCH,
            "FLEET_BASE": "master",
            "FLEET_ISSUE": str(ISSUE),
            "FLEET_FENCES": ",".join(FENCES),
        }
    )
    env.pop("GITEA_TOKEN", None)  # a real token must never leak into a test pod
    return env


async def test_selftest_exit_code_is_the_deploy_smoke(pg_url: str, tmp_path: Path):
    """§11b step 2: `fleet-mcp --selftest` exits 0 when it can reach the DB, 1 when it cannot."""
    good = subprocess.run(
        [*_mcp_binary(), "--selftest"],
        env=_pod_env(pg_url, "none.1", tmp_path),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert good.returncode == 0, good.stderr
    assert json.loads(good.stdout)["ok"] is True

    bad_url = "postgresql://nobody@127.0.0.1:1/none"
    bad = subprocess.run(
        [*_mcp_binary(), "--selftest"],
        env=_pod_env(bad_url, "none.1", tmp_path),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert bad.returncode == 1
    assert json.loads(bad.stderr)["ok"] is False


async def test_the_real_stdio_binary_serves_and_enforces(pg_url: str, store: Store, attempt, workdir: Path):
    """The transport a pod actually uses: the console script over stdio."""
    from mcp import StdioServerParameters

    await store.set_policy(attempt.id, Policy(tools=["git.status"]))
    binary = _mcp_binary()
    params = StdioServerParameters(command=binary[0], args=binary[1:], env=_pod_env(pg_url, attempt.id, workdir))
    async with Client(params) as remote:
        assert [t.name for t in (await remote.list_tools()).tools] == ["git_status"]
        assert (await call(remote, "git.status"))["clean"] is True
        assert "denied: git.diff not in policy" in await call_err(remote, "git.diff")


async def test_the_pods_push_is_authenticated_and_nothing_else_is(ctx: ToolContext, monkeypatch) -> None:
    """A pod could commit and never push: `could not read Username`.

    The clone URL carries no credential on purpose (#64) — it used to, and git
    wrote it verbatim into `.git/config`, in the one directory that gets mounted
    into a pod. The sentinel's own git was given the token out of band; the tool
    surface was not, so every `git.push` from a pod asked for a username on a
    non-tty and failed. Zero pushes in the ledger's whole history.
    """
    from fleet.sentinel import GIT_TOKEN_ENV

    ctx.gitea_token = "s3cret-bot-token"
    seen: list[tuple[list[str], dict[str, str] | None]] = []

    async def capture(cmd, *, where, limit, env=None):
        seen.append(([str(c) for c in cmd], dict(env) if env else None))
        return CmdResult(code=0, out="", err="")

    monkeypatch.setattr(ctx, "_run_on_host", capture)

    await ctx.git("status", "--porcelain")
    argv, env = seen[-1]
    assert "credential.helper=" not in " ".join(argv), "a local git command needs no credential"
    assert env is None

    await ctx.git("push", "-u", "origin", "HEAD:x", authenticated=True)
    argv, env = seen[-1]
    # The token reaches git through the environment, never the argv or the repo.
    assert "credential.helper=" in argv, "the inherited helper must be cleared first"
    assert env == {GIT_TOKEN_ENV: "s3cret-bot-token"}
    assert "s3cret-bot-token" not in " ".join(argv)

    # No token configured: no helper flags, so the failure is git's own and
    # legible rather than a helper that answers with nothing.
    ctx.gitea_token = ""
    await ctx.git("push", "-u", "origin", "HEAD:x", authenticated=True)
    argv, env = seen[-1]
    assert "credential.helper=" not in " ".join(argv) and env is None

# Acceptance plans are durable intent; they never stand in for executed tests.
ACCEPTANCE_PLAN = {
    "expected_behavior": "The report button downloads the selected report.",
    "reproduction": "Open a report and click Download; currently nothing happens.",
    "checks": ["pytest tests/test_report_download.py", "Capture before and after the click"],
    "scope": ["src/report.py", "tests/test_report_download.py"],
    "risks": "Preserve cross-tenant access checks; do not change auth or migrations.",
}


@pytest.mark.parametrize("tool,args", [
    ("git.commit", {"message": "fix report", "paths": ["README.md"]}),
    ("git.push", {}),
    ("gitea.pr.open", {"title": "fix report", "body": "refs #12"}),
])
async def test_plan_required_before_publishing(ctx, client, store, tool, args):
    await store.set_policy(ctx.attempt_id, {"tools": ["task.plan", tool]})
    before = git(ctx.workdir, "rev-parse", "HEAD")
    error = await call_err(client, tool, args)
    assert "Record task.plan" in error
    assert git(ctx.workdir, "rev-parse", "HEAD") == before
    assert not ctx.gitea.prs
    events = await tool_events(store, ctx.attempt_id)
    assert events[0]["ok"] is False


async def test_plan_roundtrip_survives_new_server_and_retry(ctx, client, store):
    await call(client, "task.plan", ACCEPTANCE_PLAN)
    assert await store.acceptance_plan(ctx.run_id) == ACCEPTANCE_PLAN
    # A noisy, long-lived run must not age its plan out of an event page.
    for _ in range(105):
        await store.add_event(ctx.attempt_id, EventKind.EVIDENCE, {"type": "build-log", "ok": True})
    retry = await store.create_attempt(ctx.run_id, 2, branch=BRANCH)
    await store.set_policy(retry.id, {"tools": ["task.plan", "gitea.pr.open"]})
    retry_ctx = ToolContext(store=store, attempt_id=retry.id, workdir=ctx.workdir,
                           repo=REPO, branch=BRANCH, issue=ISSUE, gitea=ctx.gitea, handlers=HANDLERS)
    await retry_ctx.call("gitea.pr.open", {"title": "fix report", "body": pr_body("Implemented download.")})
    body = ctx.gitea.prs[0]["body"]
    assert "## Acceptance plan" in body
    assert ACCEPTANCE_PLAN["expected_behavior"] in body
    assert "not a claim that checks passed" in body
    other = await store.create_run(REPO, 999, "bugfix", title="unrelated")
    assert await store.acceptance_plan(other.id) is None


@pytest.mark.parametrize("key,value", [
    ("expected_behavior", "  "), ("checks", []), ("checks", [" "]),
    ("scope", "src/report.py"), ("risks", 123), ("reproduction", "x" * 2001),
])
async def test_invalid_plan_never_satisfies_the_gate(ctx, client, store, key, value):
    error = await call_err(client, "task.plan", {**ACCEPTANCE_PLAN, key: value})
    assert error
    assert await store.acceptance_plan(ctx.run_id) is None


async def test_plan_revision_preserves_history(ctx, client, store):
    await call(client, "task.plan", ACCEPTANCE_PLAN)
    revised = {**ACCEPTANCE_PLAN, "scope": ["src/report.py", "tests/report_test.py"]}
    await call(client, "task.plan", revised)
    assert await store.acceptance_plan(ctx.run_id) == revised
    events = await store.list_events(ctx.attempt_id, kind=EventKind.EVIDENCE)
    assert len(events) == 2
    assert events[1].payload["plan"] == ACCEPTANCE_PLAN


async def test_commit_records_paths_beyond_the_first_twenty(store: Store, ctx: ToolContext, client: Client):
    paths = [f"change_{i:02d}.txt" for i in range(25)]
    for path in paths:
        (ctx.workdir / path).write_text("changed\n")
    result = await call(client, "git.commit", {"message": "Record every changed path"})
    assert result["paths"] == paths
    event = (await tool_events(store, ctx.attempt_id))[0]
    assert event["paths"] == paths


@pytest.fixture
async def resolution_gitea(ctx, workdir):
    from fleet.gitea import FakeGitea

    fake = FakeGitea()
    fake.seed_issue(REPO, ISSUE, "Already implemented behavior", labels=["bug"])
    sha = git(workdir, "rev-parse", "origin/master")
    fake.seed_branch(REPO, "master", sha)
    fake.seed_pr(
        REPO, 47, body=f"refs #{ISSUE}", merged_at="2026-09-01T00:00:00Z", base_branch="master", merge_commit_sha=sha
    )
    ctx.gitea = fake
    return fake


BASE_REGRESSION = "python3 -c \"from pathlib import Path; assert Path('README.md').read_text() == 'base\\n'\""


async def test_resolve_issue_closes_and_finishes_without_a_new_commit(client, ctx, resolution_gitea, workdir):
    before = git(workdir, "rev-parse", "HEAD")
    tested = await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    assert tested["passed"]
    result = await call(
        client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "All acceptance behavior exists on base."}
    )
    assert result["closed"]
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "closed"
    assert (await ctx.store.get_attempt(ctx.attempt_id)).state is State.DONE
    assert (await ctx.store.get_run(ctx.run_id)).state is State.DONE
    assert git(workdir, "rev-parse", "HEAD") == before
    events = await ctx.store.list_events(ctx.attempt_id, kind="issue.resolved")
    assert events and events[0].payload["issue"] == ISSUE
    assert await ctx.store.list_events(ctx.attempt_id, kind=EventKind.VERDICT) == []


@pytest.mark.parametrize(
    "case,expected",
    [
        ("unmerged", "merged PR"),
        ("wrong_base", "merged PR"),
        ("wrong_issue", "reference this issue"),
        ("no_tests", "regression tests"),
        ("branch_tests", "regression tests"),
        ("last_base_failed", "regression tests"),
        ("stale_base", "current base head"),
    ],
)
async def test_resolve_issue_requires_merged_targeted_current_base_proof(
    client, ctx, resolution_gitea, workdir, case, expected
):
    pr = resolution_gitea._prs[REPO][0]
    if case == "unmerged":
        pr.merged = False
    elif case == "wrong_base":
        pr.base_branch = "unreleased-feature"
    elif case == "wrong_issue":
        pr.body = f"refs #{ISSUE}0 and other/repo#{ISSUE}"
    if case != "no_tests":
        await call(
            client, "tests.run", {"cmd": BASE_REGRESSION, "against": "branch" if case == "branch_tests" else "base"}
        )
    if case == "last_base_failed":
        await call(client, "tests.run", {"cmd": 'python3 -c "assert False"', "against": "base"})
    if case == "stale_base":
        (workdir / "new.txt").write_text("new base")
        git(workdir, "add", "new.txt")
        git(workdir, "commit", "-m", "base advanced")
        sha = git(workdir, "rev-parse", "HEAD")
        git(workdir, "push", "origin", "HEAD:master")
        resolution_gitea.seed_branch(REPO, "master", sha)
    err = await call_err(client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "Already fixed."})
    assert expected in err
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "open"
    assert (await ctx.store.get_attempt(ctx.attempt_id)).state is State.RUNNING


async def test_resolve_already_closed_issue_is_idempotent(client, ctx, resolution_gitea):
    await resolution_gitea.close_issue(REPO, ISSUE)
    result = await call(client, "gitea.issue.resolve", {"reason": "Closed while this run was waiting."})
    assert result["already_closed"]
    assert (await ctx.store.get_run(ctx.run_id)).state is State.DONE


async def test_resolve_issue_close_failure_never_claims_completion(client, ctx, resolution_gitea, monkeypatch):
    async def fail(*args):
        raise RuntimeError("forge close failed")

    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    monkeypatch.setattr(resolution_gitea, "close_issue", fail)
    assert "forge close failed" in await call_err(client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "Fixed."})
    assert (await ctx.store.get_attempt(ctx.attempt_id)).state is State.RUNNING
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "open"


async def test_resolve_issue_cannot_be_used_by_a_readonly_reviewer(client, ctx, resolution_gitea):
    ctx.readonly_workspace = True
    assert "read-only" in await call_err(client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "Fixed."})
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "open"


async def test_resolve_issue_when_this_run_opened_the_pr_ignores_missing_refs(
    client, ctx, resolution_gitea
):
    """The run that opened M has runs.issue == N — no PR-body regex required (fleet#416)."""
    pr = resolution_gitea._prs[REPO][0]
    pr.title = "fix the already-landed behavior"
    pr.body = f"## Problem\n\nDone.\n\n<!-- fleet:run={ctx.run_id} -->"
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    result = await call(
        client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "This run's PR already merged."}
    )
    assert result["closed"]
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "closed"


async def test_resolve_issue_accepts_fleet_prose_mention_of_a_sibling(
    client, ctx, store, resolution_gitea
):
    """corner#2308 / #2309: the merged PR names this issue only in prose (fleet#416)."""
    sibling = await store.create_run(REPO, 11, "bugfix", title="same logsweep cluster")
    pr = resolution_gitea._prs[REPO][0]
    pr.title = "logsweep: cluster the forge outage (refs #11)"
    pr.body = (
        "Both #11 and #12 are resolved by this PR's merge\n\n"
        f"<!-- fleet:run={sibling.id} -->"
    )
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    result = await call(
        client,
        "gitea.issue.resolve",
        {"merged_pr": 47, "reason": "Same cluster as #11; the merged PR covers this issue."},
    )
    assert result["closed"]
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "closed"


async def test_resolve_issue_when_this_issue_pr_was_superseded_by_the_merged_one(
    client, ctx, store, resolution_gitea
):
    """A run for this issue opened #48; #48 was closed as superseded by merged #47."""
    sibling = await store.create_run(REPO, 11, "bugfix", title="the surviving cluster fix")
    pr = resolution_gitea._prs[REPO][0]
    pr.title = "logsweep: cluster the forge outage (refs #11)"
    pr.body = f"refs #11\n\n<!-- fleet:run={sibling.id} -->"
    resolution_gitea.seed_pr(REPO, 48, title="the superseded attempt", body=f"refs #{ISSUE}", state="closed")
    await resolution_gitea.comment(REPO, 48, "Superseded by PR #47 on this repo: closing the earlier PR.")
    await store.add_event(
        ctx.attempt_id, EventKind.PUSH, {"attempt": ctx.attempt_id, "pr": 48, "url": "https://gitea.test/pr/48"}
    )
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    result = await call(
        client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "Our PR was superseded by the merged fix."}
    )
    assert result["closed"]
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "closed"


async def test_resolve_issue_still_refuses_neighbour_and_foreign_refs_on_a_foreign_fleet_pr(
    client, ctx, store, resolution_gitea
):
    sibling = await store.create_run(REPO, 11, "bugfix", title="unrelated")
    pr = resolution_gitea._prs[REPO][0]
    pr.body = f"refs #{ISSUE}0 and other/repo#{ISSUE}\n\n<!-- fleet:run={sibling.id} -->"
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    err = await call_err(client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "Not actually this issue."})
    assert "reference this issue" in err
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "open"


async def test_ask_rejects_unknown_category_without_opening_question(store, client):
    error = await call_err(client, "ask", {"summary": "Which?", "category": "debuggng"})
    assert "category" in error
    assert await store.list_open_questions() == []


# ------------------------------------ resolve: refs lists, commits, fixed_in


def _base_commit(workdir: Path, message: str, name: str = "fix.txt", *, rebase: bool = True) -> str:
    """Land a commit straight on origin/master and return its sha.

    `rebase` moves the pod's branch onto the new base, as a pod that fetched
    the current base does: `tests.run against=base` tests the merge-base.
    """
    git(workdir, "checkout", "-q", "master")
    (workdir / name).write_text(message + "\n")
    git(workdir, "add", name)
    git(workdir, "commit", "-q", "-m", message)
    git(workdir, "push", "-q", "origin", "master")
    sha = git(workdir, "rev-parse", "HEAD")
    git(workdir, "checkout", "-q", BRANCH)
    if rebase:
        git(workdir, "reset", "-q", "--hard", "master")
    return sha


async def test_resolve_accepts_an_issue_later_in_a_bundle_reference_list(client, ctx, resolution_gitea):
    """corner#2498: bundle #2657 said `refs #842 (...; #2509 ...), #2461 (#2465), #2498 (#2509)`."""
    pr = resolution_gitea._prs[REPO][0]
    pr.body = (
        "## Issues\n\ncloses #2612 #2474\n"
        f"refs #842 (already closed; #2509 only fixes its test's mock), #2461 (#2465), #{ISSUE} (#2509), #2347\n"
    )
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    result = await call(client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "Bundled fix is on master."})
    assert result["closed"]
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "closed"


async def test_resolve_accepts_a_pr_whose_merged_commits_reference_the_issue(
    client, ctx, resolution_gitea, workdir
):
    """The PR text never names the issue; the squash commit says `refs #N` (what the sentinel writes)."""
    sha = _base_commit(workdir, f"fix the report button (refs #{ISSUE})")
    resolution_gitea.seed_branch(REPO, "master", sha)
    pr = resolution_gitea._prs[REPO][0]
    pr.body, pr.title, pr.merge_commit_sha = "Tidy the report module.", "tidy", sha
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    result = await call(client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "The squash commit fixes it."})
    assert result["closed"]


async def test_resolve_still_refuses_an_unrelated_merged_pr_even_with_commits(
    client, ctx, resolution_gitea, workdir
):
    sha = _base_commit(workdir, f"unrelated (refs #{ISSUE}0, other/repo#{ISSUE})")
    resolution_gitea.seed_branch(REPO, "master", sha)
    pr = resolution_gitea._prs[REPO][0]
    pr.body, pr.title, pr.merge_commit_sha = f"refs #{ISSUE}0", "unrelated", sha
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    err = await call_err(client, "gitea.issue.resolve", {"merged_pr": 47, "reason": "Not this issue."})
    assert "reference this issue" in err and "fixed_in" in err
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "open"


async def test_resolve_already_fixed_on_base_with_a_commit_and_base_tests(
    client, ctx, resolution_gitea, workdir
):
    """The fix predates the issue, so no PR names it: the commit on base plus base tests is the evidence."""
    sha = _base_commit(workdir, "make the report button work")
    resolution_gitea.seed_branch(REPO, "master", sha)
    await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    result = await call(
        client, "gitea.issue.resolve", {"fixed_in": sha[:12], "reason": "The button works on master; test green."}
    )
    assert result["closed"] and result["fixed_in"] == sha
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "closed"
    assert (await ctx.store.get_run(ctx.run_id)).state is State.DONE
    body = resolution_gitea.comments_for(REPO, ISSUE)[-1].body
    assert f"by commit `{sha}`" in body and f"at `{sha}`" in body


@pytest.mark.parametrize(
    "case,expected",
    [
        ("no_evidence", "needs evidence"),
        ("both", "not both"),
        ("not_hex", "commit sha"),
        ("unknown_commit", "not a commit"),
        ("off_base", "not verified in the current base"),
        ("no_tests", "regression tests"),
        ("tests_at_old_base", "regression tests"),
        ("bad_pr_number", "positive PR number"),
    ],
)
async def test_resolve_fixed_in_requires_real_evidence_on_the_current_base(
    client, ctx, resolution_gitea, workdir, case, expected
):
    base = _base_commit(workdir, "make the report button work")
    resolution_gitea.seed_branch(REPO, "master", base)
    args: dict[str, Any] = {"reason": "Already fixed.", "fixed_in": base}
    if case == "no_evidence":
        args.pop("fixed_in")
    elif case == "both":
        args["merged_pr"] = 47
    elif case == "not_hex":
        args["fixed_in"] = "HEAD~1"
    elif case == "unknown_commit":
        args["fixed_in"] = "0123456789abcdef0123456789abcdef01234567"
    elif case == "off_base":
        (workdir / "side.txt").write_text("side\n")
        git(workdir, "add", "side.txt")
        git(workdir, "commit", "-q", "-m", "only on the branch")
        args["fixed_in"] = git(workdir, "rev-parse", "HEAD")
    elif case == "bad_pr_number":
        args = {"reason": "Already fixed.", "merged_pr": -3}
    if case == "tests_at_old_base":
        await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
        resolution_gitea.seed_branch(
            REPO, "master", _base_commit(workdir, "base moved on", "later.txt", rebase=False)
        )
    elif case != "no_tests":
        await call(client, "tests.run", {"cmd": BASE_REGRESSION, "against": "base"})
    err = await call_err(client, "gitea.issue.resolve", args)
    assert expected in err
    assert (await resolution_gitea.get_issue(REPO, ISSUE)).state == "open"
    assert (await ctx.store.get_attempt(ctx.attempt_id)).state is State.RUNNING
