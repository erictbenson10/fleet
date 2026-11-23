"""The release loop (cornerstone/fleet#138).

A deploy that passes smoke records its verified revision and can cut a release.
The last-good marker is historical evidence; inspect the process and health
endpoint separately when establishing what is running now.

- `fleet release-cut <sha>` — what the deploy job calls after a green smoke:
  cuts `fleet-vN` for the deployed SHA, the commit's subject as the body.
  Idempotent: a re-run of a green deploy never cuts a second tag.
- `fleet status` / `fleet watch` — a version line, from `.last-good-sha`.
- any `fleet` command — a one-line `update available: <current> → <latest>`
  on stderr when the box is behind the newest *release*. The comparison is
  against the release, never `origin/master`: master moving is not the same as
  a deploy having succeeded, and conflating the two is what made the current
  state invisible.
- `fleet update` — pulls the newest release forward the same way the deploy
  job does (fetch, checkout, `uv sync`, `fleet db migrate`, install the unit
  file, restart), through the drain path rather than under running attempts.
"""

from __future__ import annotations

import asyncio
import os
import re
import shlex
import shutil
import subprocess
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import click

from fleet.cli.client import FleetClient
from fleet.cli.render import to_ansi
from fleet.gitea import GiteaClient
from fleet.versions import (
    CHECKOUT_ENV,
    TOKEN_ENV,
    checkout_root,
    gitea_credentials,
    load_env_file,
    read_last_good_sha,
    repo_from_remote,
)

# ------------------------------------------------------------------ the hint


def update_hint(current: str | None, latest: dict[str, Any] | None) -> str | None:
    """`update available: <current> → <latest>`, or None to stay silent.

    Silent when there is nothing to compare from (no `.last-good-sha` yet —
    the box has never had a green deploy) or no releases cut yet, and silent
    when the box already is the newest release.
    """
    if not current or not latest:
        return None
    target = str(latest.get("target_commitish") or "")
    if not target or current == target:
        return None
    tag = str(latest.get("tag_name") or "latest")
    return f"update available: {current[:7]} → {tag} ({target[:7]}) — run 'fleet update'"


def latest_release(repo: str, *, timeout: float = 3.0) -> dict[str, Any] | None:
    """The newest release for the repo, or None (never raises).

    The one cheap Gitea read every command may make on the way out; anything
    wrong — no network, Gitea down, an API change — is the silent path.
    """
    creds = gitea_credentials()
    if not creds:
        return None
    url, token = creds

    async def work() -> dict[str, Any] | None:
        client = GiteaClient(url, token, timeout=timeout)
        try:
            releases = await client.list_releases(repo, limit=1)
        finally:
            await client.aclose()
        return releases[0] if releases else None

    try:
        return asyncio.run(work())
    except Exception:
        return None


# ------------------------------------------------------------------ the plan


def plan_update_steps(root: Path | str, tag: str) -> list[list[str]]:
    """Use the same serialized drain, verification and rollback supervisor as CI."""
    return [
        ["git", "fetch", "-q", "origin", "--tags"],
        ["python3", str(Path(root) / "deploy/rollout.py"), "--root", str(root), tag],
    ]


def _subprocess_runner(step: list[str], env_extra: list[str], root: Path | str) -> int:
    env = dict(os.environ)
    for pair in env_extra:
        name, _, _value = pair.partition("=")
        env.setdefault(name, _value)  # the operator's shell wins over the .env
    # The supervisor must survive replacement of both its checkout and venv.
    if step[0] == "python3":
        with tempfile.TemporaryDirectory(prefix="fleet-update-") as staging:
            script = Path(staging) / "rollout.py"
            shutil.copyfile(step[1], script)
            step = [step[0], str(script), *step[2:]]
            return subprocess.run(step, cwd=str(root), env=env).returncode
    return subprocess.run(step, cwd=str(root), env=env).returncode


async def run_update(
    *, client: FleetClient, gitea: Any, repo: str, root: Path | str, by: str,
    tag: str | None = None, timeout_s: float = 300.0, health_timeout_s: float = 90.0,
    poll_s: float = 2.0,
    runner: Callable[[list[str], list[str], Path | str], int] | None = None,
    health: Callable[[], bool] | None = None,
    out: Callable[[str], None] = click.echo,
) -> None:
    """Deploy through the shared supervisor; never change durable operator pauses.

    The supervisor stops/drains fleetd before touching the tree, serializes
    updates, verifies status and MCP, and restores the previous deployment on
    failure. It uses the configured daemon drain timeout. Legacy timing/client
    arguments remain accepted for callers; they do not override that policy.
    """
    if tag is None:
        releases = await gitea.list_releases(repo)
        if not releases:
            raise click.ClickException(f"no releases on {repo} — nothing to update to")
        tag = str(releases[0]["tag_name"])
    if not tag or tag.startswith("-"):
        raise click.ClickException("invalid release tag")
    out(f"target {tag}; supervisor will drain, verify and recover on failure")
    runner = runner or _subprocess_runner
    for step in plan_update_steps(root, tag):
        out("   $ " + " ".join(shlex.quote(part) for part in step))
        code = runner(step, load_env_file(root), root)
        if code:
            raise click.ClickException(f"{step[0]} failed (exit {code}); see supervisor recovery log")
    out(f"deployment check passed for {tag}; operator pause state preserved")


# ---------------------------------------------------------------- the verbs


def _require_checkout() -> Path:
    root = checkout_root()
    if root is None:
        raise click.UsageError(
            f"cannot find the checkout: set {CHECKOUT_ENV}, or run from a venv `uv sync` made at the repo root"
        )
    return Path(root)


def _require_repo(root: Path, repo_opt: str | None) -> str:
    repo = repo_opt or os.environ.get("FLEET_REPO") or repo_from_remote(root)
    if not repo:
        raise click.UsageError("cannot work out which repo: pass --repo or set FLEET_REPO")
    return repo


def _require_credentials(root: Path) -> tuple[str, str]:
    creds = gitea_credentials(root)
    if not creds:
        raise click.UsageError(f"no Gitea token: set {TOKEN_ENV} (it is in the checkout's .env — or source that)")
    return creds


def _commit_subject(root: Path, sha: str) -> str:
    try:
        out = subprocess.run(
            ["git", "-C", str(root), "log", "-1", "--format=%s", sha],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return out.stdout.strip() or sha


def _next_release_number(releases: list[dict[str, Any]]) -> int:
    """One more than the highest `fleet-vN` already cut.

    Numbered from the max tag, not the release count: Gitea caps each listing
    page (observed 50), and the `fleet-vN` series is only contiguous when every
    deploy cuts exactly one release in order. A count stops tracking the real
    sequence once the list is truncated or the series has a gap, and
    `fleet-v<count + 1>` then collides with a release that already exists —
    Gitea answers that with a 409 "Release is has no Tag", redlining the deploy
    (cornerstone/fleet#382). The max over the newest-first history is exact at
    any scale; tags that are not `fleet-vN` are ignored.
    """
    highest = 0
    for release in releases:
        match = re.fullmatch(r"fleet-v(\d+)", str(release.get("tag_name") or ""))
        if match:
            highest = max(highest, int(match.group(1)))
    return highest + 1


@click.command("update")
@click.option("--tag", default=None, help="Release tag to install (default: the newest release).")
@click.option("--repo", "repo_opt", default=None, envvar="FLEET_REPO", help="owner/repo of the deployed checkout.")
@click.option(
    "--timeout", "timeout_s", type=float, default=300.0, show_default=True, help="Max seconds to wait for the drain."
)
@click.option("--dry-run", is_flag=True, help="Show the steps without pausing or running anything.")
@click.pass_obj
def update_cmd(obj: Any, tag: str | None, repo_opt: str | None, timeout_s: float, dry_run: bool) -> None:
    """Install the newest release through the verified deployment supervisor.

    The same steps the deploy job runs, so an operator can pull a release
    forward without waiting for or re-triggering CI. The fleet is drained
    first (drain, stop, deploy, restart and smoke, preserving operator pauses) — it is never
    restarted under running attempts.
    """
    from fleet.gitea import GiteaError

    root = _require_checkout()
    current = read_last_good_sha(root)

    if dry_run:
        click.echo(to_ansi(" {d}update plan{/} (dry run — nothing was paused or run)"))
        if current:
            click.echo(to_ansi(f"   last verified {current[:7]} (last-good)"))
        click.echo(f"   target  {tag or '(newest release — pass --tag to pin)'}")
        if tag:
            for step in plan_update_steps(root, tag):
                click.echo("   $ " + " ".join(shlex.quote(part) for part in step))
        click.echo("   supervisor: stop/drain, checkout, sync, migrate, image build, start, verify; "
                   "rollback on failure")
        return

    repo = _require_repo(root, repo_opt)
    url, token = _require_credentials(root)
    client = obj.client()

    async def work() -> None:
        gitea = GiteaClient(url, token)
        try:
            await run_update(
                client=client,
                gitea=gitea,
                repo=repo,
                root=root,
                by=obj.by,
                tag=tag,
                timeout_s=timeout_s,
            )
        finally:
            await gitea.aclose()

    try:
        asyncio.run(work())
    except GiteaError as exc:
        raise click.ClickException(f"gitea: {exc}") from exc


@click.command("release-cut")
@click.argument("sha")
@click.option("--repo", "repo_opt", default=None, envvar="FLEET_REPO", help="owner/repo to cut the release on.")
def release_cut_cmd(sha: str, repo_opt: str | None) -> None:
    """Cut a Gitea release + tag for a deployed SHA.

    What the deploy job calls after a green smoke: the tag is `fleet-vN`, one
    more than the highest `fleet-vN` already cut, the body is the commit's
    subject, and the release is pinned to the deployed SHA. It reads the whole
    release history (past Gitea's page cap) so both the number and the
    idempotency check see every release. Idempotent — a release for the same
    SHA is a no-op, so a re-run of a green deploy never cuts a second tag. A
    rolled-back deploy must not cut one.
    """
    from fleet.gitea import GiteaError

    root = _require_checkout()
    repo = _require_repo(root, repo_opt)
    url, token = _require_credentials(root)

    async def work() -> tuple[dict[str, Any], dict[str, Any] | None]:
        gitea = GiteaClient(url, token)
        try:
            releases = await gitea.list_all_releases(repo)
            for existing in releases:
                if str(existing.get("target_commitish") or "") == sha:
                    return existing, None
            name = f"fleet-v{_next_release_number(releases)}"
            created = await gitea.create_release(repo, name, name, _commit_subject(root, sha), target_commitish=sha)
            return {}, created
        finally:
            await gitea.aclose()

    try:
        existing, created = asyncio.run(work())
    except GiteaError as exc:
        raise click.ClickException(f"gitea: {exc}") from exc
    if created is None:
        click.echo(to_ansi(f" {{d}}already cut{{/}} {existing.get('tag_name')} points at {sha[:7]}"))
        return
    click.echo(to_ansi(f" {{g}}cut {created.get('tag_name')}{{/}} → {sha[:7]}"))


__all__ = [
    "latest_release",
    "plan_update_steps",
    "release_cut_cmd",
    "run_update",
    "update_cmd",
    "update_hint",
]
