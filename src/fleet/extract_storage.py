"""Disposable document runtime, with pinned source and retained inputs/results.

Only the extraction scheduler calls ``shelve``, after checking state and leases
under the provisioning lock. Agent workspaces never enter this lifecycle.
The marker is written before removing reproducible files; a crash at any point
can resume at exactly the same commit without discarding the artifact directory.
"""

from __future__ import annotations

import asyncio
import json
import re
import shutil
import uuid
from pathlib import Path

MARKER = ".fleet-extract-source.json"
ARTIFACTS = ".fleet-artifacts"


def read_marker(path: Path) -> dict[str, str] | None:
    marker = path / MARKER
    if not marker.exists():
        return None
    data = json.loads(marker.read_text())
    if not isinstance(data, dict) or not re.fullmatch(r"[0-9a-f]{40,64}", data.get("sha", "")):
        raise ValueError(f"invalid extraction source marker in {path}")
    if not all(isinstance(data.get(k), str) and data[k] for k in ("origin", "branch", "base")):
        raise ValueError(f"incomplete extraction source marker in {path}")
    return data


def save_marker(path: Path, data: dict[str, str]) -> None:
    staged = path / (MARKER + ".tmp")
    staged.write_text(json.dumps(data) + "\n")
    staged.replace(path / MARKER)


def clear_runtime(path: Path) -> bool:
    """Keep every artifact, including cached source documents and model output."""
    removed = False
    for entry in path.iterdir():
        if entry.name in {MARKER, ARTIFACTS}:
            continue
        if entry.is_dir() and not entry.is_symlink():
            shutil.rmtree(entry)
        else:
            entry.unlink()
        removed = True
    return removed


async def shelve(path: Path) -> bool:
    from fleet.sentinel import git

    if not path.is_dir() or path.is_symlink():
        return False
    data = read_marker(path)
    if (path / ".git").exists():
        # An unexpected tracked edit or commit is evidence, not disposable data.
        sha = (await git("rev-parse", "HEAD", cwd=path)).strip()
        start = (await git("config", "--get", "fleet.start-sha", cwd=path)).strip()
        if sha != start or (await git("diff", "HEAD", "--", cwd=path)).strip():
            return False
        origin = (await git("remote", "get-url", "origin", cwd=path)).strip()
        branch = (await git("symbolic-ref", "--short", "HEAD", cwd=path)).strip()
        base = (await git("symbolic-ref", "--short", "refs/remotes/origin/HEAD", cwd=path)).strip()
        data = {"sha": sha, "origin": origin, "branch": branch, "base": base.removeprefix("origin/")}
        save_marker(path, data)
    if data is None:
        return False
    return await asyncio.to_thread(clear_runtime, path)


async def provision(path: Path, *, origin: str, branch: str, token: str | None) -> dict[str, str]:
    from fleet.sentinel import git

    path.mkdir(parents=True, exist_ok=True)
    data = read_marker(path)
    if data and (data["origin"] != origin or data["branch"] != branch):
        raise ValueError("preserved extraction source has a different origin or branch")
    staging = path.parent / f".provisioning-{path.name}-{uuid.uuid4().hex[:8]}"
    # file:// makes local regression fixtures obey --depth instead of hardlinking
    # the whole repository. Remote clones already use the wire protocol.
    source = Path(origin).resolve().as_uri() if Path(origin).is_dir() else origin
    try:
        if data:
            await git("init", str(staging), cwd=path.parent)
            await git("remote", "add", "origin", origin, cwd=staging)
            await git("fetch", "--depth", "1", "--no-tags", source, data["sha"], cwd=staging, token=token)
            await git("checkout", "-B", branch, "FETCH_HEAD", cwd=staging)
            await git("update-ref", f"refs/remotes/origin/{data['base']}", data["sha"], cwd=staging)
            await git("symbolic-ref", "refs/remotes/origin/HEAD", f"refs/remotes/origin/{data['base']}", cwd=staging)
        else:
            await git("clone", "--depth", "1", "--single-branch", "--no-tags", source, str(staging),
                      cwd=path.parent, token=token)
            base = (await git("symbolic-ref", "--short", "refs/remotes/origin/HEAD", cwd=staging)).strip()
            await git("checkout", "-B", branch, cwd=staging)
            await git("remote", "set-url", "origin", origin, cwd=staging)
            sha = (await git("rev-parse", "HEAD", cwd=staging)).strip()
            data = {"sha": sha, "origin": origin, "branch": branch, "base": base.removeprefix("origin/")}
        await git("config", "user.email", "user@example.com", cwd=staging)
        await git("config", "user.name", "fleet", cwd=staging)
        await git("config", "fleet.start-sha", data["sha"], cwd=staging)
        if (staging / ARTIFACTS).exists() or (staging / MARKER).exists():
            raise ValueError("source repository contains a reserved extraction storage path")
        save_marker(path, data)
        await asyncio.to_thread(clear_runtime, path)
        # Publish .git last. Interrupted copies have the marker but no .git and
        # are reconstructed on the next retry, with artifacts still in place.
        for entry in sorted(staging.iterdir(), key=lambda p: p.name == ".git"):
            entry.rename(path / entry.name)
        return data
    finally:
        await asyncio.to_thread(shutil.rmtree, staging, True)
