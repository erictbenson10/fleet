"""`git.*` tools (spec §6) — everything shells out to git in `FLEET_WORKDIR`.

The closes-strip (§4.6) lives here because it is a property of what we *write*,
not of what we push: strip once, at `git.commit`, where the message is still a
string we own. `git.push` then only has to verify — rewriting history at push
time (filter-branch, an interactive rebase) is fragile in a workspace an agent
is still holding, so a surviving `fixes #N` is a refusal, not a rewrite.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from fleet.mcp_tools.context import FenceError, ToolContext, ToolError, fence_hit
from fleet.model import EventKind

#: §4.6, imported rather than re-declared. This module and `sentinel.py` each
#: carried an independent copy of the pattern, and the sentinel's — the copy
#: guarding the push to the remote — was the weaker of the two: it missed
#: `Fixes: #12`, `closes owner/repo#12` and the `-ing` verbs, every one of which
#: Gitea honours. One pattern, one behaviour, one place to widen it.
from fleet.sentinel import CLOSES_RE, has_closes, strip_closes

#: Separators inside `git log --format=...` output.
_FIELD_SEP = "\x1f"
_RECORD_SEP = "\x1e"


#: `git status` in the only form this module reads it: one record per *file*
#: (`-uall`, so a fresh untracked directory is not collapsed to `secrets/` and
#: hidden from the fence), NUL-separated (`-z`, so no path is ever C-quoted).
_STATUS_ARGS = ("status", "--porcelain=v1", "-uall", "-z")


def _porcelain_paths(porcelain: str) -> list[str]:
    """Repo-relative paths touched by the working tree, from `git status --porcelain`.

    Reads the `-z` form (what `_STATUS_ARGS` asks for) and the newline form, so a
    caller that forgets `-z` still gets sane output. The two differ on renames:
    with `-z` a rename is *two* NUL-separated records — the new path, then the
    old one — while without it both sides share a single ` -> ` line.
    """
    records = porcelain.split("\0") if "\0" in porcelain else porcelain.splitlines()
    paths: list[str] = []
    want_rename_source = False
    for record in records:
        if not record.strip():
            continue
        if want_rename_source:  # the second half of a `-z` rename record
            paths.append(record)
            want_rename_source = False
            continue
        if record.startswith("##"):  # the `--branch` header, not a path
            continue
        if len(record) < 4:
            continue
        status, rest = record[:2], record[3:]
        if " -> " in rest:  # a rename in the newline form carries both sides
            old, new = rest.split(" -> ", 1)
            paths.extend([old.strip(), new.strip()])
            continue
        paths.append(rest)
        want_rename_source = "R" in status or "C" in status
    return [p for p in paths if p.strip()]


async def _staged_paths(ctx: ToolContext) -> list[str]:
    """Every path in the index that differs from HEAD.

    `--no-renames` on purpose: a rename out of a fenced directory is still a
    write to it, and rename detection would report only the destination.
    """
    result = await ctx.git("diff", "--cached", "--name-only", "--no-renames", "-z")
    if not result.ok:
        if await _ref_exists(ctx, "HEAD"):
            raise ToolError(f"git diff --cached failed: {result.text[:400]}")
        # A repo with no HEAD yet has nothing to diff against: the index *is* the change.
        result = await ctx.git("ls-files", "--cached", "-z")
        if not result.ok:
            raise ToolError(f"git ls-files --cached failed: {result.text[:400]}")
    return [p for p in result.out.split("\0") if p.strip()]


async def _ref_exists(ctx: ToolContext, ref: str) -> bool:
    return (await ctx.git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}")).ok


async def _blob_at(ctx: ToolContext, target: str) -> str | None:
    """The blob id behind a `git rev-parse` target, or None when there is none.

    `target` is a full `rev-parse` object spec: `HEAD:<path>`,
    `MERGE_HEAD:<path>`, `:0:<path>` for index stage 0. None is a value here,
    not an error — 'the ref does not have this path' is exactly what the fence
    exemption compares against (#257).
    """
    result = await ctx.git("rev-parse", "--verify", "--quiet", target)
    if not result.ok:
        return None
    return result.out.strip() or None


async def base_ref(ctx: ToolContext) -> str | None:
    """The ref `git.diff` and `tests.run --against base` compare against."""
    for candidate in (f"origin/{ctx.base}", ctx.base):
        if candidate.strip("/ ") and await _ref_exists(ctx, candidate):
            return candidate
    return None


async def merge_base(ctx: ToolContext) -> str | None:
    """The merge-base of the branch and its base branch, or None when unknown."""
    ref = await base_ref(ctx)
    if ref is None:
        return None
    result = await ctx.git("merge-base", ref, "HEAD")
    return result.out.strip() or None if result.ok else None


async def _unpushed_range(ctx: ToolContext) -> str | None:
    """`A..HEAD` covering commits the remote has not seen, or None for 'all of HEAD'."""
    # REVIEW: None means "no upstream ref resolved", and `unpushed_commits` then
    # scans *all* of HEAD. In a shallow or depth-50 clone whose imported history
    # happens to contain "fixes #NNN", every push is refused forever for a commit
    # this attempt never wrote and cannot amend. Left as-is: `git.push` now fails
    # closed on the same None, so narrowing it is a behaviour change of its own.
    branch = ctx.branch or (await ctx.git("rev-parse", "--abbrev-ref", "HEAD")).out.strip()
    for candidate in (f"origin/{branch}", f"origin/{ctx.base}", ctx.base):
        if candidate.strip("/ ") and await _ref_exists(ctx, candidate):
            return f"{candidate}..HEAD"
    return None


async def unpushed_commits(ctx: ToolContext, *, exclude: Sequence[str] = ()) -> list[dict[str, str]]:
    """`[{sha, message}]`, newest first, for the commits a push would publish.

    `exclude` names refs whose reachable commits are left out of the list. The
    closes scan uses it for the base branch (#257): after a `git merge master`
    the unpushed range contains master's *own* commits, which are already on the
    remote and whose messages are not the pod's to rewrite.
    """
    span = await _unpushed_range(ctx)
    args = ["log", f"--format=%H{_FIELD_SEP}%B{_RECORD_SEP}"]
    if span:
        args.append(span)
    for ref in exclude:
        args += ["--not", ref]
    result = await ctx.git(*args)
    if not result.ok:
        return []
    commits: list[dict[str, str]] = []
    for record in result.out.split(_RECORD_SEP):
        if _FIELD_SEP not in record:
            continue
        sha, message = record.split(_FIELD_SEP, 1)
        commits.append({"sha": sha.strip(), "message": message.strip()})
    return commits


async def _refuse_fenced_push(ctx: ToolContext) -> None:
    """Fence the commits a push would publish (§4.5), not just the ones we wrote.

    `git.commit` is not the only way a file reaches a commit: `tests.run` and
    `build.run` run arbitrary shell, and a shell can `git commit` on its own,
    which skips the tool fence entirely. The push is the last gate before the
    remote, so it re-checks every path in the unpushed range. When that range
    cannot be determined the push is refused rather than waved through: an
    unknown range is exactly the case where something could be hiding in it.

    One exemption, and the only one (#257): a fenced path whose blob at HEAD is
    byte-for-byte the blob the base branch already carries. Bringing a pushed
    branch up to date is a `git merge master`, and the merge commit's tree then
    contains master's *own* changes to fenced paths — without the exemption the
    branch is unpushable the moment master moves, and the PR sits conflicted
    and invisible. The exemption is keyed on the base branch, not on "came from
    a merge's other parent": the other parent is forgeable (a pod can commit to
    a side branch in raw shell and merge it back), but the base branch is not —
    the pod can only ever push `HEAD:<its branch>`, so it cannot author a blob
    on the remote's base branch. Fenced content the pod wrote, modified or
    deleted still differs from the base branch's blob and is still refused, as
    is content smuggled in over a side branch.
    """
    span = await _unpushed_range(ctx)
    if span is None:
        raise ToolError(
            "unpushed_range: cannot tell which commits this push would publish "
            f"(no origin/{ctx.branch or 'HEAD'} and no {ctx.base!r} ref); refusing to push unchecked"
        )
    diff = await ctx.git("diff", "--name-only", "--no-renames", "-z", span)
    if not diff.ok:
        raise ToolError(f"git diff {span} failed: {diff.text[:400]}")
    base = await base_ref(ctx)
    offenders: list[str] = []
    exempted: list[str] = []
    pattern = ""
    for path in (p for p in diff.out.split("\0") if p.strip()):
        hit = fence_hit(path, ctx.fences)
        if hit is None:
            continue
        if base is not None and await _blob_at(ctx, f"HEAD:{path}") == await _blob_at(ctx, f"{base}:{path}"):
            exempted.append(path)
            continue
        offenders.append(path)
        pattern = pattern or hit
    if exempted:
        ctx.note(fence_exempt=exempted[:20])
    if offenders:
        ctx.note(fence_paths=offenders[:20], range=span)
        raise FenceError(", ".join(offenders[:20]), pattern)


# ----------------------------------------------------------------------- tools


async def git_status(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    result = await ctx.git(*_STATUS_ARGS, "--branch")
    if not result.ok:
        raise ToolError(f"git status failed: {result.text[:400]}")
    records = [r for r in result.out.split("\0") if r.strip()]
    files = _porcelain_paths(result.out)
    return {"ok": True, "status": "\n".join(records), "files": files, "clean": not files}


async def git_diff(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    paths: Sequence[str] = args.get("paths") or []
    against = await merge_base(ctx)
    cmd = ["diff"] + ([against] if against else [])
    if paths:
        cmd += ["--", *[str(p) for p in paths]]
    result = await ctx.git(*cmd)
    if not result.ok:
        raise ToolError(f"git diff failed: {result.text[:400]}")
    return {"ok": True, "base": against or "working-tree", "diff": result.out, "empty": not result.out.strip()}


async def git_commit(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    message = str(args.get("message") or "").strip()
    if not message:
        raise ToolError("git.commit needs a message")
    paths = [str(p) for p in (args.get("paths") or [])]
    # A pathspec that leaves the workspace cannot be fence-checked at all, so it
    # never reaches `git add`.
    ctx.check_escape(paths)

    # A merge in progress is a commit even when the worktree reads clean: the
    # commit *is* the merge, and the staged set is the merge result, not a
    # worktree diff (#257 — the conflicted route of updating a pushed branch).
    merging = await _ref_exists(ctx, "MERGE_HEAD")

    status = await ctx.git(*_STATUS_ARGS)
    if not status.ok:
        raise ToolError(f"git status failed: {status.text[:400]}")
    if not paths and not _porcelain_paths(status.out) and not merging:
        raise ToolError("nothing to commit: the working tree is clean")

    # Stage first, then fence what git *actually staged*. The pathspec is not the
    # write: `git add -- client` stages `client/.env.local`, and `.` or `src`
    # sweep up whatever happens to be sitting there — none of which a fence check
    # on the pathspec itself would ever see. On a trip the index is reset (the
    # working tree is untouched) so the next commit does not inherit a poisoned
    # index full of files this attempt was refused.
    add = ["add", "--", *paths] if paths else ["add", "-A"]
    await ctx.git_ok(*add)
    touched = await _staged_paths(ctx)
    if not touched and not merging:
        raise ToolError("nothing to commit: nothing is staged")
    offenders: list[str] = []
    exempted: list[str] = []
    for path in touched:
        hit = fence_hit(path, ctx.fences)
        if hit is None:
            continue
        # Completing a merge stages the *whole merge result*, including fenced
        # content the other parent brought in. That content is a write when the
        # pod resolves to its own bytes and not a write when it is
        # byte-for-byte what MERGE_HEAD carries — the exemption, at this gate,
        # is "came from what is being merged in". The push gate re-checks
        # against the base branch, which the pod cannot author (#257).
        if merging and await _blob_at(ctx, f":0:{path}") == await _blob_at(ctx, f"MERGE_HEAD:{path}"):
            exempted.append(path)
            continue
        offenders.append(path)
    if exempted:
        ctx.note(fence_exempt=exempted[:20])
    if offenders:
        try:
            ctx.check_fence(offenders)
        except FenceError:
            await ctx.git("reset")
            raise

    stripped = strip_closes(message)
    msg_file = ctx.artifact_path("commit-message.txt")
    msg_file.write_text(stripped + "\n", encoding="utf-8")
    commit = await ctx.git("commit", "-F", str(msg_file))
    if not commit.ok:
        raise ToolError(f"git commit failed: {commit.text[:400]}")
    sha = (await ctx.git("rev-parse", "HEAD")).out.strip()
    ctx.note(sha=sha, closes_stripped=stripped != message, paths=touched)
    return {"ok": True, "sha": sha, "message": stripped, "closes_stripped": stripped != message, "paths": touched}


async def git_push(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    branch = ctx.branch or (await ctx.git("rev-parse", "--abbrev-ref", "HEAD")).out.strip()
    if not branch or branch == "HEAD":
        raise ToolError("git.push needs a branch (set FLEET_BRANCH)")
    # Closes keywords in commits the base branch already carries are not the
    # pod's to rewrite (#257); keywords in commits the pod wrote still are.
    # With no base ref the scan stays all-inclusive, i.e. fail closed.
    base = await base_ref(ctx)
    offenders = [
        c for c in await unpushed_commits(ctx, exclude=[base] if base else ()) if has_closes(c["message"])
    ]
    if offenders:
        listed = ", ".join(f"{c['sha'][:8]} {c['message'].splitlines()[0][:60]}" for c in offenders)
        raise ToolError(
            "closes_keyword: unpushed commits still close an issue; amend them to 'refs #N' first — " + listed
        )
    await _refuse_fenced_push(ctx)
    push = await ctx.git("push", "-u", "origin", f"HEAD:{branch}", timeout_s=300, authenticated=True)
    if not push.ok:
        raise ToolError(f"git push failed: {push.text[:400]}")
    sha = (await ctx.git("rev-parse", "HEAD")).out.strip()
    await ctx.store.add_event(
        ctx.attempt_id, EventKind.PUSH, {"attempt": ctx.attempt_id, "branch": branch, "sha": sha, "remote": "origin"}
    )
    ctx.note(sha=sha, branch=branch)
    return {"ok": True, "branch": branch, "sha": sha}


HANDLERS = {
    "git.status": git_status,
    "git.diff": git_diff,
    "git.commit": git_commit,
    "git.push": git_push,
}

__all__ = [
    "CLOSES_RE",
    "HANDLERS",
    "base_ref",
    "has_closes",
    "merge_base",
    "strip_closes",
    "unpushed_commits",
]
