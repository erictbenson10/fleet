"""The one fence matcher (spec §4.5).

A *fence* is a path pattern a pod may never write to. Two call sites judge the
same list — the sentinel's own `git.commit` hook and the MCP tool server's
`check_fence` — so the matching rule lives here and both import it. They used
to carry a copy each, and the copies had already drifted (one case-sensitive,
one not).

Matching rule (gitignore-like, but **root-anchored**)
-----------------------------------------------------
A pattern that contains a `/` anywhere — including a trailing one — is anchored
at the repository root::

    fleet/                 fences  fleet/, fleet/x.py
                           NOT     src/fleet/sandbox.py
    onto/migrations/       fences  onto/migrations/029_x.sql
    .gitea/workflows/      fences  .gitea/workflows/ci.yml
                           NOT     vendor/.gitea/workflows/ci.yml

A pattern with no `/` at all is a basename glob and matches at **any** depth,
which is what a fence like `.env*` is for::

    .env*                  fences  .env, client/.env.local
    config*.yaml           fences  config.yaml, deploy/config.prod.yaml

To fence a *path* at any depth, say so explicitly with a `**/` prefix::

    **/node_modules/       fences  node_modules/x, client/node_modules/x

This is the fix for cornerstone/fleet#102: the unanchored reading made the
control-plane fence `fleet/` also match `src/fleet/**`, so a pod working the
fleet's own backlog was declined for editing the very code its issue was about.
The fence exists to protect the deployed control plane, not the sources.

A trailing `/` marks a directory: the directory itself and everything under it.
Matching is case-insensitive, because the pods run on APFS and NTFS as well as
ext4, where `.ENV` *is* `.env`; over-matching a case variant costs one refusal,
under-matching costs a leaked key.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from fnmatch import fnmatch

#: Prefix that opts a pattern out of root anchoring.
ANYWHERE_PREFIX = "**/"


def normalize_rel(path: str) -> str:
    """A repo-relative path in the form the matcher compares against."""
    rel = str(path).replace(os.sep, "/").replace("\\", "/").strip()
    while rel.startswith("./"):
        rel = rel[2:]
    return rel


def _parse(pattern: str) -> tuple[str, bool, bool] | None:
    """`(body, is_dir, anywhere)` for a fence pattern, or None if it says nothing.

    `body` is the pattern with its leading `/` or `**/` and its trailing `/`
    removed; `anywhere` is True when the pattern may match at any depth (either
    an explicit `**/` prefix, or a pattern with no `/` in it at all).
    """
    low = pattern.strip().casefold()
    if not low:
        return None
    anywhere = False
    if low.startswith("/"):
        # An explicit leading `/` only says out loud what a `/` anywhere in the
        # pattern already means here: anchored at the repo root.
        low = low.lstrip("/")
    elif low.startswith(ANYWHERE_PREFIX):
        low = low[len(ANYWHERE_PREFIX) :]
        anywhere = True
    elif "/" not in low:
        # No separator at all: a basename glob (`.env*`), which has no root to
        # be anchored to and so matches at any depth. Note the test is on the
        # *pattern*, trailing `/` included — `fleet/` has a separator and is
        # therefore anchored (#102), even though its body has none.
        anywhere = True
    if not low:
        return None
    is_dir = low.endswith("/")
    body = low.rstrip("/")
    if not body:
        return None
    return body, is_dir, anywhere


def _hits(rel: str, body: str, is_dir: bool) -> bool:
    """Whether `rel`, taken as anchored, is `body` or lives under it."""
    if rel == body or rel.startswith(f"{body}/"):
        return True
    if is_dir:
        return False
    # A glob body still matches the whole path (`deploy/*.sh`). fnmatch's `*`
    # crosses `/`, which over-matches rather than under-matches — the safe
    # direction for a guard.
    return fnmatch(rel, body)


def fence_hit(path: str, patterns: Sequence[str]) -> str | None:
    """The first fence pattern that catches `path`, or None.

    `path` is repo-relative and posix. See the module docstring for the rule;
    the short version is that `fleet/` is root-anchored and `.env*` is not.
    """
    rel = normalize_rel(path)
    if not rel:
        return None
    folded = rel.casefold()
    segments = folded.split("/")
    for raw in patterns:
        parsed = _parse(str(raw))
        if parsed is None:
            continue
        body, is_dir, anywhere = parsed
        views = ["/".join(segments[i:]) for i in range(len(segments))] if anywhere else [folded]
        if any(_hits(view, body, is_dir) for view in views):
            return str(raw).strip()
    return None


def is_fenced(rel_path: str, fences: Sequence[str]) -> bool:
    """Whether a repo-relative path is inside a fenced area (spec §4.5)."""
    return fence_hit(rel_path, fences) is not None


__all__ = ["ANYWHERE_PREFIX", "fence_hit", "is_fenced", "normalize_rel"]
