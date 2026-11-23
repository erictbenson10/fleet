"""Strict evidence provenance for reuse between attempts on the same inputs."""

from __future__ import annotations

import hashlib
import logging
import os
import platform
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

_log = logging.getLogger(__name__)

#: The pod workspace is owned by the sandbox user while fleetd runs as root;
#: without this trustmark git answers "dubious ownership" and every sha comes
#: back blank (cornerstone/fleet#243). Same seam as the sentinel's governed git
#: (`fleet.sentinel.SAFE_DIRECTORY_ARGS`, #64/#115).
_SAFE_DIRECTORY = ("-c", "safe.directory=*")


def provenance(
    path: Path, base: str, container: str = "", docker: str = "docker", image_tag: str = ""
) -> dict[str, Any]:
    """Fail closed outside a clean git tree; record hashes, never environment secrets.

    A record that cannot establish a clean tree is `clean: false`, never `true`
    with blank shas — a blank binding can never match the PR head, so recording
    it as clean withholds the merge while looking like a pass (cornerstone/fleet#243).

    `image_tag` is the *configured* sandbox image (`sandbox.image_tag()`). Given
    one, the environment digest is derived from configuration alone and no
    longer from `docker inspect <container>` — which answers a different id (or
    nothing) once the container is stopped, so the tool side and the verifier
    side of the same attempt never agreed (cornerstone/fleet#258). The digest is
    audit metadata either way: nothing rejects on it.
    """
    path = Path(path)

    git_errors: list[str] = []

    def git(*args: str) -> tuple[str, bool]:
        """`(stdout, ok)` — `ok` is False on any non-zero exit or spawn error."""
        try:
            result = subprocess.run(
                ["git", *_SAFE_DIRECTORY, *args], cwd=path, capture_output=True, text=True, timeout=10
            )
        except (OSError, subprocess.SubprocessError) as exc:
            git_errors.append(f"git {args[0]}: {exc}")
            return "", False
        if result.returncode != 0:
            git_errors.append(f"git {args[0]}: {result.stderr.strip()}")
            return "", False
        return result.stdout.strip(), True

    image = image_tag or "host"
    if not image_tag and container:
        try:
            inspected = subprocess.run(
                [docker, "inspect", "--format", "{{.Image}}", container], capture_output=True, text=True, timeout=10
            )
            image = inspected.stdout.strip() if inspected.returncode == 0 else ""
        except (OSError, subprocess.SubprocessError):
            image = ""

    def working_tree() -> str:
        # Read tested files, including unstaged regression tests, without
        # modifying the real index or staging the worker's work.
        try:
            with tempfile.TemporaryDirectory(prefix="fleet-evidence-") as scratch:
                env = {**os.environ, "GIT_INDEX_FILE": str(Path(scratch) / "index")}
                has_context, _ = git("ls-files", "CONTEXT.md")
                ignored_context, _ = git("ls-files", "--others", "--ignored", "--exclude-standard", "--", "CONTEXT.md")
                paths = (".",) if has_context or ignored_context else (".", ":(exclude)CONTEXT.md")
                for args in (("read-tree", "HEAD"), ("add", "-A", "--", *paths), ("write-tree",)):
                    result = subprocess.run(
                        ["git", *_SAFE_DIRECTORY, *args], cwd=path, env=env, capture_output=True, text=True, timeout=30
                    )
                    if result.returncode:
                        git_errors.append(f"git {args[0]}: {result.stderr.strip()}")
                        return ""
                return result.stdout.strip()
        except (OSError, subprocess.SubprocessError) as exc:
            git_errors.append(f"working_tree: {exc}")
            return ""

    head, _ = git("rev-parse", "HEAD")
    base_sha, _ = git("rev-parse", f"origin/{base}")
    if not base_sha:
        base_sha, _ = git("rev-parse", base)
    status_out, status_ok = git("status", "--porcelain", "--untracked-files=no")
    tree = working_tree()
    dirty = bool(status_out)
    # With a configured tag the digest is reproducible from configuration; the
    # per-process env vars are left out of it deliberately, because fleetd and
    # the tool server do not share them and the digest is meant to be the same
    # string on both sides of one attempt (#258).
    parts = [platform.platform(), image, sys.version, sys.executable]
    if not image_tag:
        parts += [os.environ.get("FLEET_SANDBOX_IMAGE", ""), os.environ.get("VIRTUAL_ENV", "")]
    identity = "\n".join(parts)
    # A blank sha must never be clean: require the tree to be known (`head`,
    # `tree`) and `status` to have actually run, on top of the old `not dirty`
    # and `image` checks. `base_sha` may be legitimately blank, so it is not
    # required for clean.
    clean = bool(head) and bool(tree) and status_ok and not dirty and bool(image)
    if git_errors:
        _log.warning("evidence provenance fails closed at %s: %s", path, "; ".join(git_errors)[:500])
    return {
        "head_sha": head,
        "base_sha": base_sha,
        "tree_sha": tree,
        "environment": hashlib.sha256(identity.encode()).hexdigest(),
        "clean": clean,
    }


def reusable(payload: dict[str, Any], current: dict[str, Any]) -> bool:
    """No legacy unbound evidence and no missing artifact may satisfy a later gate."""
    previous = payload.get("provenance") or {}
    artifact = payload.get("artifact_path")
    return bool(
        payload.get("ok")
        and payload.get("cmd")
        and artifact
        and Path(artifact).is_file()
        and previous.get("clean")
        and current.get("clean")
        # `environment` is deliberately not compared: see `same_inputs` (#258).
        and all(
            previous.get(key) and previous.get(key) == current.get(key) for key in ("head_sha", "base_sha", "tree_sha")
        )
    )


async def latest_prior(store: Any, attempt: Any) -> dict[str, Any]:
    """The latest record per evidence type, including failures which revoke success."""
    from fleet.model import EventKind

    events = []
    for prior in await store.list_attempts(run_id=attempt.run_id):
        if prior.n < attempt.n:
            events.extend(await store.list_events(attempt_id=prior.id, kind=EventKind.EVIDENCE, limit=500))
    latest = {}
    for event in sorted(events, key=lambda e: e.id, reverse=True):
        # An environmental failure ran nothing about the tree: it neither
        # establishes nor revokes the kind (see `environmental_failure`).
        if is_infra_record(event.payload):
            continue
        latest.setdefault(str(event.payload.get("type")), event)
    return latest


def same_inputs(previous: dict[str, Any], current: dict[str, Any]) -> bool:
    """Commit metadata may change; the tested files and the base may not.

    `environment` is **not** part of this comparison (cornerstone/fleet#258). It
    used to be, and it is the one field the two sides of an attempt cannot agree
    on: the tools stamp a record while the pod runs, the verifier recomputes at
    attempt end — a second after `sandbox stop` — so the container-derived half
    of the digest is a different id, or blank. Measured on CT 100 the same
    host process produced three different digests for one workspace depending
    only on which container name it was handed, and every bound, `ok`, clean
    record on run 14a0 attempt 2 was discarded as "missing evidence". What the
    gate actually needs is that the tested files (`tree_sha`) over the same base
    (`base_sha`) are what the branch carries; the digest stays on the record for
    audit, and `verify_gates` logs a difference instead of rejecting it.
    """
    return all(previous.get(key) and previous.get(key) == current.get(key) for key in ("base_sha", "tree_sha"))


#: What `Reconcile.verify_gates` says when the gates are unmet only because a
#: required evidence kind is not bound to the current head.
MISSING_EVIDENCE_PREFIX = "missing evidence: "


def evidence_gaps(why: str) -> list[str]:
    """The evidence kinds named by a `verify_gates` failure, or `[]`.

    Missing and unbound evidence both have gaps a later stage can act on;
    "no commits on the branch" and a missing acceptance plan are not gaps a
    reviewer can close, so they answer `[]` and keep today's behaviour.
    """
    if not why:
        return []
    kinds: list[str] = []
    for section in why.split("; "):
        prefix = next((p for p in (MISSING_EVIDENCE_PREFIX, "evidence unbound: ") if section.startswith(p)), None)
        if prefix is None:
            return []
        kinds.extend(kind.strip() for kind in section[len(prefix) :].split(",") if kind.strip())
    return list(dict.fromkeys(kinds))


# ------------------------------------------------ environmental failures (#fleet)

#: The key a `build.run` / `tests.run` evidence record carries when the command
#: never produced a result about the tree: its working directory or toolchain
#: was missing. Such a record neither establishes nor revokes a kind.
INFRA_ERROR_KEY = "infra_error"

_CD_MISSING_RE = re.compile(r"\bcd: ([^:\n]+): No such file or directory|can't cd to ([^\s\n]+)")
_SHELL_NOT_FOUND_RE = re.compile(
    r"^(?:\S*sh: (?:line )?\d+: [^:\n]+: (?:command )?not found|[^\s:]+: command not found)$", re.M
)
#: Only the tail of a stored log is read: the environment fails before the
#: command's own output, and a 100 MB build log must not be slurped.
_LOG_TAIL_BYTES = 65536


def environmental_failure(cmd: str, code: int | None, text: str) -> str | None:
    """Why this command's failure is the environment's, not the tree's, or `None`.

    A command that could not start (126/127: missing binary, e.g. `next: not
    found` because `npm ci` never ran in that checkout), or whose `cd` target
    did not exist (the recorded worktree was garbage-collected before the
    record: `cd: /var/lib/fleet/work/cb8a.1: No such file or directory`), ran
    nothing about the change. Recording it as a failed build log made the
    reviewer read an infrastructure gap as a red build.

    Deliberately narrow: shell-formatted "not found" lines and `cd` failures
    only. A test that fails with its own "not found" message stays a result.
    """
    if code == 0:
        return None
    if code in (126, 127):
        return f"the command could not execute (exit {code}): {cmd[:200]}"
    match = _CD_MISSING_RE.search(text or "")
    if match:
        return f"working directory missing: {(match.group(1) or match.group(2) or '').strip()[:200]}"
    match = _SHELL_NOT_FOUND_RE.search(text or "")
    if match:
        return f"toolchain missing: {match.group(0).strip()[:200]}"
    return None


def is_infra_record(payload: dict[str, Any]) -> bool:
    """A failed evidence record that says nothing about the tree (see `environmental_failure`).

    Records written before the classifier existed carry no flag; their stored
    log is read instead, so a legacy `cd: <gone worktree>` build log stops
    revoking an earlier success after an upgrade. A passing record is never
    infra, and an unreadable log is not assumed to be one.
    """
    if payload.get("ok"):
        return False
    if payload.get(INFRA_ERROR_KEY):
        return True
    artifact = payload.get("artifact_path")
    if not artifact or payload.get("type") not in CARRYABLE_KINDS:
        return False
    try:
        with open(artifact, "rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - _LOG_TAIL_BYTES))
            text = handle.read().decode("utf-8", "replace")
    except OSError:
        return False
    return environmental_failure(str(payload.get("cmd") or ""), None, text) is not None


def localize_command(cmd: str, workdir: str | Path, attempt_id: str) -> str:
    """Rewrite absolute paths into the attempt's own worktree as repo-relative ones.

    A pod often records `cd /var/lib/fleet/work/3c32.1/client && npm run build`.
    Replayed in a separate checkout after that worktree was swept, the `cd`
    fails before the build starts. The replay runs from the checkout root, so
    `<workdir>/<attempt>[.suffix]/x` becomes `./x`. Nothing else is touched.
    """
    root = re.escape(str(workdir).rstrip("/")) + "/" + re.escape(attempt_id) + r"(?:\.[A-Za-z0-9_-]+)?"
    cmd = re.sub(root + r"/", "./", cmd)
    return re.sub(root + r"(?=$|[\s;&|)'\"])", ".", cmd)


# ------------------------------------------ carry-over across base-only merges

#: Evidence kinds whose binding may be carried across a base-only merge. A
#: screenshot is deliberately absent: a base change to any shared component
#: can change what a page renders.
CARRYABLE_KINDS = ("tests-red-green", "build-log")

#: Files that change how *everything* under their directory installs, builds or
#: collects tests. A base change to one on the path to a protected file blocks
#: carry-over even though the file itself is not "in scope".
_BUILD_INPUT_RE = re.compile(
    r"(^|/)(package(-lock)?\.json|pnpm-lock\.yaml|yarn\.lock|pyproject\.toml|uv\.lock|poetry\.lock|"
    r"requirements[^/]*\.txt|setup\.(py|cfg)|conftest\.py|pytest\.ini|tox\.ini|tsconfig[^/]*\.json|"
    r"(vite|vitest|jest|next|babel|playwright|webpack)\.config\.[^/]+|\.nvmrc|\.python-version|"
    r"Makefile|Dockerfile|\.npmrc)$"
)


def _path_tokens(texts: list[str], exists: Any, workdir: str | Path | None) -> set[str]:
    """Repo-relative paths named in commands / scope lines that exist at the head."""
    found: set[str] = set()
    prefix = re.compile(re.escape(str(workdir).rstrip("/")) + r"/[^/\s]+/") if workdir else None
    for text in texts:
        try:
            tokens = shlex.split(text)
        except ValueError:
            tokens = text.split()
        for raw in tokens:
            for token in re.split(r"[;&|()]+", raw):
                token = token.strip("`'\",:")
                if not token or token.startswith("-") or "=" in token or any(c in token for c in "*?[]{}$"):
                    continue
                token = token.split("::", 1)[0]
                if prefix is not None:
                    token = prefix.sub("", token)
                if token.startswith("/"):
                    continue
                while token.startswith("./"):
                    token = token[2:]
                token = token.rstrip("/")
                if token and token not in {".", ".."} and exists(token):
                    found.add(token)
    return found


def _under(path: str, protected: str) -> bool:
    return path == protected or path.startswith(protected + "/")


def base_only_carry(
    path: Path | str,
    prior_head: str,
    current_head: str,
    base: str,
    *,
    scope: list[str] | tuple[str, ...] = (),
    cmd: str = "",
    workdir: str | Path | None = None,
) -> tuple[bool, str]:
    """May evidence recorded at `prior_head` stand for `current_head`? `(ok, why)`.

    Yes only when every commit between the two is a merge of the base branch
    that leaves the PR's own change set byte-for-byte identical, and the base
    changes it brought in touch none of the files that could change the
    recorded result:

    1. `prior_head` is an ancestor of `current_head`, and every non-merge
       commit reachable from `current_head` but not `prior_head` is already on
       the base — no PR commit follows the evidence;
    2. `git diff merge-base(prior)..prior` and `git diff merge-base(current)..current`
       are identical bytes (full blob ids, no rename detection) — the same
       patch, so a conflicted or re-resolved merge that altered it fails here;
    3. the base's own changes between the two merge bases touch no file the
       PR changes, no path in the acceptance plan's scope or the recorded
       command, and no install/build/test-collection input (`_BUILD_INPUT_RE`)
       in a directory on the way to one of those. A command naming no path
       tests the whole repository, so then any base change blocks.

    Every git failure, a shallow history, or anything unexpected answers
    `False`: evidence stays unbound and replay or a re-run decides.
    """
    if not prior_head or not current_head or prior_head == current_head:
        return False, "no distinct heads to compare"

    def git(*args: str) -> tuple[bool, str]:
        try:
            done = subprocess.run(
                ["git", *_SAFE_DIRECTORY, *args], cwd=path, capture_output=True, text=True, timeout=60
            )
        except (OSError, subprocess.SubprocessError):
            return False, ""
        return done.returncode == 0, done.stdout

    ok, _ = git("cat-file", "-e", f"{prior_head}^{{commit}}")
    if not ok:
        return False, f"{prior_head[:12]} is not in this checkout"
    ok, _ = git("merge-base", "--is-ancestor", prior_head, current_head)
    if not ok:
        return False, f"{prior_head[:12]} is not an ancestor of {current_head[:12]}"
    base_ref = ""
    for ref in (f"origin/{base}", base):
        ok, out = git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}")
        if ok and out.strip():
            base_ref = out.strip()
            break
    if not base_ref:
        return False, f"base {base!r} is not resolvable"
    ok_prior, mb_prior = git("merge-base", prior_head, base_ref)
    ok_current, mb_current = git("merge-base", current_head, base_ref)
    mb_prior, mb_current = mb_prior.strip(), mb_current.strip()
    if not (ok_prior and ok_current and mb_prior and mb_current):
        return False, "no merge base with the base branch"
    ok, _ = git("merge-base", "--is-ancestor", mb_prior, mb_current)
    if not ok:
        return False, "the base did not move forward between the two heads"
    ok, authored = git("rev-list", "--no-merges", current_head, f"^{prior_head}", f"^{mb_current}")
    if not ok or authored.strip():
        return False, "a non-base commit follows the evidence"
    diff_args = ("diff", "--no-color", "--no-ext-diff", "--no-renames", "--full-index", "--binary")
    ok_a, before = git(*diff_args, mb_prior, prior_head)
    ok_b, after = git(*diff_args, mb_current, current_head)
    if not (ok_a and ok_b) or before != after:
        return False, "the PR's own patch differs after the base merge"
    ok, changed = git("diff", "--name-only", "--no-renames", mb_prior, prior_head)
    ok2, base_changed = git("diff", "--name-only", "--no-renames", mb_prior, mb_current)
    if not (ok and ok2):
        return False, "cannot enumerate changed files"
    pr_files = {line for line in changed.splitlines() if line}
    base_files = {line for line in base_changed.splitlines() if line}
    if not base_files:
        return True, f"identical patch over the same base tree ({mb_prior[:12]} → {mb_current[:12]})"

    def exists(rel: str) -> bool:
        return git("cat-file", "-e", f"{current_head}:{rel}")[0]

    cmd_paths = _path_tokens([cmd], exists, workdir) if cmd else set()
    if not cmd_paths:
        return False, "the recorded command names no path, so every base change can affect it"
    protected = pr_files | cmd_paths | _path_tokens(list(scope), exists, workdir)
    hit = sorted(f for f in base_files if any(_under(f, p) for p in protected))
    if hit:
        return False, f"the base merge changed {hit[0]}, which the evidence depends on"
    dirs = {""} | {p.rsplit("/", 1)[0] if "/" in p else "" for p in protected} | protected
    for f in sorted(base_files):
        if not _BUILD_INPUT_RE.search(f):
            continue
        parent = f.rsplit("/", 1)[0] if "/" in f else ""
        if any(parent == "" or _under(d, parent) for d in dirs):
            return False, f"the base merge changed build input {f}"
    return True, (
        f"base-only merge {mb_prior[:12]} → {mb_current[:12]}: identical PR patch, "
        f"{len(base_files)} base file(s) outside the evidence's paths"
    )
