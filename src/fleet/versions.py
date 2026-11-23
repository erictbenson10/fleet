"""Where "what is actually running" comes from (cornerstone/fleet#138).

The durable mark of a deploy is the ``.last-good-sha`` file the deploy job
writes to the checkout after a green smoke. Everything that reports a version
or compares "am I behind?" reads that file — never ``git describe`` — because
an operator hot-patching the checkout is a normal thing to do, and the
reported version must stay honest about what the pipeline last verified.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

#: The file the deploy job writes, on the box, after a green smoke.
LAST_GOOD_SHA = ".last-good-sha"

#: Where the checkout lives, when the venv derivation does not apply (tests, CI).
CHECKOUT_ENV = "FLEET_CHECKOUT"

#: The Gitea token is never in the config file, only its variable name; the
#: deploy's `.env` carries the variable itself.
TOKEN_ENV = "GITEA_TOKEN"
URL_ENV = "GITEA_URL"
DEFAULT_URL = "https://git.example.internal"


def checkout_root() -> Path | None:
    """The deployed checkout: `$FLEET_CHECKOUT`, or the parent of the venv.

    `uv sync` at the repo root puts the venv at `<root>/.venv`, so
    `/opt/fleet/.venv/bin/fleet` sits two levels below the checkout. On a dev
    box that is not the case and this returns None — the caller must cope.
    """
    env = os.environ.get(CHECKOUT_ENV)
    if env:
        return Path(env)
    exe = Path(sys.executable)
    # Resolving the symlink would escape uv's .venv into its Python cache.
    exe = exe.absolute()
    if exe.parent.name == "bin" and exe.parent.parent.name == ".venv":
        return exe.parent.parent.parent
    return None


def read_last_good_sha(root: Path | str | None = None) -> str | None:
    """The sha the pipeline last verified, or None when the mark is absent."""
    base = Path(root) if root is not None else checkout_root()
    if base is None:
        return None
    try:
        sha = (base / LAST_GOOD_SHA).read_text().strip()
    except OSError:
        return None
    return sha or None


def repo_from_remote(root: Path | str | None = None) -> str | None:
    """`owner/repo` from the checkout's origin URL, or None when it cannot be read.

    Understands the two URL shapes git is actually cloned with:
    `https://host/owner/repo.git` and `git@host:owner/repo.git`.
    """
    base = Path(root) if root is not None else checkout_root()
    if base is None or not (base / ".git").exists():
        return None
    try:
        out = subprocess.run(
            ["git", "-C", str(base), "remote", "get-url", "origin"],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    url = out.stdout.strip()
    if not url:
        return None
    if "://" in url:
        tail = url.split("://", 1)[1]
        if "@" in tail:  # https://user@host/owner/repo.git
            tail = tail.split("@", 1)[1]
        path = tail.split("/", 1)[1] if "/" in tail else ""
    elif ":" in url:  # git@host:owner/repo.git
        path = url.rsplit(":", 1)[1]
    else:
        return None
    path = path.strip("/")
    if path.endswith(".git"):
        path = path[: -len(".git")]
    return path if "/" in path else None


def gitea_credentials(root: Path | str | None = None) -> tuple[str, str] | None:
    """`(url, token)` for talking to Gitea, or None when the box has no token.

    The environment first; the checkout's `.env` as a fallback, because the
    operator who runs `fleet update` at 2am has not sourced it.
    """
    token = os.environ.get(TOKEN_ENV)
    if not token:
        token = _env_file_value(root, TOKEN_ENV)
    if not token:
        return None
    url = os.environ.get(URL_ENV) or _env_file_value(root, URL_ENV) or DEFAULT_URL
    return url.rstrip("/"), token


def _env_file_value(root: Path | str | None, key: str) -> str | None:
    """The value of `key` in the checkout's `.env`, without sourcing the file.

    A deliberate non-shell parse: `.env` is ours (the bootstrap wrote it), but
    executing it would run whatever an operator typed in at 2am.
    """
    base = Path(root) if root is not None else checkout_root()
    if base is None:
        return None
    try:
        text = (base / ".env").read_text()
    except OSError:
        return None
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, value = line.partition("=")
        name = name.strip()
        if name.startswith("export "):
            name = name[len("export ") :].strip()
        if name != key:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        return value or None
    return None


def load_env_file(root: Path | str | None) -> list[str]:
    """`KEY=VALUE` lines from the checkout's `.env`, for child processes.

    Returns the raw pairs so the caller can merge them under its own
    environment without touching this process's.
    """
    base = Path(root) if root is not None else checkout_root()
    if base is None:
        return []
    try:
        text = (base / ".env").read_text()
    except OSError:
        return []
    pairs: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, value = line.partition("=")
        name = name.strip()
        if name.startswith("export "):
            name = name[len("export ") :].strip()
        if not name or not name.replace("_", "").isalnum():
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        pairs.append(f"{name}={value}")
    return pairs


__all__ = [
    "CHECKOUT_ENV",
    "DEFAULT_URL",
    "LAST_GOOD_SHA",
    "TOKEN_ENV",
    "URL_ENV",
    "checkout_root",
    "gitea_credentials",
    "load_env_file",
    "read_last_good_sha",
    "repo_from_remote",
]
