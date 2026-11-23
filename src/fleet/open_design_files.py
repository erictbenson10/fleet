"""Streamed regular-file archives and legacy JSON snapshots for studio transport."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import io
import json
import os
import re
import shutil
import stat
import tarfile
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any

MAX_BYTES = 24 * 1024 * 1024
MAX_FILES = 2000
EXCLUDED = {".git", "node_modules", ".next", ".env", ".fleet-artifacts"}
ARCHIVE_TYPE = "application/x-tar"
CHUNK_BYTES = 1024 * 1024


def excluded(name: str) -> bool:
    return name in EXCLUDED or name.startswith(".env.")


def crash_dump(name: str) -> bool:
    return bool(re.fullmatch(r"core(?:\.\d+)?", name))


def member(name: str) -> PurePosixPath:
    path = PurePosixPath(name)
    if (
        not name
        or path.is_absolute()
        or "\\" in name
        or "\x00" in name
        or crash_dump(path.name)
        or any(p in {"", ".", ".."} or excluded(p) for p in name.split("/"))
    ):
        raise ValueError("invalid project member")
    return path


def decode_files(files: Any) -> dict[str, bytes]:
    if not isinstance(files, list) or len(files) > MAX_FILES:
        raise ValueError("project must contain at most 2000 regular files")
    result: dict[str, bytes] = {}
    total = 0
    for item in files:
        if not isinstance(item, dict) or not isinstance(item.get("path"), str):
            raise ValueError("invalid project file")
        name = str(member(item["path"]))
        if name in result or not isinstance(item.get("data"), str):
            raise ValueError("duplicate or invalid project file")
        data = base64.b64decode(item["data"], validate=True)
        total += len(data)
        if total > MAX_BYTES:
            raise ValueError("project exceeds 24 MiB")
        result[name] = data
    for name in result:
        if any(str(parent) in result for parent in PurePosixPath(name).parents):
            raise ValueError("project contains a file/directory collision")
    return result


def snapshot(root: Path) -> list[dict[str, str]]:
    root = root.resolve(strict=True)
    files: list[dict[str, str]] = []
    total = 0
    for directory, dirs, names, directory_fd in os.fwalk(root, follow_symlinks=False):
        dirs[:] = sorted(d for d in dirs if not excluded(d) and not Path(directory, d).is_symlink())
        for name in sorted(names):
            path = Path(directory, name)
            if path.is_symlink() or not path.is_file() or excluded(name) or crash_dump(name):
                continue
            relative = str(path.relative_to(root))
            member(relative)
            # Read no more than the remaining budget, even when the agent made a huge file.
            # The directory fd and O_NOFOLLOW prevent an agent's background process
            # from swapping a checked file/directory for a host-file symlink.
            try:
                fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
            except (FileNotFoundError, OSError):
                raise ValueError("project changed during snapshot") from None
            with os.fdopen(fd, "rb") as handle:
                if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                    raise ValueError("project contains a non-regular file")
                data = handle.read(MAX_BYTES - total + 1)
            total += len(data)
            if total > MAX_BYTES or len(files) >= MAX_FILES:
                raise ValueError("project exceeds the transport limit")
            files.append({"path": relative, "data": base64.b64encode(data).decode("ascii")})
    return files


def digest(data: bytes | None) -> str | None:
    return hashlib.sha256(data).hexdigest() if data is not None else None


def apply_files(root: Path, before: list[dict[str, str]], after: list[dict[str, str]]) -> None:
    """Apply only changed files, rejecting concurrent edits before writing anything."""
    original, result = decode_files(before), decode_files(after)
    root = root.resolve(strict=True)
    changes = [name for name in original.keys() | result.keys() if original.get(name) != result.get(name)]
    for name in changes:
        path = root / member(name)
        if not path.resolve().is_relative_to(root) or any(p.is_symlink() for p in [path, *path.parents]):
            raise ValueError(f"refusing symlink destination: {name}")
        current = path.read_bytes() if path.is_file() else None
        if digest(current) != digest(original.get(name)):
            raise ValueError(f"project changed while Fleet was running: {name}")
    for name in sorted(changes, key=lambda n: (-len(PurePosixPath(n).parts), n)):
        path = root / name
        if name not in result:
            path.unlink(missing_ok=True)
    for name in sorted(changes):
        if name in result:
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(result[name])


def regular_files(root: Path):
    """Open regular members through directory fds, without following symlinks."""
    root = root.resolve(strict=True)
    for directory, dirs, names, directory_fd in os.fwalk(root, follow_symlinks=False):
        dirs[:] = sorted(d for d in dirs if not excluded(d) and not Path(directory, d).is_symlink())
        for name in sorted(names):
            if excluded(name) or crash_dump(name):
                continue
            path = Path(directory, name)
            if path.is_symlink():
                continue
            relative = str(member(str(path.relative_to(root))))
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
            with os.fdopen(fd, "rb") as handle:
                if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                    raise ValueError("project contains a non-regular file")
                yield relative, handle


class _HashReader:
    def __init__(self, handle):
        self.handle = handle
        self.sha = hashlib.sha256()

    def read(self, size):
        data = self.handle.read(size)
        self.sha.update(data)
        return data


def file_hash(handle) -> str:
    sha = hashlib.sha256()
    while chunk := handle.read(CHUNK_BYTES):
        sha.update(chunk)
    return sha.hexdigest()


def manifest(root: Path) -> dict[str, str]:
    """Content fingerprints only; large assets never live in a Python dict."""
    return {name: file_hash(handle) for name, handle in regular_files(root)}


def write_archive(root: Path, target: Path, metadata: dict | None = None) -> dict[str, str]:
    """Stream a project to disk, atomically, with no aggregate project-size cap."""
    target.parent.mkdir(parents=True, exist_ok=True)
    hashes = {}
    with tempfile.NamedTemporaryFile(dir=target.parent, prefix=".project-", delete=False) as output:
        temporary = Path(output.name)
        try:
            with tarfile.open(fileobj=output, mode="w|") as archive:
                data = json.dumps(metadata or {}).encode()
                info = tarfile.TarInfo("request.json")
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
                for name, handle in regular_files(root):
                    info = tarfile.TarInfo("project/" + name)
                    info.size = os.fstat(handle.fileno()).st_size
                    info.mode = 0o644
                    reader = _HashReader(handle)
                    archive.addfile(info, reader)
                    hashes[name] = reader.sha.hexdigest()
                # A tar reader accepts EOF between entries. An explicit final
                # marker prevents an interrupted transfer from looking complete.
                data = json.dumps({"files": len(hashes)}).encode()
                info = tarfile.TarInfo("complete.json")
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
            output.flush()
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    return hashes


def unpack_archive(source: Path, target: Path) -> dict:
    """Unpack into a private empty staging directory, rejecting links and paths."""
    target.mkdir(parents=True, exist_ok=True)
    if any(target.iterdir()):
        raise ValueError("archive staging directory must be empty")
    seen = set()
    metadata = None
    complete = False
    files = 0
    with tarfile.open(source, mode="r|*") as archive:
        for info in archive:
            if complete or not info.isfile() or info.name in seen:
                raise ValueError("archive contains a duplicate or non-regular member")
            seen.add(info.name)
            handle = archive.extractfile(info)
            assert handle is not None
            with handle:
                if info.name == "complete.json":
                    if info.size > 256 or json.loads(handle.read()) != {"files": files}:
                        raise ValueError("invalid archive completion marker")
                    complete = True
                    continue
                if info.name == "request.json":
                    if info.size > 4 * CHUNK_BYTES:
                        raise ValueError("archive request metadata exceeds 4 MiB")
                    metadata = json.loads(handle.read())
                    if not isinstance(metadata, dict):
                        raise ValueError("invalid archive metadata")
                    continue
                if not info.name.startswith("project/"):
                    raise ValueError("invalid archive member")
                relative = member(info.name.removeprefix("project/"))
                path = target / relative
                try:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    with path.open("xb") as output:
                        shutil.copyfileobj(handle, output, CHUNK_BYTES)
                    files += 1
                except (FileExistsError, NotADirectoryError, IsADirectoryError):
                    raise ValueError("archive contains a file/directory collision") from None
    if metadata is None or not complete:
        raise ValueError("incomplete project archive")
    return metadata


def apply_archive(root: Path, before: dict[str, str], source: Path) -> None:
    """Stage streamed output, check concurrent edits, then install changed files."""
    root = root.resolve(strict=True)
    with tempfile.TemporaryDirectory(dir=root.parent, prefix=".fleet-delivery-") as directory:
        staging = Path(directory)
        unpack_archive(source, staging)
        after = manifest(staging)
        changes = [name for name in before.keys() | after.keys() if before.get(name) != after.get(name)]
        for name in changes:
            path = root / member(name)
            if not path.resolve().is_relative_to(root) or any(p.is_symlink() for p in [path, *path.parents]):
                raise ValueError(f"refusing symlink destination: {name}")
            if path.exists() and not path.is_file():
                raise ValueError(f"project path is not a regular file: {name}")
            with path.open("rb") if path.exists() else contextlib.nullcontext() as handle:
                current = file_hash(handle) if handle is not None else None
            if current != before.get(name):
                raise ValueError(f"project changed while Fleet was running: {name}")
        for name in changes:
            path = root / name
            if name not in after:
                path.unlink(missing_ok=True)
        for name in changes:
            if name in after:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                (staging / name).replace(path)
