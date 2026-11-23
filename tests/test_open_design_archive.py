"""Large studio projects transfer on disk rather than through a capped JSON blob."""

import hashlib
import io
import tarfile

import pytest

from fleet.open_design_files import apply_archive, manifest, unpack_archive, write_archive


def test_large_project_round_trip_preserves_assets_and_excludes_crash_dumps(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / "index.html").write_text("<video src='video.mp4'></video>")
    with (project / "video.mp4").open("wb") as f:
        for _ in range(32):
            f.write(b"v" * 1024 * 1024)
    (project / "core.123").write_bytes(b"crash")
    (project / "core.js").write_text("real source")
    (project / ".env").write_text("private")
    (project / "link").symlink_to(tmp_path / "outside")
    archive = tmp_path / "project.tar"
    hashes = write_archive(project, archive, {"command": {"prompt": "edit"}})
    assert set(hashes) == {"index.html", "video.mp4", "core.js"}
    output = tmp_path / "output"
    assert unpack_archive(archive, output) == {"command": {"prompt": "edit"}}
    assert manifest(output) == hashes
    assert (output / "video.mp4").stat().st_size == 32 * 1024 * 1024


def test_apply_archive_preserves_user_edits_and_refuses_conflicts(tmp_path):
    project, generated = tmp_path / "project", tmp_path / "generated"
    project.mkdir()
    generated.mkdir()
    for root in (project, generated):
        (root / "unchanged").write_text("initial")
        (root / "changed").write_text("before")
    before = manifest(project)
    (generated / "changed").write_text("after")
    (generated / "new").write_text("new")
    archive = tmp_path / "project.tar"
    write_archive(generated, archive)
    (project / "unchanged").write_text("user edit")
    (project / "changed").write_text("conflicting edit")
    with pytest.raises(ValueError, match="changed while Fleet"):
        apply_archive(project, before, archive)
    assert not (project / "new").exists()
    (project / "changed").write_text("before")
    apply_archive(project, before, archive)
    assert (project / "unchanged").read_text() == "user edit"
    assert (project / "changed").read_text() == "after"
    assert (project / "new").read_text() == "new"


@pytest.mark.parametrize("name", ["project/../outside", "project//absolute", "project/.env", "project/core.123"])
def test_archive_rejects_unsafe_names(tmp_path, name):
    archive = tmp_path / "bad.tar"
    with tarfile.open(archive, "w") as tar:
        info = tarfile.TarInfo(name)
        info.size = 1
        tar.addfile(info, io.BytesIO(b"x"))
    with pytest.raises(ValueError, match="invalid project member"):
        unpack_archive(archive, tmp_path / "out")
    assert not (tmp_path / "outside").exists()


@pytest.mark.parametrize("kind", [tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.DIRTYPE])
def test_archive_rejects_nonregular_members(tmp_path, kind):
    archive = tmp_path / "bad.tar"
    with tarfile.open(archive, "w") as tar:
        info = tarfile.TarInfo("project/link")
        info.type = kind
        info.linkname = str(tmp_path / "outside")
        tar.addfile(info)
    with pytest.raises(ValueError, match="non-regular"):
        unpack_archive(archive, tmp_path / "out")


def test_archive_rejects_duplicate_and_conflicting_members(tmp_path):
    for names in (("x", "x"), ("x", "x/y"), ("x/y", "x")):
        archive = tmp_path / "bad.tar"
        with tarfile.open(archive, "w") as tar:
            for name in names:
                info = tarfile.TarInfo("project/" + name)
                info.size = 1
                tar.addfile(info, io.BytesIO(b"x"))
        with pytest.raises(ValueError):
            unpack_archive(archive, tmp_path / ("out-" + hashlib.sha256(str(names).encode()).hexdigest()))


def test_archive_cannot_write_through_existing_symlink(tmp_path):
    generated, project, outside = [tmp_path / name for name in ("generated", "project", "outside")]
    for root in (generated, project, outside):
        root.mkdir()
    (generated / "link").mkdir()
    (generated / "link/file").write_text("bad")
    (project / "link").symlink_to(outside, target_is_directory=True)
    archive = tmp_path / "project.tar"
    write_archive(generated, archive)
    with pytest.raises(ValueError, match="symlink"):
        apply_archive(project, {}, archive)
    assert not (outside / "file").exists()


def test_core_directory_is_source_code_not_a_crash_dump(tmp_path):
    source = tmp_path / "source"
    (source / "core").mkdir(parents=True)
    (source / "core/logic.js").write_text("export const version = 1")
    (source / "core.123").write_text("crash dump")
    archive = tmp_path / "project.tar"
    write_archive(source, archive)
    unpack_archive(archive, tmp_path / "restored")
    assert (tmp_path / "restored/core/logic.js").read_text() == "export const version = 1"
    assert not (tmp_path / "restored/core.123").exists()


def test_truncated_archive_at_member_boundary_never_deletes_existing_files(tmp_path):
    import tarfile
    source = tmp_path / "source"
    source.mkdir()
    (source / "first.html").write_text("one")
    (source / "second.html").write_text("two")
    before = manifest(source)
    archive = tmp_path / "project.tar"
    write_archive(source, archive)
    with tarfile.open(archive) as handle:
        offset = handle.getmember("project/second.html").offset
    with archive.open("r+b") as handle:
        handle.truncate(offset)
    with pytest.raises(ValueError, match="incomplete"):
        apply_archive(source, before, archive)
    assert manifest(source) == before
