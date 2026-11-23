import importlib.util
from pathlib import Path
from unittest.mock import Mock

import pytest

SPEC = importlib.util.spec_from_file_location(
    "container_storage", Path(__file__).parents[1] / "deploy/container-storage.py",
)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


@pytest.fixture
def migration(tmp_path, monkeypatch):
    obj = MODULE.Migration(tmp_path)
    obj.source.mkdir(parents=True)
    (obj.source / "metadata.db").write_bytes(b"original metadata")
    obj.disk.mkdir()
    monkeypatch.setattr(MODULE.os.path, "ismount", lambda p: p == obj.disk)
    obj.run = Mock(return_value="")
    return obj


def test_refuses_root_disk_destination(migration, monkeypatch):
    monkeypatch.setattr(MODULE.os.path, "ismount", lambda _: False)
    with pytest.raises(RuntimeError, match="dedicated mount"):
        migration.migrate()
    migration.run.assert_not_called()


def test_refuses_live_fleet(migration):
    migration.run.return_value = "active"
    with pytest.raises(RuntimeError, match="stop/drain"):
        migration.migrate()
    assert migration.source.is_dir()


def test_refuses_live_containers(migration):
    migration.run.side_effect = ["inactive", "container-id"]
    with pytest.raises(RuntimeError, match="running containers"):
        migration.migrate()
    assert len(migration.run.call_args_list) == 2


def test_bad_copy_retains_original_and_does_not_start_services(migration):
    migration.run.side_effect = ["inactive", "", "image-id", "", "", "checksum mismatch"]
    with pytest.raises(RuntimeError, match="copy verification"):
        migration.migrate()
    assert (migration.source / "metadata.db").read_bytes() == b"original metadata"
    assert not migration.backup.exists()
    assert not any(c.args[:2] == ("systemctl", "start") for c in migration.run.call_args_list)


def test_migration_keeps_rollback_until_explicit_finalize(migration, monkeypatch):
    def run(*args):
        if args[:2] == ("systemctl", "show"):
            return "inactive"
        if args[:3] == ("docker", "image", "ls"):
            return "image-id"
        return ""

    migration.run.side_effect = run
    monkeypatch.setattr(migration, "verify", Mock())
    migration.migrate()
    assert (migration.backup / "metadata.db").read_bytes() == b"original metadata"
    assert "Requires=var-lib-containerd.mount" in (
        migration.units / "containerd.service.d/fleet-storage.conf"
    ).read_text()
    assert "ConditionPathIsMountPoint=/var/lib/docker" in (
        migration.units / "var-lib-containerd.mount"
    ).read_text()
    migration.run.assert_any_call("docker", "image", "inspect", "image-id")
    migration.finalize()
    assert not migration.backup.exists()


def test_finalize_refuses_to_delete_backup_without_verified_mount(migration):
    migration.backup.mkdir()
    with pytest.raises(RuntimeError, match="not bound"):
        migration.finalize()
    assert migration.backup.is_dir()


def test_cache_gc_keeps_configured_and_two_rollback_versions():
    spec = importlib.util.spec_from_file_location(
        "container_gc", Path(__file__).parents[1] / "deploy/container-gc.py",
    )
    gc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gc)
    rows = [{"Repository": "fleet-pod", "Tag": str(n), "ID": f"sha256:{n}"} for n in range(1, 8)]
    rows += [{"Repository": "other", "Tag": "1", "ID": "other"},
             {"Repository": "fleet-pod", "Tag": "dev", "ID": "dev"}]
    assert gc.candidates(rows, {"sha256:3"}) == ["fleet-pod:5", "fleet-pod:4", "fleet-pod:2", "fleet-pod:1"]
    config = {"sandbox": {"image": "sha256:3"}, "repos": [{"name": "corner", "image": "custom:1"}]}
    assert set(gc.configured_images(config)) == {"sha256:3", "custom:1"}
