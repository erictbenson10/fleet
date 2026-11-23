"""Source packaging must preserve native links and reject altered artifacts."""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "deploy/pod/source"
SPEC = importlib.util.spec_from_file_location("dsh_activate", POLICY / "activate.py")
ACTIVATE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ACTIVATE)


def package(root, relative, name, **fields):
    path = root / relative
    path.mkdir(parents=True)
    (path / "package.json").write_text(json.dumps({"name": name, "version": "1.0.0", **fields}))
    return path


def test_assembly_keeps_locked_runtime_closure_and_native_sibling_links(tmp_path):
    source, output = tmp_path / "source", tmp_path / "output"
    cli = package(source, "apps/cli", "dsh", dependencies={"native": "1.0.0"}, devDependencies={"do-not-ship": "1.0.0"})
    native = package(
        source,
        "node_modules/.pnpm/native/node_modules/native",
        "native",
        optionalDependencies={"native-lib": "1.0.0", "other-platform": "1.0.0"},
    )
    library = package(source, "node_modules/.pnpm/library/node_modules/native-lib", "native-lib")
    (library / "library.so").write_bytes(b"locked native bytes")
    (native.parent / "native-lib").symlink_to(library)
    (cli / "node_modules").mkdir()
    (cli / "node_modules/native").symlink_to(native)
    package(source, "node_modules/do-not-ship", "do-not-ship")
    (source / "LICENSE").write_text("test fixture")
    subprocess.run([sys.executable, str(POLICY / "assemble.py"), str(source), str(output)], check=True)
    # The shared object loader uses this sibling path, not JS dependency lookup.
    sibling = output / "source/node_modules/.pnpm/native/node_modules/native-lib/library.so"
    assert sibling.read_bytes() == b"locked native bytes"
    assert sibling.resolve().is_relative_to(output)
    assert not (output / "source/node_modules/do-not-ship").exists()
    assert (output / "node_modules/.bin/dsh").is_symlink()


def test_artifact_verification_rejects_corruption_and_external_links(tmp_path):
    import hashlib

    (tmp_path / "lib.js").write_text("original")
    (tmp_path / "entry").symlink_to("lib.js")
    manifest = {
        "source": {"commit": "abc"},
        "files": {"lib.js": hashlib.sha256(b"original").hexdigest()},
        "symlinks": {"entry": "lib.js"},
    }
    (tmp_path / "fleet-build-manifest.json").write_text(json.dumps(manifest))
    ACTIVATE.verify_runtime(tmp_path, {"commit": "abc"})
    (tmp_path / "lib.js").write_text("altered")
    with pytest.raises(RuntimeError, match="hash mismatch"):
        ACTIVATE.verify_runtime(tmp_path, {"commit": "abc"})
    (tmp_path / "lib.js").write_text("original")
    (tmp_path / "entry").unlink()
    (tmp_path / "entry").symlink_to("/etc/passwd")
    with pytest.raises(RuntimeError, match="symlink mismatch"):
        ACTIVATE.verify_runtime(tmp_path, {"commit": "abc"})
    with pytest.raises(RuntimeError, match="source lock differs"):
        ACTIVATE.verify_runtime(tmp_path, {"commit": "different"})


def test_source_configuration_preserves_interactive_install_and_model_settings():
    data = {
        "harness": {"dsh": {"bin": "/old/dsh", "template_home": "/old/home"}, "effort": "medium"},
        "models": [{"name": "qwen", "temperature": 1.0}],
    }
    profile = ACTIVATE.configure(data, Path("/opt/fleet/dsh-releases/abc"), "sha256:abc", "0.1.5-rc.1")
    assert data["harness"]["dsh"]["bin"] == "/old/dsh"
    assert data["harness"]["dsh"]["template_home"] == "/old/home"
    assert data["harness"]["dsh"]["headless_bin"].endswith("/abc/node_modules/.bin/dsh")
    assert data["harness"]["dsh"]["headless_runtime"] == "/opt/fleet/dsh-releases/abc"
    assert data["harness"]["effort"] == "medium"
    assert data["models"] == [{"name": "qwen", "temperature": 1.0}]
    assert data["sandbox"]["image"] == "sha256:abc"
    assert profile["dependencies"]["@deepseek-ai/dsh-mcp-client"] == "0.1.5-rc.1"


def test_headless_binary_does_not_replace_interactive_binary(tmp_path):
    from fleet.config import DshConfig
    from fleet.harness.dsh import DshHarness

    config = DshConfig(bin="/old/dsh", headless_bin="/source/dsh")
    assert DshHarness(config).command(tmp_path / "task")[1] == "/source/dsh"
    assert DshHarness(config, interactive=True).command(tmp_path / "task")[1] == "/old/dsh"


def test_builder_rejects_a_retagged_toolchain_before_acquiring_or_executing_source(tmp_path):
    import os

    docker = tmp_path / 'docker'
    docker.write_text('#!/bin/sh\nprintf "sha256:wrong-content\\n"\n')
    docker.chmod(0o755)
    result = subprocess.run([sys.executable, str(POLICY / 'build.py')],
                            env={**os.environ, 'DOCKER': str(docker), 'TAG': 'test:6',
                                 'SOURCE_ARCHIVE': str(tmp_path / 'must-not-be-read.tar.gz')},
                            text=True, capture_output=True)
    assert result.returncode != 0
    assert 'Toolchain image differs from the reviewed lock' in result.stderr
    assert 'Supply SOURCE_ARCHIVE' not in result.stderr


def test_dependency_lock_matches_the_reviewed_hash_and_overrides():
    import hashlib

    import yaml

    lock = json.loads((POLICY / 'lock.json').read_text())
    dependency_lock = (POLICY / 'pnpm-lock.yaml').read_bytes()
    assert hashlib.sha256(dependency_lock).hexdigest() == lock['lock_sha256']
    parsed = yaml.safe_load(dependency_lock)
    for name, version in lock['overrides'].items():
        assert parsed['overrides'][name] == version
    dockerfile = (POLICY.parent / 'Dockerfile').read_text()
    assert f"ARG SOURCE_COMMIT={lock['commit']}" in dockerfile
    assert 'FROM ${TOOLCHAIN_IMAGE}' in dockerfile


def test_rebuilt_runtime_at_same_upstream_commit_has_a_distinct_install(tmp_path):
    old = ACTIVATE.release_path(tmp_path, "upstream", "sha256:" + "a" * 64)
    old.mkdir()
    (old / "runtime").write_text("first overlay")
    rebuilt = ACTIVATE.release_path(tmp_path, "upstream", "sha256:" + "b" * 64)
    assert not rebuilt.exists()
    assert (old / "runtime").read_text() == "first overlay"
    assert ACTIVATE.release_path(tmp_path, "upstream", "sha256:" + "a" * 64) == old
    with pytest.raises(RuntimeError, match="immutable sha256"):
        ACTIVATE.release_path(tmp_path, "upstream", "fleet-pod:mutable")


def test_source_runtime_mount_tracks_the_verified_binary_without_widening_interactive_access(tmp_path):
    from fleet.config import DshConfig
    from fleet.harness.dsh import DshHarness

    root = tmp_path / "source-release"
    root.mkdir()
    (root / "fleet-build-manifest.json").write_text("{}")
    (root / "bin").mkdir()
    (root / "bin/dsh").write_text("verified binary")
    config = DshConfig(headless_runtime=str(root), headless_bin=str(root / "bin/dsh"))
    assert DshHarness(config).runtime_mounts == ((root, root, "ro"),)
    assert DshHarness(config, interactive=True).runtime_mounts == ()
    config.headless_bin = str(tmp_path / "other-release/dsh")
    with pytest.raises(ValueError, match="verified headless binary"):
        _ = DshHarness(config).runtime_mounts
    assert DshHarness(DshConfig()).runtime_mounts == ()


def test_source_overlay_applies_only_the_reviewed_patch(tmp_path):
    import hashlib

    source, policy = tmp_path / "source", tmp_path / "policy"
    source.mkdir()
    policy.mkdir()
    (source / "pnpm-lock.yaml").write_text("pinned upstream lock\n")
    (source / "package.json").write_text("{}")
    (source / "pnpm-workspace.yaml").write_text("overrides:\n")
    bundle = source / "packages/bundle/base"
    bundle.mkdir(parents=True)
    (bundle / "cordis.patch.yml").write_text("    - id: session-log-deepseek\n    - id: session-telemetry-otel\n")
    (source / "setting").write_text("old\n")
    patch = policy / "image.patch"
    patch.write_text("--- a/setting\n+++ b/setting\n@@ -1 +1 @@\n-old\n+reviewed\n")
    (policy / "lock.json").write_text(json.dumps({
        "upstream_lock_sha256": hashlib.sha256((source / "pnpm-lock.yaml").read_bytes()).hexdigest(),
        "pnpm_version": "11.11.0", "overrides": {},
        "patches": {patch.name: hashlib.sha256(patch.read_bytes()).hexdigest()},
    }))
    cmd = [sys.executable, str(POLICY / "prepare.py"), str(source), str(policy)]
    subprocess.run(cmd, check=True, capture_output=True)
    assert (source / "setting").read_text() == "reviewed\n"
    patch.write_text(patch.read_text().replace("reviewed", "unreviewed"))
    result = subprocess.run(cmd, text=True, capture_output=True)
    assert result.returncode != 0
    assert "Source patch checksum mismatch" in result.stderr
    assert (source / "setting").read_text() == "reviewed\n"


def test_source_image_overlay_matches_its_reviewed_checksum():
    import hashlib

    lock = json.loads((POLICY / "lock.json").read_text())
    for name, expected in lock["patches"].items():
        assert hashlib.sha256((POLICY / name).read_bytes()).hexdigest() == expected
