"""Exercise deployment ordering and recovery without touching systemd or a live DB."""

import importlib.util
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("fleet_rollout", ROOT / "deploy/rollout.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


@pytest.fixture
def rollout(tmp_path, monkeypatch):
    units = tmp_path / "units"
    units.mkdir()
    (tmp_path / "deploy/pod").mkdir(parents=True)
    (tmp_path / "deploy/pod/VERSION").write_text("1\n")
    (tmp_path / "pyproject.toml").write_text('[project.optional-dependencies]\nbrowser = ["playwright>=1.49"]\n')
    rollout = MODULE.Rollout(tmp_path, units)
    rollout.calls = []
    rollout.fail = None
    rollout.head = "old"
    rollout.ancestor = False

    def run(*args):
        rollout.calls.append(args)
        if rollout.fail and rollout.fail(args):
            raise subprocess.CalledProcessError(1, args)
        if args[:3] == ("git", "rev-parse", "--verify"):
            return "new"
        if args == ("git", "rev-parse", "HEAD"):
            return rollout.head
        if args[:2] == ("git", "merge-base") and not rollout.ancestor:
            raise subprocess.CalledProcessError(1, args)
        if args[:2] == ("git", "show"):
            return (ROOT / "deploy/fleetd.service").read_text()
        if args[0].endswith("/python"):
            return "1200"
        if args[1:] == ("status", "--json"):
            return '{"ok": true}'
        return ""

    monkeypatch.setattr(rollout, "run", run)
    monkeypatch.setattr(MODULE.time, "sleep", lambda _: None)
    return rollout


def test_stop_finishes_before_code_dependencies_or_schema_change(rollout):
    rollout.deploy("new")
    calls = rollout.calls
    stop = calls.index(("systemctl", "stop", "fleetd"))
    assert calls.index(("systemctl", "daemon-reload")) < stop
    assert stop < calls.index(("git", "reset", "-q", "--hard"))
    assert stop < calls.index(("/usr/local/bin/uv", "sync", "--locked", "-q", "--extra", "browser"))
    assert stop < calls.index((str(rollout.root / ".venv/bin/fleet"), "db", "migrate"))
    unit = (rollout.units / "fleetd.service").read_text()
    assert "KillMode=mixed" in unit
    assert "TimeoutStopSec=1260" in (rollout.units / "fleetd.service.d/drain.conf").read_text()
    assert (rollout.root / ".last-good-sha").read_text() == "new"
    assert calls[-1] == (str(rollout.root / ".venv/bin/fleet-mcp"), "--selftest")


def test_failed_stop_leaves_running_tree_and_marker_untouched(rollout):
    rollout.fail = lambda args: args == ("systemctl", "stop", "fleetd")
    with pytest.raises(subprocess.CalledProcessError):
        rollout.deploy("new")
    assert not any(args[:2] in (("git", "reset"), ("git", "checkout")) for args in rollout.calls)
    assert not (rollout.root / ".last-good-sha").exists()


def test_rollout_installs_persistent_container_cache_maintenance(rollout):
    for name in ("fleet-container-gc.service", "fleet-container-gc.timer"):
        (rollout.root / "deploy" / name).write_bytes((ROOT / "deploy" / name).read_bytes())
    rollout.install_container_gc()
    assert (rollout.units / "fleet-container-gc.timer").read_text() == (
        ROOT / "deploy/fleet-container-gc.timer"
    ).read_text()
    assert rollout.calls[-1] == ("systemctl", "enable", "--now", "fleet-container-gc.timer")


def test_failed_smoke_drains_before_rollback_and_keeps_failure(rollout):
    def fail(args):
        return args[1:] == ("status", "--json") and ("git", "checkout", "-q", "old") not in rollout.calls

    rollout.fail = fail
    with pytest.raises(RuntimeError, match="smoke failed"):
        rollout.deploy("new")
    calls = rollout.calls
    stops = [i for i, args in enumerate(calls) if args == ("systemctl", "stop", "fleetd")]
    assert len(stops) == 2
    assert stops[1] < calls.index(("git", "checkout", "-q", "old"))
    assert calls[-1] == (str(rollout.root / ".venv/bin/fleet-mcp"), "--selftest")
    assert not (rollout.root / ".last-good-sha").exists()


def test_stale_dependency_lock_rolls_back_before_migration_or_start(rollout):
    def fail(args):
        return args == ("/usr/local/bin/uv", "sync", "--locked", "-q", "--extra", "browser") and (
            "git", "checkout", "-q", "old"
        ) not in rollout.calls

    rollout.fail = fail
    with pytest.raises(subprocess.CalledProcessError):
        rollout.deploy("new")
    calls = rollout.calls
    rollback = calls.index(("git", "checkout", "-q", "old"))
    assert calls.index((str(rollout.root / ".venv/bin/fleet"), "db", "migrate")) > rollback
    assert calls.index(("systemctl", "start", "fleetd")) > rollback
    assert calls[-1] == (str(rollout.root / ".venv/bin/fleet-mcp"), "--selftest")
    assert not (rollout.root / ".last-good-sha").exists()


@pytest.mark.parametrize("current,ancestor", [("new", False), ("newer", True)])
def test_repeated_or_superseded_job_does_not_restart(rollout, current, ancestor):
    rollout.head, rollout.ancestor = current, ancestor
    rollout.deploy("new")
    assert not any(args[0] == "systemctl" for args in rollout.calls)
    assert not any(args[:2] == ("git", "checkout") for args in rollout.calls)


def test_ci_stages_rollout_without_expanding_remote_shell_locally(tmp_path):
    workflow = yaml.safe_load((ROOT / ".gitea/workflows/ci.yml").read_text())
    script = next(s["run"] for s in workflow["jobs"]["deploy"]["steps"] if s["name"] == "Drain + deploy + verify")
    subprocess.run(["bash", "-n"], input=script, text=True, check=True)
    # Capture the actual stdin sent by the CI shell, exercising both quoting layers.
    ssh = tmp_path / "ssh"
    ssh.write_text('#!/bin/sh\ncat > "$CAPTURE"\n')
    ssh.chmod(0o755)
    import os

    capture = tmp_path / "remote.sh"
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", CAPTURE=str(capture),
               SHA="abc123", HYPERVISOR="example", FLEET_CTID="100")
    subprocess.run(["bash"], input=script, text=True, env=env, check=True)
    remote = capture.read_text()
    assert 'git show "$1:deploy/rollout.py" > "$script"' in remote
    subprocess.run(["bash", "-n"], input=remote, text=True, check=True)


def test_release_is_cut_only_after_verified_deployment(rollout):
    rollout.deploy("new", cut_release=True)
    assert rollout.calls[-2] == (str(rollout.root / ".venv/bin/fleet-mcp"), "--selftest")
    assert rollout.calls[-1] == (str(rollout.root / ".venv/bin/fleet"), "release-cut", "new")


def test_failed_deployment_does_not_cut_release(rollout):
    rollout.fail = lambda args: (args[1:] == ("status", "--json")
                                 and ("git", "checkout", "-q", "old") not in rollout.calls)
    with pytest.raises(RuntimeError):
        rollout.deploy("new", cut_release=True)
    assert not any("release-cut" in args for args in rollout.calls)


def test_legacy_rollback_target_without_browser_extra_still_installs(rollout):
    (rollout.root / "pyproject.toml").write_text('[project]\nname = "fleet"\n')
    rollout.checkout("old", (ROOT / "deploy/fleetd.service").read_text())
    assert ("/usr/local/bin/uv", "sync", "--locked", "-q") in rollout.calls
    assert not any("--extra" in call for call in rollout.calls)


JOURNALD = "[Journal]\nSystemMaxUse=500M\n"


def test_deploy_installs_journald_cap_from_the_deployed_release(rollout, tmp_path):
    # fleet#181: the deploy job must apply the cap on existing boxes, not just bootstrap.
    (rollout.root / "deploy/journald-fleet.conf").write_text(JOURNALD)
    rollout.journald = tmp_path / "journald"
    rollout.deploy("new")
    dst = rollout.journald / "fleet.conf"
    assert dst.read_text() == JOURNALD
    assert dst.stat().st_mode & 0o777 == 0o644
    restart = ("systemctl", "restart", "systemd-journald")
    assert rollout.calls.count(restart) == 1
    checkout = rollout.calls.index(("git", "checkout", "-q", "new"))
    assert checkout < rollout.calls.index(restart) < rollout.calls.index(
        ("systemctl", "start", "fleetd")
    )


def test_deploy_leaves_the_journald_cap_untouched_when_current(rollout, tmp_path):
    (rollout.root / "deploy/journald-fleet.conf").write_text(JOURNALD)
    rollout.journald = tmp_path / "journald"
    rollout.journald.mkdir()
    (rollout.journald / "fleet.conf").write_text(JOURNALD)
    rollout.deploy("new")
    assert not any("systemd-journald" in args for args in rollout.calls)


def test_rollback_to_a_release_without_the_cap_keeps_the_installed_one(rollout, tmp_path):
    # checkout() also runs on rollback: a pre-#178 target has no artifact and must
    # not remove the cap the box already has.
    rollout.journald = tmp_path / "journald"
    rollout.journald.mkdir()
    (rollout.journald / "fleet.conf").write_text(JOURNALD)
    rollout.checkout("old", (ROOT / "deploy/fleetd.service").read_text())
    assert (rollout.journald / "fleet.conf").read_text() == JOURNALD
    assert not any("systemd-journald" in args for args in rollout.calls)


def test_source_activation_runs_after_drain_and_before_start(rollout):
    policy = rollout.root / 'deploy/pod/source'
    policy.mkdir()
    (policy / 'activate.py').write_text('')
    rollout.deploy('new')
    activate = (str(rollout.root / '.venv/bin/python'), 'deploy/pod/source/activate.py',
                'fleet-pod:1', '--root', str(rollout.root))
    assert rollout.calls.index(('systemctl', 'stop', 'fleetd')) < rollout.calls.index(activate)
    assert rollout.calls.index(activate) < rollout.calls.index(('systemctl', 'start', 'fleetd'))


def test_failed_deployment_restores_previous_config_before_rollback(rollout):
    path = rollout.root / 'config.yaml'
    original = b'sandbox:\n  image: old-image\n'
    path.write_bytes(original)
    run = rollout.run

    def changed_config(*args):
        if args == ('git', 'checkout', '-q', 'old'):
            assert path.read_bytes() == original
        if args[1:] == ('status', '--json') and ('git', 'checkout', '-q', 'old') not in rollout.calls:
            path.write_text('sandbox:\n  image: new-image\n')
            raise subprocess.CalledProcessError(1, args)
        return run(*args)

    rollout.run = changed_config
    with pytest.raises(RuntimeError, match='smoke failed'):
        rollout.deploy('new')
    assert path.read_bytes() == original
