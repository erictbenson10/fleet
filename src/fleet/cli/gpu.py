"""`fleet gpu up|down N` — start/stop the vLLM instance on a GPU (issues #2, #98).

Which box, which units and which ports are facts about a *deployment*, so they
come from `gpu:` in config.yaml (`$FLEET_GPU_HOST` overrides the host for a
one-off). PR #50 hardcoded the Mac ssh alias `hypervisor-host`, which resolves
neither in the CI runner nor on the fleet CT.

Every remote call goes through :func:`ssh` — one `subprocess.run` — so tests
drive the real click group with no box and no network.
"""

from __future__ import annotations

import os
import subprocess
import time

import click

from fleet.cli.render import to_ansi
from fleet.config import GpuConfig
from fleet.config import load as load_config

#: Environment override for the host, for a one-off against another box.
HOST_ENV = "FLEET_GPU_HOST"


def gpu_config(config: str | None = None) -> GpuConfig:
    """The `gpu:` block, with `$FLEET_GPU_HOST` applied over it."""
    cfg = load_config(config).gpu
    host = os.environ.get(HOST_ENV)
    return cfg.model_copy(update={"host": host}) if host else cfg


def ssh(cfg: GpuConfig, cmd: str, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
    """One ssh round-trip to the configured host. The only `subprocess` call here."""
    return subprocess.run(
        ["ssh", "-n", "-o", "ConnectTimeout=8", "-o", "BatchMode=yes", "-o", "LogLevel=ERROR", cfg.host, cmd],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def is_active(cfg: GpuConfig, gpu: int) -> str:
    """`systemctl is-active <unit>` on the box, e.g. `active` / `inactive`."""
    p = ssh(cfg, f"systemctl is-active {cfg.unit(gpu)}")
    return (p.stdout or "").strip() or (p.stderr or "").strip() or "?"


def probe(cfg: GpuConfig, gpu: int) -> bool:
    """True when the instance answers HTTP 200 on its configured port."""
    p = ssh(cfg, f"curl -sS -o /dev/null -m 8 -w '%{{http_code}}' http://127.0.0.1:{cfg.port(gpu)}/v1/models")
    return (p.stdout or "").strip().endswith("200")


def wait_ready(cfg: GpuConfig, gpu: int, want_up: bool, timeout: float | None = None) -> bool:
    """Poll :func:`probe` until the instance answers (or stops answering). False on timeout."""
    if timeout is None:
        timeout = cfg.ready_timeout_s
    deadline = time.monotonic() + timeout
    while True:
        if probe(cfg, gpu) == want_up:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(cfg.poll_s)


def set_gpu(cfg: GpuConfig, gpu: int, action: str, timeout: float | None = None) -> int:
    """Start/stop the unit, printing state before and after. 0 on success."""
    verb = "start" if action == "up" else "stop"
    name = cfg.unit(gpu)
    before = is_active(cfg, gpu)
    click.echo(to_ansi(f" {{d}}before{{/}} {name} on {cfg.host}: {before}"))

    p = ssh(cfg, f"systemctl {verb} {name}")
    if p.returncode != 0:
        error = (p.stderr or p.stdout).strip() or f"exit {p.returncode}"
        click.echo(to_ansi(f" {{r}}{verb} failed{{/}} {name}: {error}"))
        click.echo(to_ansi(f" {{d}}after{{/}} {name}: {is_active(cfg, gpu)}"))
        return 1

    ready = wait_ready(cfg, gpu, want_up=(action == "up"), timeout=timeout)
    reachable = (action == "up") == ready
    if ready:
        mark, word = "{g}", f"{action} ✓"
    else:
        mark, word = "{a}", f"{action} timed out after {int(timeout or cfg.ready_timeout_s)}s"
    reach = "reachable" if reachable else "unreachable"
    click.echo(to_ansi(f" {mark}{word}{{/}} {name}: {is_active(cfg, gpu)} — :{cfg.port(gpu)} {reach}"))
    return 0 if ready else 1


def _resolve(config: str | None, gpu: int) -> GpuConfig:
    """The config, with `gpu` checked against the units it declares."""
    cfg = gpu_config(config)
    if gpu not in cfg.units:
        known = ", ".join(str(g) for g in cfg.gpus) or "none"
        raise click.UsageError(f"gpu {gpu}: this fleet declares no unit for it (gpu.units has: {known})")
    return cfg


config_option = click.option("--config", default=None, envvar="FLEET_CONFIG", help="Path to config.yaml.")


@click.group("gpu")
def gpu_group() -> None:
    """Start/stop the vLLM instance on a GPU (hosts, units and ports from `gpu:` in config)."""


@gpu_group.command("up")
@click.argument("gpu", type=int)
@config_option
def gpu_up(gpu: int, config: str | None) -> None:
    """Start the GPU's unit and wait for its `/v1/models` to answer."""
    raise SystemExit(set_gpu(_resolve(config, gpu), gpu, "up"))


@gpu_group.command("down")
@click.argument("gpu", type=int)
@click.option("--force", is_flag=True, help="Stop a resident GPU anyway.")
@config_option
def gpu_down(gpu: int, force: bool, config: str | None) -> None:
    """Stop the GPU's unit and wait for its `/v1/models` to go quiet."""
    cfg = _resolve(config, gpu)
    if gpu in cfg.resident and not force:
        # Every running pod is holding a lease on a model this instance serves.
        # Stopping it is a fleet-wide outage, not a GPU operation, so it takes
        # a second word from the operator.
        raise click.UsageError(
            f"gpu {gpu} ({cfg.unit(gpu)}) is resident: stopping it takes the dispatcher's model "
            f"out from under every running pod. Pass --force if that is what you mean."
        )
    raise SystemExit(set_gpu(cfg, gpu, "down"))


__all__ = [
    "HOST_ENV",
    "gpu_config",
    "gpu_group",
    "is_active",
    "probe",
    "set_gpu",
    "ssh",
    "wait_ready",
]
