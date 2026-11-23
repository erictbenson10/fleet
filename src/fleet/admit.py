"""Admission (spec §3).

Admission is a **KV reservation**, not a slot count, and it is the one place in
fleet that decides whether work may start. Its governing rule is *withhold on
uncertainty*: a check that returns "no" and a check that could not run both
produce `ok=False`, and the attempt stays `queued` for the next tick. No path
grants by default. A probe that could not run is also *recorded* as a failed
probe (one per `probe_interval_s`), so an offline model plane degrades
admission at a bounded rate instead of re-timing-out on every check (fleet#359).

The checks split by what they depend on:

`node_gate` — node facts, identical for every attempt on the same (model,
stage), so the reconcile loop evaluates them once per tick (#176):

1. daemon not paused (`kv.paused`)
2. the model probes ok (cached for `probe_interval_s`)
3. disk below `node.disk_max`
4. the KV reservation fits the model's pool
5. today's token budget for the model's tier is not exhausted

`admit` — per-attempt, in the order the spec fixes them, cheapest and most
decisive first: the node gate (unless the tick pre-evaluated it), this attempt
not paused (`policy.paused`), a route row for the issue with `owner=agent`,
no skip label, no other open run, no open agent PR unless continuing.
"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from fleet.config import Config
from fleet.model import Admission, Attempt, ModelRef, Run
from fleet.probe import disk_usage_fraction, probe_model
from fleet.store import Store

log = logging.getLogger("fleet.admit")

LabelsLookup = Callable[[str, int], Awaitable[list[str]] | list[str]]
OpenPRLookup = Callable[[str, int], Awaitable[bool] | bool]
ProbeLookup = Callable[[ModelRef], Awaitable[bool] | bool]
DiskLookup = Callable[[], Awaitable[float] | float]


@dataclass
class Lookups:
    """The outside world, injected so tests can make any of it fail.

    `labels` and `open_pr` default to None, which *skips* their check: with no
    Gitea client wired in there is nothing to be uncertain about, and the route
    row (check 2) is the authoritative owner decision. A lookup that is supplied
    and raises is always fatal to admission.
    """

    labels: LabelsLookup | None = None
    open_pr: OpenPRLookup | None = None
    probe: ProbeLookup | None = None
    disk: DiskLookup | None = None


async def _resolve(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


def _no(reason: str) -> Admission:
    log.debug("admission withheld: %s", reason)
    return Admission(ok=False, reason=reason)


async def probe_ok_cached(
    store: Store, cfg: Config, model: ModelRef | None, probe: ProbeLookup | None = None
) -> bool:
    """Probe `model`, reusing a result younger than `probe_interval_s`.

    The cached row is the one in `fleet.models`, so every process on the node
    shares one probe budget. A probe that cannot reach the model plane
    (transport error, timeout) is a *truthful* failed probe: it is recorded
    with the current timestamp exactly like any other result, so an offline
    deployment costs one slow probe per interval instead of one per eligible
    check, and recovers by the ordinary expiry (fleet#359). Fail-closed is
    unchanged — a probe we could not run still never grants.
    """
    row = await store.get_model(model.name)
    if row is not None and row.probe_ok is not None and row.probed_at is not None:
        age = (datetime.now(UTC) - row.probed_at).total_seconds()
        if age < cfg.model_plane.probe_interval_s:
            return bool(row.probe_ok)
    fn = probe or probe_model
    try:
        ok = bool(await _resolve(fn(model)))
    except Exception as exc:  # noqa: BLE001 - a probe we could not run is a truthful "no"
        log.warning("probe %s failed: %s: %s", model.name, type(exc).__name__, exc)
        ok = False
    if row is not None:
        await store.record_probe(model.name, ok)
    return ok


async def node_gate(
    store: Store,
    cfg: Config,
    model: ModelRef | None,
    *,
    stage: str = "fix",
    lookups: Lookups | None = None,
    allow_while_paused: bool = False,
) -> Admission:
    """The node-level half of admission: pause, probe, disk, KV pool, budget.

    These checks are node facts — identical for every attempt on the same
    (model, stage) — so the reconcile loop evaluates them once per tick and
    hands the verdict to `admit` instead of re-deriving it per attempt
    (cornerstone/fleet#176: 27 attempts behind one disk fact used to cost 27
    identical lookups and 27 identical debug lines). The per-attempt gates —
    policy pause, route, labels, open run, open PR — stay in `admit`.
    `allow_while_paused` is used only after `admit` validates the operator's
    OpenDesign exception. It preserves draining and every resource check.
    """
    lk = lookups or Lookups()
    # Application requests reserve their bounded input at final admission;
    # a code conversation's default window is unrelated to that request.
    reserve = 0 if stage in {"actions", "application"} else cfg.model_plane.reserve_for(stage)
    step = "start"

    try:
        step = "kv.paused"
        if bool(await store.kv_get("paused", False)) and not allow_while_paused:
            return _no("daemon paused")
        if allow_while_paused:
            step = "kv.draining"
            if bool(await store.kv_get("draining", False)):
                return _no("daemon draining")

        step = "interactive reservation"
        if stage != "actions" and cfg.model_plane.reserved_for_interactive(model):
            return _no(f"deployment reserved for interactive use: {model.name}")

        step = "probe"
        if stage != "actions" and not await probe_ok_cached(store, cfg, model, lk.probe):
            return _no(f"model probe failed: {model.name}")

        step = "disk"
        used = float(await _resolve(lk.disk() if lk.disk else disk_usage_fraction(cfg.node.workdir)))
        if used > cfg.node.disk_max:
            return _no(f"disk {used:.0%} over limit {cfg.node.disk_max:.0%}")
        for path in cfg.node.storage_paths:
            used = disk_usage_fraction(path)
            if used > cfg.node.disk_max:
                return _no(f"disk {path} {used:.0%} over limit {cfg.node.disk_max:.0%}")

        if stage == "actions":
            return Admission(ok=True, reason="", ctx_reserve=0)

        step = "kv reservation"
        pool = cfg.model_plane.pool_for(model.name)
        if pool:
            reserved = (await store.kv_reserved(model.name)).get(model.name, 0)
            if reserved + reserve > pool:
                return _no(f"KV pool full: {reserved + reserve} > {pool} for {model.name}")

        step = "budget"
        ceiling = cfg.budgets.day_tokens(str(model.tier))
        if ceiling:
            spent = await store.budget_today(str(model.tier))
            if spent >= ceiling:
                return _no(f"{model.tier} daily budget exhausted: {spent} >= {ceiling}")

    except Exception as exc:  # noqa: BLE001 - any failure to look up is a withhold
        return _no(f"lookup failed: {step}: {type(exc).__name__}: {exc}")

    return Admission(ok=True, reason="", ctx_reserve=reserve)


async def admit(
    store: Store,
    cfg: Config,
    attempt: Attempt,
    *,
    model: ModelRef | None,
    stage: str = "fix",
    lookups: Lookups | None = None,
    run: Run | None = None,
    node: Admission | None = None,
) -> Admission:
    """Decide whether `attempt` may start now. Never raises for a failed lookup.

    `node` is the tick's pre-evaluated node gate for this (model, stage) — see
    `node_gate`. A failing gate is returned as-is and short-circuits the
    per-attempt lookups; without one, `admit` evaluates the node gate itself,
    which is the behavior every direct caller has always had.
    """
    lk = lookups or Lookups()
    reserve = 0 if stage == "actions" else cfg.model_plane.reserve_for(stage)
    step = "start"

    try:
        step = "node gate"
        if node is None:
            node = await node_gate(store, cfg, model, stage=stage, lookups=lk)
        if (
            not node.ok and node.reason == "daemon paused" and stage == "fix"
            and cfg.open_design.enabled and cfg.open_design.admit_while_paused
        ):
            step = "studio pause exception"
            run = run or await store.get_run(attempt.run_id)
            if (
                run is not None and run.workflow == "open-design" and run.issue is None
                and run.repo == cfg.open_design.repo
                and run.subject and run.subject.get("kind") == "open-design"
            ):
                # The cached paused verdict is shared with background attempts.
                # Recheck every resource gate locally; never turn that shared
                # verdict into a grant or clear the daemon's pause switch.
                node = await node_gate(store, cfg, model, stage=stage, lookups=lk, allow_while_paused=True)
        if not node.ok:
            return node

        step = "policy.paused"
        if attempt.policy.paused:
            # A paused attempt stops its pod through the watchdog, which
            # re-queues it at the same `n` rather than failing it. Without this
            # gate the loop would admit it again on the next tick and the pause
            # would be a provisioning loop instead of a pause.
            return _no("attempt paused")

        step = "run"
        the_run = run or await store.get_run(attempt.run_id)
        if the_run is None:
            return _no(f"run {attempt.run_id} not found")

        from fleet.crew import crew_blocker  # noqa: PLC0415

        if blocker := await crew_blocker(store, the_run):
            return _no(blocker)

        # Four of the checks below ask Gitea-shaped questions — is this issue
        # routed to the agent, is it skip-labelled, is another run or PR already
        # on it. A subject-keyed run (#222) has no issue for any of them to be
        # about: it exists because a client posted it, which *is* the decision
        # those checks re-derive for a label-scanned run. The node-level gates
        # (probe, disk, KV, budgets) already ran in `node_gate`, before any of
        # these per-attempt lookups, and apply to a subject-keyed run unchanged.
        if the_run.issue is not None:
            step = "route"
            route = await store.get_route(the_run.repo, the_run.issue)
            if route is None:
                return _no(f"no route row for {the_run.repo}#{the_run.issue}")
            if route.owner != "agent":
                return _no(f"route owner is {route.owner}")

            if lk.labels is not None:
                step = "labels"
                labels = set(await _resolve(lk.labels(the_run.repo, the_run.issue)))
                skipped = labels & set(cfg.labels.skip)
                if skipped:
                    return _no(f"skip label: {','.join(sorted(skipped))}")

            step = "open run"
            open_run = await store.get_open_run(the_run.repo, the_run.issue)
            root_id = await store.crew_root(the_run.id) if the_run.parent_run_id else the_run.id
            if open_run is not None and open_run.id not in {the_run.id, root_id}:
                return _no(f"another open run for {the_run.repo}#{the_run.issue}: {open_run.id}")

            continuing = attempt.n > 1 or bool(attempt.branch)
            if lk.open_pr is not None and not continuing:
                step = "open pr"
                if bool(await _resolve(lk.open_pr(the_run.repo, the_run.issue))):
                    return _no(f"an agent PR is already open for {the_run.repo}#{the_run.issue}")

    except Exception as exc:  # noqa: BLE001 - any failure to look up is a withhold
        return _no(f"lookup failed: {step}: {type(exc).__name__}: {exc}")

    return Admission(ok=True, reason="", ctx_reserve=reserve)


async def budget_gate_status(store: Store, cfg: Config) -> list[dict[str, Any]]:
    """The daily budget gate's state per tier: what `admit` checks and
    `fleet status` shows (cornerstone/fleet#105).

    Tiers with no ceiling (0) are absent — there is nothing to gate. The
    ceiling lives in config and the spend in the ledger, so only a caller
    holding both can join the two.
    """
    out: list[dict[str, Any]] = []
    for tier in ("ic", "review"):
        ceiling = cfg.budgets.day_tokens(tier)
        if not ceiling:
            continue
        spent = await store.budget_today(tier)
        out.append({"tier": tier, "spent": int(spent), "ceiling": int(ceiling), "exhausted": spent >= ceiling})
    return out


__all__ = ["Lookups", "admit", "budget_gate_status", "node_gate", "probe_ok_cached"]
