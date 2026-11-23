"""Host-side stage actions — the `ACTIONS` registry (docs/AUTOMATIONS.md §5.5).

A workflow stage with `run: <name>` executes a Python coroutine on the node
instead of spawning a pod. `staging_smoke` was the first of these, hard-wired
into `SMOKE_RUNNERS`; the release automation needs several more
(`validate.http`, `validate.telemetry`, `release.rollback`), so the lookup is
generalised rather than copied.

The signature is fixed::

    async def action(reconcile, run, attempt, params: dict) -> tuple[bool, str]

`(ok, detail)`: the stage records an `evidence` event from it and parks the run
when `ok` is false. `params` is the stage's own `params:` block, so an action is
configured by the workflow file and never by the code that registers it.
"""

from __future__ import annotations

import importlib
import logging
from collections.abc import Callable
from typing import Any

log = logging.getLogger("fleet.actions")

#: `run:` name -> the coroutine it resolves to.
ACTIONS: dict[str, Any] = {}

#: Modules scanned for registrations the first time a name is resolved.
#: Explicit rather than a directory walk: an action module that is not listed
#: here is not reachable from any workflow, and that is a property worth being
#: able to read off one line. Import-on-demand rather than importing here, so a
#: heavy action module costs no `fleet` CLI invocation its import time and a
#: broken one fails its own stage instead of the daemon's import.
ACTION_MODULES = ("release",)

_loaded = False


def register(name: str) -> Callable[[Any], Any]:
    """Decorator: put a stage action in `ACTIONS` under `name`.

    Re-registering the same function is a no-op; a *different* function under a
    name already taken raises, because two actions answering to one `run:` is a
    silent coin flip over which one a release stage executes.
    """

    def wrap(fn: Any) -> Any:
        existing = ACTIONS.get(name)
        if existing is not None and existing is not fn:
            raise ValueError(
                f"stage action {name!r} is already registered to {existing.__module__}.{existing.__name__}"
            )
        ACTIONS[name] = fn
        return fn

    return wrap


def load_actions(*, force: bool = False) -> dict[str, Any]:
    """Import every module in `ACTION_MODULES` so its registrations exist.

    One broken module does not hide the others: the failure is logged and the
    rest still load, because the stage that names the broken action is the one
    that should fail, not every stage in every workflow.
    """
    global _loaded
    if _loaded and not force:
        return ACTIONS
    for mod in ACTION_MODULES:
        try:
            importlib.import_module(f"fleet.actions.{mod}")
        except Exception as exc:  # noqa: BLE001 - a broken action module is one stage's problem
            log.error("action module fleet.actions.%s failed to import: %s", mod, exc)
    _loaded = True
    return ACTIONS


def resolve_action(name: str | None) -> Any | None:
    """The action registered under `name`, or None. A missing name is None."""
    if not name:
        return None
    if name not in ACTIONS:
        load_actions()
    return ACTIONS.get(name)


__all__ = ["ACTIONS", "ACTION_MODULES", "load_actions", "register", "resolve_action"]
