"""Originator registry (docs/AUTOMATIONS.md §2.4).

A module registers itself with `@register("ci_failure")` and is found by
`load_originator("ci_failure")`, which imports `fleet.originators.<name>` on
demand. Import-on-demand rather than an import-everything package `__init__`:
an originator that needs a heavy dependency (Playwright, an AST walker) must
not cost every `fleet` CLI invocation its import time, and a broken module must
not take the daemon down with it — `load_originator` raises, and the loop
isolates the failure to its own automation.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any

from fleet.originators.base import ON_DUPLICATE, OriginateContext, Originator, Proposal

#: name -> the class registered under it. Populated by `@register`.
REGISTRY: dict[str, type[Any]] = {}


def register(name: str) -> Callable[[type[Any]], type[Any]]:
    """Class decorator: put an originator in `REGISTRY` under `name`.

    Re-registering the same name with the same class is a no-op (a module
    re-imported under two paths); with a *different* class it raises, because
    two originators answering to one `automations[].originator` is a silent
    coin flip over which one fires.
    """

    def wrap(cls: type[Any]) -> type[Any]:
        existing = REGISTRY.get(name)
        if existing is not None and existing is not cls:
            raise ValueError(f"originator {name!r} is already registered to {existing.__module__}.{existing.__name__}")
        cls.name = name
        REGISTRY[name] = cls
        return cls

    return wrap


def load_originator(name: str) -> Any:
    """The originator *instance* registered under `name`, importing its module.

    Raises `LookupError` when no module registers it — a config naming an
    originator nobody wrote is an operator error worth a loud, per-automation
    failure, not a silent skip.
    """
    if name not in REGISTRY:
        try:
            importlib.import_module(f"fleet.originators.{name}")
        except ImportError as exc:
            raise LookupError(f"no originator named {name!r}: {exc}") from exc
    cls = REGISTRY.get(name)
    if cls is None:
        raise LookupError(f"module fleet.originators.{name} registered no originator named {name!r}")
    return cls()


__all__ = [
    "ON_DUPLICATE",
    "REGISTRY",
    "OriginateContext",
    "Originator",
    "Proposal",
    "load_originator",
    "register",
]
