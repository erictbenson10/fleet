"""The originator interface (docs/AUTOMATIONS.md §2.4).

An originator decides *there is work* and proposes issues for it. It never
writes to Gitea: `Reconcile.originate` files, labels, dedups and records. That
split is what makes every originator testable against `FakeGitea` with no
network, and it is why an originator may not spend tokens — a proposal that
needs a model files an issue whose *workflow* has a pod stage.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:  # pragma: no cover - typing only, and these import fleet.config
    from fleet.config import AutomationConfig, Config
    from fleet.store import Store

#: What `on_duplicate` may say. `bump` only touches `fleet.origins`; `comment`
#: additionally posts `Proposal.comment` on the existing issue (once per
#: firing); `ignore` does nothing at all.
ON_DUPLICATE = ("bump", "comment", "ignore")


@dataclass(frozen=True)
class Proposal:
    """One issue an originator thinks should exist.

    `key` is the dedup identity and has to be **stable across firings**: it is
    the primary key of `fleet.origins` together with the originator name, and
    it is what stops a two-minute poll filing the same CI failure 720 times a
    day.
    """

    title: str
    #: Markdown. The loop appends `<!-- fleet:origin <originator> <key> -->`.
    body: str
    labels: list[str] = field(default_factory=list)
    key: str = ""
    #: Overrides the automation's own repo for this one proposal.
    repo: str | None = None
    on_duplicate: str = "bump"
    #: Posted on the existing issue when `on_duplicate == "comment"`.
    comment: str | None = None


@dataclass
class OriginateContext:
    """Everything an originator is handed. Read-only by convention."""

    automation: AutomationConfig
    cfg: Config
    store: Store
    gitea: Any
    #: tz-aware, in `cfg.timezone`.
    now: datetime
    #: `schedules.last_fired_at`, `None` on the first firing.
    since: datetime | None
    log: logging.Logger
    #: Opens a run on an **existing** issue — `Reconcile.queue_run`, bound by
    #: the loop. Almost every originator leaves this alone and proposes issues
    #: instead; the exception is a trigger whose whole job is to start work on
    #: an issue that already exists (`mention`, docs/AUTOMATIONS.md §5.8), which
    #: has nothing to file. `None` when no loop is driving.
    queue_run: Callable[..., Awaitable[dict[str, Any]]] | None = None

    @property
    def params(self) -> dict[str, Any]:
        """The automation's `params:` block, verbatim."""
        return dict(self.automation.params)

    @property
    def repos(self) -> list[str]:
        """Every repo this automation covers (`repo` and/or `repos`)."""
        return self.automation.repo_names

    @property
    def repo(self) -> str:
        """The automation's primary repo — where a proposal without one is filed."""
        names = self.automation.repo_names
        return names[0] if names else ""


@runtime_checkable
class Originator(Protocol):
    """What `automations[].originator` names.

    `produce` proposes and does not write. The one documented exception is a
    trigger originator — one whose work is to start a run on an issue that
    already exists rather than to file a new one. It returns no proposals, uses
    `ctx.queue_run`, and acks on the issue itself; `mention`
    (docs/AUTOMATIONS.md §5.8) is the only such originator today, and anything
    that *files issues* must stay on the pure `produce` contract, because that
    is what keeps the loop the single writer.
    """

    name: str

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        """Propose the issues that should exist right now. Never writes to Gitea."""
        ...


__all__ = ["ON_DUPLICATE", "OriginateContext", "Originator", "Proposal"]
