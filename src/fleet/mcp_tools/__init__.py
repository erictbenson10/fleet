"""The fleet-mcp tool implementations, one module per family (spec §6).

`HANDLERS` is the single registry the dispatcher looks tools up in, and its keys
are exactly the allowlist keys used in `attempts.policy.tools`. Keeping the
registry here (rather than in `context.py`) keeps the dependency arrow one-way:
handlers import the context, never the reverse.
"""

from __future__ import annotations

from fleet.mcp_tools import (
    advice_ops,
    browser_ops,
    coord_ops,
    exec_ops,
    flow_ops,
    git_ops,
    gitea_ops,
    ledger_ops,
    loki_ops,
    plan_ops,
    review_ops,
    uitest_ops,
)
from fleet.mcp_tools.context import (
    ANSWER_POLL_S,
    DEFAULT_CMD_TIMEOUT_S,
    MAX_CHILD_ISSUES,
    CmdResult,
    FenceError,
    GiteaLike,
    Handler,
    ToolContext,
    ToolError,
    fence_hit,
)
from fleet.mcp_tools.coord_ops import globs_overlap
from fleet.mcp_tools.git_ops import has_closes, strip_closes

#: tool name -> handler. The order mirrors the §6 table.
HANDLERS: dict[str, Handler] = {
    **git_ops.HANDLERS,
    **gitea_ops.HANDLERS,
    **exec_ops.HANDLERS,
    **browser_ops.HANDLERS,
    **flow_ops.HANDLERS,
    **coord_ops.HANDLERS,
    **advice_ops.HANDLERS,
    **review_ops.HANDLERS,
    **plan_ops.HANDLERS,
    **ledger_ops.HANDLERS,
    **uitest_ops.HANDLERS,

    **loki_ops.HANDLERS,
}

#: Every tool name, for `fleet-mcp --selftest` and for a default policy allowlist.
TOOL_NAMES: tuple[str, ...] = tuple(HANDLERS)

__all__ = [
    "ANSWER_POLL_S",
    "DEFAULT_CMD_TIMEOUT_S",
    "HANDLERS",
    "MAX_CHILD_ISSUES",
    "TOOL_NAMES",
    "CmdResult",
    "FenceError",
    "GiteaLike",
    "Handler",
    "ToolContext",
    "ToolError",
    "fence_hit",
    "globs_overlap",
    "has_closes",
    "strip_closes",
]
