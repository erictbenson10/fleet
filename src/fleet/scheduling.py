"""Shared priority policy for workflow admission, retries, reviews and displays."""
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any, Literal

Priority = Literal["low", "medium", "high", "critical"]
PRIORITIES = {"low": 0, "medium": 1, "high": 2, "critical": 3}
PRIORITY_LABEL_RANK = {f"priority:{name}": rank for name, rank in PRIORITIES.items()}
PRIORITY_FALLBACK_RANK = PRIORITIES["medium"]


def priority_label_rank(labels: Any, default: Priority = "medium") -> int:
    """Highest recognized label, or the operator's workflow default."""
    if isinstance(labels, str) or not isinstance(labels, Iterable):
        return PRIORITIES[default]
    ranks = [PRIORITY_LABEL_RANK[str(label).strip().lower()]
             for label in labels if str(label).strip().lower() in PRIORITY_LABEL_RANK]
    return max(ranks) if ranks else PRIORITIES[default]


def aged_priority(rank: int, created_at: datetime | None, *, now: datetime,
                  interval_s: int, max_steps: int) -> int:
    """Promote old work within its class; aging never grants critical urgency."""
    if rank == PRIORITIES["critical"] or not interval_s or created_at is None:
        return rank
    created_at = created_at.replace(tzinfo=UTC) if created_at.tzinfo is None else created_at
    steps = min(max_steps, max(0, int((now - created_at).total_seconds())) // interval_s)
    return min(PRIORITIES["high"], rank + steps)
