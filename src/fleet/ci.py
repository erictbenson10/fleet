"""Commit-bound CI decisions. Ambiguous failures never spend a product attempt."""

from __future__ import annotations

import re
from typing import Any

PENDING = {"pending", "queued", "waiting", "running", "in_progress", "blocked"}
INFRA = re.compile(
    r"runner.*(?:offline|lost|disconnect)|no space left|connection (?:refused|reset)|image.*pull|docker daemon"
    r"|timed out.*(?:connect|download)",
    re.I,
)
PRODUCT = re.compile(
    r"AssertionError|assert .*==|FAILED\s+\S|FAIL(?:ED)?\s+.*test|error TS\d+"
    r"|coverage.*(?:below|fail)|lint.*(?:error|fail)|[1-9]\d* (?:critical|high) vulnerabilit",
    re.I,
)


def classify_ci(status: Any, diagnostics: dict[str, Any]) -> str:
    """Return success/pending/product/infra/cancelled/unknown from all evidence."""
    states = set(status.contexts.values())
    jobs = diagnostics.get("jobs", [])
    job_states = {j.get("conclusion") or j.get("status") for j in jobs}
    if (states | job_states) & PENDING:
        return "pending"
    if diagnostics.get("errors"):
        return "unknown"
    if status.state == "success" and not (job_states - {"success", "skipped", "completed", None}):
        return "success"
    if (states | job_states) & {"cancelled", "canceled"}:
        return "cancelled"
    failed = [j for j in jobs if (j.get("conclusion") or j.get("status")) in {"failure", "error"}]
    logs = "\n".join(str(j.get("log_excerpt", "")) for j in failed)
    if INFRA.search(logs) or "error" in states:
        return "infra"
    if status.state == "failure" and PRODUCT.search(logs):
        return "product"
    return "unknown"
