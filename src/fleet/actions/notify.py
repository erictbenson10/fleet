"""`notify.recap` — put the morning brief on the operator's phone (AUTOMATIONS.md §5.3).

The recap pod's whole output is a comment. Nobody reads a Gitea comment at
07:00, so the `notify` stage — declared before `close` in `workflows/recap.yaml`
— lifts the top of that comment onto ntfy `topic_alerts`. It reads the comment
back from Gitea rather than from the pod's final message on purpose: the alert
then says exactly what the issue says, and an alert that disagrees with the
record is worse than no alert.
"""

from __future__ import annotations

import logging
import re
from typing import Any

from fleet.actions import register

log = logging.getLogger("fleet.actions.notify")

#: How much of the brief the phone gets. The rest is one tap away on the issue.
RECAP_ALERT_LINES = 10

#: Bookkeeping the loop writes into comment bodies; never part of a brief.
_MARKER_RE = re.compile(r"^\s*<!--.*?-->\s*$")


def brief_head(body: str, lines: int = RECAP_ALERT_LINES) -> str:
    """The first `lines` meaningful lines of a comment body."""
    kept: list[str] = []
    for raw in (body or "").splitlines():
        if _MARKER_RE.match(raw) or not raw.strip():
            continue
        kept.append(raw.rstrip())
        if len(kept) >= lines:
            break
    return "\n".join(kept)


def _is_report(body: str) -> bool:
    """A comment the pod wrote, not one the loop wrote about the run."""
    if "<!-- fleet:outcome" in body:
        return False
    return bool(brief_head(body, 1))


async def _latest_report(gitea: Any, repo: str, issue: int) -> str | None:
    comments = await gitea.list_comments(repo, issue)
    for comment in reversed(list(comments)):
        if _is_report(comment.body):
            return comment.body
    return None


@register("notify.recap")
async def notify_recap(rec: Any, run: Any, attempt: Any, params: dict[str, Any] | None = None) -> tuple[bool, str]:
    """Alert the first `lines` lines of the brief the pod posted.

    **Always returns ok.** `_stage_run` parks a run whose action fails, and a
    recap whose brief is on the issue and has already passed `report-posted` is
    not an unverified change — the phone is the delivery, not the deliverable.
    What went wrong is in the `detail`, which lands on the `evidence` event and
    reads on the panel; parking the day's issue over a 502 from ntfy would put
    a `review:held` label on the one run nobody needs to review.
    """
    lines = int((params or {}).get("lines") or RECAP_ALERT_LINES)
    try:
        body = await _latest_report(rec.gitea, run.repo, run.issue)
    except Exception as exc:  # noqa: BLE001 - an alert must never take the loop down
        log.warning("recap alert: could not read %s#%s: %s", run.repo, run.issue, exc)
        return True, f"not alerted: could not read the recap comment ({exc})"
    if not body:
        log.info("recap alert: no report comment on %s#%s", run.repo, run.issue)
        return True, "not alerted: no report comment on the recap issue"
    head = brief_head(body, lines)
    sent = await rec.notifier.alert(head, title="fleet recap")
    return True, f"{'alerted' if sent else 'logged (ntfy disabled)'} {len(head.splitlines())} lines"


__all__ = ["RECAP_ALERT_LINES", "brief_head", "notify_recap"]
