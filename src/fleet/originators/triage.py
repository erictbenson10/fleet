"""`triage` — the untriaged backlog becomes fleet work (docs/AUTOMATIONS.md §5.6).

The transcript → issues half of the standup pipeline already runs on CT 106.
What was missing is the other half: an issue with no `priority:*` and no kind
label carries nothing the loop can route on, so it sits open forever. Two
producers file such issues into `cornerstone/corner` today — humans, and the
standup bots — and on 2026-09-04 the open backlog held **43** of them, 34 with
*no labels at all*.

This originator does not decide anything about them. It selects, caps and
batches: one `fleet:triage` issue listing the oldest N candidates, whose
workflow (`workflows/triage.yaml`) puts a pod in front of the rubric in
`prompts/triage.md`. The judgement is the pod's; the selection is deterministic
and testable, which is the split §2.4 exists to enforce.

Two properties are worth stating because they are the ones that bite:

- **The originator must never propose its own output.** A batch issue carries
  `fleet:triage`, has no `priority:*`, and is not in `labels.skip` — it matches
  its own predicate exactly. Every `fleet:*` label is therefore excluded, which
  also keeps triage away from `recap`, `uitest` and `release` batches.
- **A marker that outlives its batch hides work.** Selected issues are recorded
  in `fleet.origins` under `triage:<repo>#<n>` so the next firing does not
  re-batch them, and because a batch can be dropped (a pod that never ran, an
  `originate.max_proposals` overflow) the markers *expire*: after
  `params.retriage_after_h` an untriaged issue becomes a candidate again.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

#: How many issues one batch may carry. A batch is one pod's reading list: 15
#: short issues is a job it can finish inside one attempt's context, and the
#: next firing (30 minutes later) takes the next 15.
DEFAULT_MAX_BATCH = 15

#: How long a `triage:<repo>#<n>` marker suppresses an issue. Long enough that
#: a batch working through a slow queue is not re-proposed, short enough that a
#: batch which never ran does not bury its issues (a week).
DEFAULT_RETRIAGE_AFTER_H = 168

#: The label prefix that says "this issue *is* an automation's own artefact".
FLEET_LABEL_PREFIX = "fleet:"

#: corner's priority taxonomy. Carrying one is the definition of "triaged".
PRIORITY_PREFIX = "priority:"

#: `fleet.origins` key prefix for the per-issue "already batched" marker.
MARKER_PREFIX = "triage:"

#: A fenced block inside an excerpt would escape the blockquote it sits in.
FENCE = chr(96) * 3

#: How much of each issue's body the batch carries. Enough for a standup
#: follow-up (the ones measured on 2026-09-04 run 300-450 characters) without
#: pasting a design document into a 15-issue batch.
DEFAULT_EXCERPT_CHARS = 700


def _labels(issue: Any) -> set[str]:
    return {str(x) for x in (getattr(issue, "labels", None) or [])}


def _parse_ts(raw: str | None) -> datetime | None:
    """Gitea's ISO-8601 as an aware datetime, or None when it is unusable."""
    if not raw:
        return None
    text = str(raw).strip()
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _age(issue: Any, now: datetime) -> str:
    """`12d` / `4h` / `new` — how long this issue has been waiting."""
    created = _parse_ts(getattr(issue, "created_at", None))
    if created is None:
        return "?"
    delta = now - created
    if delta.days >= 1:
        return f"{delta.days}d"
    hours = int(delta.total_seconds() // 3600)
    return f"{hours}h" if hours >= 1 else "new"


def _cell(text: Any) -> str:
    """One table cell: pipes escaped so a title cannot split the row."""
    return str(text or "").replace("|", "\\|").strip()


def _excerpt(body: Any, limit: int) -> str:
    """The opening of an issue body, trimmed and marked when it was cut.

    A fence inside the excerpt would break out of the blockquote it is rendered
    in, so it is neutered rather than dropped: the pod is judging the *ask*, and
    a mangled code block is still evidence of what the issue is about.
    """
    text = str(body or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not text:
        return ""
    text = text.replace(FENCE, "'" * 3)
    if len(text) > limit:
        text = f"{text[:limit].rstrip()}… _(truncated)_"
    return text


def _sort_key(issue: Any) -> tuple[datetime, int]:
    """Oldest first, by creation. An issue with no timestamp sorts oldest.

    Deliberate: a missing `created_at` means the API shape changed or the fake
    did not set one, and the *safe* failure is triaging it early rather than
    letting it fall to the bottom of every batch forever.
    """
    created = _parse_ts(getattr(issue, "created_at", None))
    return (created or datetime.min.replace(tzinfo=UTC), int(getattr(issue, "number", 0)))


def marker_key(repo: str, number: int) -> str:
    """`triage:<repo>#<n>` — the per-issue "already batched" key (§5.6)."""
    return f"{MARKER_PREFIX}{repo}#{number}"


def batch_key(now: datetime) -> str:
    """`triage-batch:<date>:<hour>` — one batch per hour, at most.

    The cron fires twice an hour; keying on the hour means a second firing with
    fresh candidates *bumps* the existing batch instead of filing a near-empty
    duplicate the pod would have to read anyway.
    """
    return f"triage-batch:{now.date().isoformat()}:{now.hour:02d}"


@register("triage")
class TriageOriginator:
    """Batch the untriaged backlog into one issue for the triage workflow."""

    name = "triage"

    def is_candidate(
        self,
        issue: Any,
        *,
        trigger: Sequence[str],
        skip: Sequence[str],
        since: datetime | None,
        triaged: set[str],
        repo: str,
    ) -> bool:
        """The selection predicate, as one readable function (§5.6).

        Every clause is an exclusion, and each one has a reason:

        - a pull request is not work to be triaged, and Gitea returns PRs from
          `/issues` unless the caller filters them out;
        - a `priority:*` label *is* corner's definition of triaged;
        - a trigger label means the loop can already route it — labelling it
          again would only churn;
        - `labels.skip` (`status:icebox`, `blocked`, `needs-human`, `wontfix`)
          is the operator saying "not now", and triage must respect it;
        - a `fleet:*` label means the issue is an automation's own artefact;
        - a live marker means a batch already lists it.
        """
        if getattr(issue, "is_pull", False):
            return False
        labels = _labels(issue)
        if any(label.startswith(PRIORITY_PREFIX) for label in labels):
            return False
        if labels & set(trigger):
            return False
        if labels & set(skip):
            return False
        if any(label.startswith(FLEET_LABEL_PREFIX) for label in labels):
            return False
        if marker_key(repo, int(issue.number)) in triaged:
            return False
        if since is not None:
            touched = max(
                (ts for ts in (_parse_ts(getattr(issue, "created_at", None)), _parse_ts(issue.updated_at)) if ts),
                default=None,
            )
            if touched is not None and touched < since:
                return False
        return True

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        max_batch = max(1, int(ctx.params.get("max_batch", DEFAULT_MAX_BATCH)))
        retriage_after_h = max(1, int(ctx.params.get("retriage_after_h", DEFAULT_RETRIAGE_AFTER_H)))
        excerpt_chars = max(0, int(ctx.params.get("excerpt_chars", DEFAULT_EXCERPT_CHARS)))
        cutoff = ctx.now - timedelta(hours=retriage_after_h)
        trigger = [str(x) for x in (ctx.cfg.labels.trigger or [])]
        skip = [str(x) for x in (ctx.cfg.labels.skip or [])]

        triaged = await self._markers(ctx, cutoff)
        candidates: list[tuple[str, Any]] = []
        for repo in ctx.repos:
            try:
                issues = await ctx.gitea.list_issues(repo, state="open")
            except Exception as exc:  # noqa: BLE001 - one unreachable repo must not stop the others
                ctx.log.warning("triage: listing %s issues failed: %s", repo, exc)
                continue
            candidates += [
                (repo, issue)
                for issue in issues
                if self.is_candidate(issue, trigger=trigger, skip=skip, since=ctx.since, triaged=triaged, repo=repo)
            ]

        if not candidates:
            ctx.log.info("triage: nothing untriaged in %s", ", ".join(ctx.repos) or "(no repo)")
            return []

        candidates.sort(key=lambda pair: _sort_key(pair[1]))
        batch = candidates[:max_batch]
        ctx.log.info("triage: %s untriaged, batching %s", len(candidates), len(batch))

        for repo, issue in batch:
            await ctx.store.record_origin(self.name, marker_key(repo, int(issue.number)), repo, int(issue.number))

        return [
            Proposal(
                title=f"Triage batch {ctx.now.date().isoformat()} ({len(batch)} issues)",
                body=self.body(ctx, batch, waiting=len(candidates), excerpt_chars=excerpt_chars),
                labels=["fleet:triage"],
                key=batch_key(ctx.now),
                on_duplicate="ignore",
            )
        ]

    async def _markers(self, ctx: OriginateContext, cutoff: datetime) -> set[str]:
        """Live `triage:<repo>#<n>` markers. A store without the table yields none."""
        try:
            keys = await ctx.store.origin_keys(self.name, prefix=MARKER_PREFIX, newer_than=cutoff)
        except Exception as exc:  # noqa: BLE001 - a missing table must not stop the automation
            ctx.log.warning("triage: reading origin markers failed, treating none as triaged: %s", exc)
            return set()
        return set(keys)

    def body(
        self,
        ctx: OriginateContext,
        batch: Sequence[tuple[str, Any]],
        *,
        waiting: int,
        excerpt_chars: int = DEFAULT_EXCERPT_CHARS,
    ) -> str:
        """The batch issue: an index, then each issue's opening, oldest first.

        The excerpts make ordinary batches self-contained in CONTEXT.md.
        A pod can fetch an exact issue through gitea.search when a truncated
        excerpt omits information needed for classification.
        """
        lines = [
            f"{len(batch)} open issue(s) carry no `priority:*` label and no trigger label, so nothing routes them.",
            "",
            "Read each one and apply the rubric in `prompts/triage.md`: kind, priority, area, and `ui` when the",
            "deliverable is visual. Comment one line of rationale on each issue, then post the table here.",
            "",
            "| issue | title | current labels | author | age |",
            "| --- | --- | --- | --- | --- |",
        ]
        for repo, issue in batch:
            labels = ", ".join(f"`{x}`" for x in sorted(_labels(issue))) or "—"
            author = getattr(issue, "user", "") or "—"
            lines.append(
                f"| {repo}#{issue.number} | {_cell(issue.title)} | {labels} | {author} | {_age(issue, ctx.now)} |"
            )
        if waiting > len(batch):
            lines += ["", f"{waiting - len(batch)} more are waiting; the next firing takes them."]

        lines += ["", "---", "", "### What each one says"]
        for repo, issue in batch:
            lines += ["", f"**{repo}#{issue.number} — {_cell(issue.title)}**", ""]
            excerpt = _excerpt(getattr(issue, "body", ""), excerpt_chars)
            lines += [f"> {line}" if line else ">" for line in excerpt.splitlines()] or ["> _(no description)_"]
        return "\n".join(lines)


__all__ = [
    "DEFAULT_EXCERPT_CHARS",
    "DEFAULT_MAX_BATCH",
    "DEFAULT_RETRIAGE_AFTER_H",
    "MARKER_PREFIX",
    "TriageOriginator",
    "batch_key",
    "marker_key",
]
