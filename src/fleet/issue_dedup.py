"""Likely-duplicate detection for issues a pod is about to file.

The originators (`ci_failure`, `logsweep`) dedup by fingerprint against
`fleet.origins` before anything reaches the forge. The *pod* path never did:
`gitea.issue.create` and `partial` handed the title straight to
`GiteaClient.create_issue`, whose only check is an exact normalised-title
match. Measured over 2026-09-10 → 09-17 on cornerstone/corner, roughly a
quarter of the 224 agent-filed issues re-filed something already open, and on
09-17 five pods each hit one forge checkout outage in CI and each filed it
(corner#2511, #2515, #2520, #2534, with #2168 from 09-13 still open).

This module is the pure half of the gate: no I/O, no clock of its own. The
caller (`fleet.mcp_tools.gitea_ops.create_child_issue`) lists the repo's open
issues plus the ones closed in the last week, hands them here with `now`, and
refuses the call when anything comes back. Three deterministic rules, no LLM:

- **error-line** — the new body and the candidate's share the same normalised
  first error line, by the same `first_error_line` + `normalise` the
  `ci_failure` originator fingerprints with. Two pods reading the same CI log
  write the same error line whatever else they say.
- **title** — token-set Jaccard over the titles with stopwords and
  number-shaped tokens dropped, so `#2511`, a sha and a port never make or
  break a match. Jaccard ≥ 0.5 with ≥ 3 shared tokens, or one title's tokens a
  subset of the other's with ≥ 4 tokens.
- **ci-incident** — a CI-flavoured filing (labelled `area:ci`/`ci-failure`,
  or titled `CI: …`) while an open `ci-failure` issue is under 24h old is
  almost certainly the same incident, whatever the words. This rule alone
  collapses the five-for-one case above.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from fleet.originators.ci_failure import first_error_line, is_error_line, normalise

#: A closed issue stays a candidate this long after its last update. A pod
#: re-filing something fixed yesterday is the corner#2168 pattern; something
#: closed a month ago that comes back is a regression, and a new issue is right.
CLOSED_WINDOW = timedelta(days=7)

#: How fresh an open `ci-failure` issue has to be for the ci-incident rule.
CI_INCIDENT_WINDOW = timedelta(hours=24)

#: The label the `ci_failure` originator puts on what it files.
CI_INCIDENT_LABEL = "ci-failure"

#: Labels that mark a new filing as CI-flavoured.
CI_LABELS = frozenset({"area:ci", CI_INCIDENT_LABEL})

#: Most candidates one refusal lists. A pod needs the strongest few, not a page.
MAX_CANDIDATES = 5

#: Title rule thresholds. Tuned on the 09-10 → 09-17 sample: below three
#: shared tokens `fix flaky test` matched everything.
TITLE_JACCARD = 0.5
TITLE_MIN_SHARED = 3
TITLE_SUBSET_MIN = 4

#: A normalised error line shorter than this is a word, not a fingerprint.
ERROR_LINE_MIN_CHARS = 16

#: Why a candidate is listed, strongest first.
WHY_ERROR_LINE = "error-line"
WHY_TITLE = "title"
WHY_CI_INCIDENT = "ci-incident"

_SCORE = {WHY_ERROR_LINE: 3.0, WHY_TITLE: 1.0, WHY_CI_INCIDENT: 0.5}

STOPWORDS = frozenset(
    """
    a an the to of in on for and or is are was were be been being it its this that these those
    with from by as at not no when after before into than then but if so do does did has have had
    can cannot could should will would may might must still also we our i you your they their via
    vs per up out over under about across again against all any because between both during each
    few further here how just more most off once only other same some such through too until very
    what where which while who whom why
    """.split()
)

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_DIGITS_RE = re.compile(r"^\d+$")
_HEX_RE = re.compile(r"^[0-9a-f]{7,}$")
_CI_TITLE_RE = re.compile(r"^ci(?::|\s)", re.IGNORECASE)


def _field(issue: Any, name: str, default: Any = None) -> Any:
    """`issue.name` or `issue["name"]` — candidates arrive as models or dicts."""
    if isinstance(issue, Mapping):
        return issue.get(name, default)
    return getattr(issue, name, default)


def parse_ts(raw: Any) -> datetime | None:
    """An RFC-3339 stamp as Gitea returns it, as an aware datetime; `None` if unreadable."""
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def title_tokens(title: str) -> frozenset[str]:
    """The tokens a title is compared on.

    Lowercased, punctuation stripped, stopwords dropped, and every token that
    is a number, a hex run or a lone character dropped too — an issue number,
    a sha, a port and a run id are the parts of a title most likely to differ
    between two reports of one thing.
    """
    out: set[str] = set()
    for token in _TOKEN_RE.findall(title.lower()):
        if len(token) < 2 or token in STOPWORDS:
            continue
        if _DIGITS_RE.match(token) or (_HEX_RE.match(token) and any(c.isdigit() for c in token)):
            continue
        out.add(token)
    return frozenset(out)


def title_similarity(a: str, b: str) -> float:
    """Jaccard over `title_tokens`; 0.0 when either side has none."""
    ta, tb = title_tokens(a), title_tokens(b)
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


def titles_match(a: str, b: str) -> bool:
    """The title rule: enough shared tokens, or one title inside the other."""
    ta, tb = title_tokens(a), title_tokens(b)
    if not ta or not tb:
        return False
    shared = len(ta & tb)
    if shared >= TITLE_MIN_SHARED and shared / len(ta | tb) >= TITLE_JACCARD:
        return True
    smaller, larger = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return len(smaller) >= TITLE_SUBSET_MIN and smaller <= larger


def error_signature(body: str) -> str:
    """The normalised first error line of a body, or `""` when it has none.

    Only a line `is_error_line` picks on its merits counts: `first_error_line`
    falls back to the last non-empty line, and two bodies that end in the
    same sign-off are not the same bug.
    """
    line, _ = first_error_line(body.splitlines())
    if not line or not is_error_line(line):
        return ""
    signature = normalise(line)
    return signature if len(signature) >= ERROR_LINE_MIN_CHARS else ""


def is_ci_filing(title: str, labels: Iterable[str]) -> bool:
    """Whether a new filing is CI-flavoured enough for the ci-incident rule."""
    if any(str(label) in CI_LABELS for label in labels):
        return True
    return bool(_CI_TITLE_RE.match(title.strip()))


def _in_window(issue: Any, now: datetime) -> bool:
    """Open issues always; closed ones only while their last update is under a week old."""
    if str(_field(issue, "state", "open")) != "closed":
        return True
    stamp = parse_ts(_field(issue, "updated_at") or _field(issue, "created_at"))
    return stamp is not None and now - stamp <= CLOSED_WINDOW


def find_duplicates(
    title: str,
    body: str,
    labels: Sequence[str],
    issues: Iterable[Any],
    *,
    now: datetime,
    exclude: Iterable[int] = (),
) -> list[dict[str, Any]]:
    """Up to `MAX_CANDIDATES` likely duplicates of (`title`, `body`) among `issues`.

    `issues` is whatever the client listed — open ones and recently closed
    ones, as `fleet.gitea.Issue` or plain dicts. Pull requests and the numbers
    in `exclude` (the run's own issue: a child split out of it is not its
    duplicate) are skipped. Each hit is `{number, title, state, labels,
    created_at, why}` with `why` the strongest rule that fired, strongest first.
    """
    skip = {int(n) for n in exclude}
    signature = error_signature(body)
    ci_filing = is_ci_filing(title, labels)
    hits: list[tuple[float, datetime, dict[str, Any]]] = []
    for issue in issues:
        number = _field(issue, "number")
        if number is None or int(number) in skip or _field(issue, "is_pull", False):
            continue
        if not _in_window(issue, now):
            continue
        state = str(_field(issue, "state", "open"))
        their_labels = [str(x) for x in (_field(issue, "labels") or [])]
        their_title = str(_field(issue, "title") or "")
        created = parse_ts(_field(issue, "created_at"))

        why: str | None = None
        score = 0.0
        if signature and error_signature(str(_field(issue, "body") or "")) == signature:
            why, score = WHY_ERROR_LINE, _SCORE[WHY_ERROR_LINE]
        elif titles_match(title, their_title):
            why, score = WHY_TITLE, _SCORE[WHY_TITLE] + title_similarity(title, their_title)
        elif (
            ci_filing
            and state == "open"
            and CI_INCIDENT_LABEL in their_labels
            and created is not None
            and timedelta(0) <= now - created <= CI_INCIDENT_WINDOW
        ):
            why, score = WHY_CI_INCIDENT, _SCORE[WHY_CI_INCIDENT]
        if why is None:
            continue
        hits.append(
            (
                score,
                created or datetime.min.replace(tzinfo=UTC),
                {
                    "number": int(number),
                    "title": their_title,
                    "state": state,
                    "labels": their_labels,
                    "created_at": str(_field(issue, "created_at") or ""),
                    "why": why,
                },
            )
        )
    # Strongest first; among equals, the newest (the one most likely still being worked).
    hits.sort(key=lambda h: (-h[0], -h[1].timestamp()))
    return [h[2] for h in hits[:MAX_CANDIDATES]]


def age_label(created_at: str, now: datetime) -> str:
    """`2h` / `3d` / `?` — how old a candidate is, for the refusal text."""
    stamp = parse_ts(created_at)
    if stamp is None:
        return "?"
    seconds = max(0.0, (now - stamp).total_seconds())
    if seconds < 3600:
        return f"{int(seconds // 60)}m"
    if seconds < 86400:
        return f"{int(seconds // 3600)}h"
    return f"{int(seconds // 86400)}d"


def _short(title: str, limit: int = 60) -> str:
    title = title.strip()
    return title if len(title) <= limit else title[: limit - 1].rstrip() + "…"


def describe(candidates: Sequence[Mapping[str, Any]], now: datetime) -> str:
    """`#2511 "CI runners lose forge connectivity…" (ci-incident, open, 2h), …`."""
    return ", ".join(
        f'#{c["number"]} "{_short(str(c["title"]))}" ({c["why"]}, {c["state"]}, {age_label(str(c["created_at"]), now)})'
        for c in candidates
    )


def override_footer(candidates: Sequence[Mapping[str, Any]], reason: str) -> str:
    """The audit line appended to an issue filed over the gate's objection."""
    named = ", ".join(f"#{c['number']}" for c in candidates)
    return f"<sub>Checked against {named} before filing — not a duplicate: {reason.strip()}</sub>"


__all__ = [
    "CI_INCIDENT_LABEL",
    "CI_INCIDENT_WINDOW",
    "CI_LABELS",
    "CLOSED_WINDOW",
    "MAX_CANDIDATES",
    "WHY_CI_INCIDENT",
    "WHY_ERROR_LINE",
    "WHY_TITLE",
    "age_label",
    "describe",
    "error_signature",
    "find_duplicates",
    "is_ci_filing",
    "override_footer",
    "parse_ts",
    "title_similarity",
    "title_tokens",
    "titles_match",
]
