"""The critic's findings, parsed into a spec the next fix attempt is held to (#198).

A held review already contains everything the next attempt needs; until now the
pod was handed the comment as prose ("the reviewer's hold comment if there is
one") and left to find the work in it. In the 2026-09-06 corner sweep the ten
held PRs were recovered at roughly one focused agent-hour each *because* the
fixer got the findings verbatim as its spec and had to map finding → change in
its report. This module is that shape, in code.

The contract is `prompts/critic.md`'s review output (fleet#197):

    Findings:
    - [BLOCKING] client/src/x.tsx:42 — the button is rendered twice
    - [WARN] mcp/tools/foo.py — the error path is swallowed
    - [NIT] naming

Everything about the parse is deliberately tolerant, because the critic is a
language model and the prompt that shapes it is being written in parallel: the
bullet is optional, so are the numbering, the bolding, the location and the
separator; `WARNING` reads as `WARN`; the severity may be lower case. A comment
with no line the parser recognises is not an error — `render_section` falls back
to the verdict verbatim, which is exactly what the pod used to get.

Only **located** `BLOCKING` findings gate (`unaddressed`). A finding with no
`file:line` cannot be checked for mechanically without matching on prose, and a
gate that fails on a paraphrase would teach pods to quote rather than to fix.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

#: The three severities of the review contract, worst first.
BLOCKING = "BLOCKING"
WARN = "WARN"
NIT = "NIT"
SEVERITIES = (BLOCKING, WARN, NIT)

#: `[BLOCKING]` … at the head of a line, after an optional bullet or number and
#: optional bold markers. The rest of the line is handed to `_LOCATION_RE`.
_FINDING_RE = re.compile(
    r"^\s{0,8}(?:[-*+]\s+|\d{1,3}[.)]\s+)?\**\[\s*(?P<severity>BLOCKING|WARNING|WARN|NIT)\s*\]\**[:\s]\s*(?P<body>.*)$",
    re.IGNORECASE,
)

#: A location at the head of the body: `path/to/file.ext`, `file.ext:42`,
#: `file.ext:42:9`, or any token containing a `/`. Anything else is prose, and
#: the finding is recorded without a location rather than with a wrong one.
_LOCATION_RE = re.compile(
    r"^(?P<loc>(?:[^\s,;:—–`]*/)?[^\s,;:—–`]+\.[A-Za-z0-9_+-]+(?::\d+(?:[:-]\d+)?)?|[^\s,;—–`]*/[^\s,;—–`]*)"
    r"(?=$|[\s,;:—–])"
)

#: The separator between the location and the text — em dash, en dash, hyphen
#: or colon, with or without spaces.
_SEPARATOR_RE = re.compile(r"^\s*[—–:-]\s*")


@dataclass(frozen=True)
class Finding:
    """One `[SEVERITY] file:line — text` line of a review."""

    severity: str
    location: str
    text: str
    raw: str

    @property
    def blocking(self) -> bool:
        return self.severity == BLOCKING

    def as_line(self) -> str:
        where = f"`{self.location}` — " if self.location else ""
        return f"[{self.severity}] {where}{self.text}".rstrip(" —")


def _severity(word: str) -> str:
    upper = word.upper()
    return WARN if upper == "WARNING" else upper


def parse_findings(text: str | None) -> list[Finding]:
    """Every finding line in a review comment, in the order the critic wrote them."""
    out: list[Finding] = []
    for line in (text or "").splitlines():
        match = _FINDING_RE.match(line)
        if match is None:
            continue
        body = (match.group("body") or "").strip()
        location = ""
        loc_match = _LOCATION_RE.match(body)
        if loc_match is not None:
            location = loc_match.group("loc").strip("`")
            body = body[loc_match.end() :]
        body = _SEPARATOR_RE.sub("", body).strip().strip("`").strip()
        out.append(Finding(severity=_severity(match.group("severity")), location=location, text=body, raw=line.strip()))
    return out


def blocking(findings: list[Finding]) -> list[Finding]:
    """The findings that must be fixed before the change can merge."""
    return [f for f in findings if f.blocking]


def _candidates(location: str) -> list[str]:
    """The forms of a location a report may legitimately use.

    `client/src/x.tsx:42` is referenced by the whole string, by the path without
    the line, and by the bare file name — a pod that says "x.tsx:42: rendered
    once now" has named the finding as clearly as one that repeats the path.
    """
    forms = [location]
    path = location.split(":", 1)[0]
    forms.append(path)
    forms.append(path.rsplit("/", 1)[-1])
    return [f for f in dict.fromkeys(forms) if f]


def references(report: str | None, finding: Finding) -> bool:
    """Does `report` name this finding by its location?"""
    if not finding.location:
        return True
    text = report or ""
    return any(form in text for form in _candidates(finding.location))


def unaddressed(findings: list[Finding], report: str | None) -> list[Finding]:
    """Located `BLOCKING` findings the report never names — what the gate fails on."""
    return [f for f in blocking(findings) if f.location and not references(report, f)]


#: Where a findings section came from, for the `CONTEXT.md` header line.
SOURCE_REVIEW = "the held review"
SOURCE_HUMAN = "a human's hold comment"

#: What the pod is told to produce, quoted in `CONTEXT.md` so the requirement
#: and the gate that enforces it are one sentence apart.
REQUIREMENT = (
    "Every `[BLOCKING]` finding below must be fixed or answered in this attempt. "
    "Your final message (it becomes the PR body) must contain a **finding → change** "
    "table: one row per finding, naming the file:line from the finding and the change "
    "you made — or why the finding is wrong. A finding you neither fix nor name fails "
    "the verify gate and burns the attempt."
)


def render_section(text: str | None, *, source: str = SOURCE_REVIEW) -> list[str]:
    """The `## Findings to address` block for `CONTEXT.md`, as markdown lines.

    Returns `[]` for an empty hold. When nothing parses as a finding the block
    still renders, carrying the comment verbatim — a critic that wrote prose has
    still said what is wrong, and losing it would be worse than not parsing it.
    """
    body = (text or "").strip()
    if not body:
        return []
    lines = ["## Findings to address", "", f"From {source}. {REQUIREMENT}", ""]
    found = parse_findings(body)
    if found:
        lines += [f"{i}. {f.as_line()}" for i, f in enumerate(found, start=1)]
        gated = [f for f in blocking(found) if f.location]
        if gated:
            lines += [
                "",
                "Gated (the verify step checks your report names each one): "
                + ", ".join(f"`{f.location}`" for f in gated),
            ]
    else:
        lines += ["_No `[SEVERITY] file:line` lines were found; the review verbatim:_", "", body]
    lines.append("")
    return lines
