"""Named checks a `validate` stage runs over an extract run's artifact (#222).

A code workflow's `verify` stage checks *evidence the pod recorded*: the pod
says "tests-red-green" and the loop believes it, because a pod that lies about
a test it did not run is caught by CI and the critic. An extract run has
neither. Nothing downstream re-reads the document, so the only thing standing
between a hallucinated `service_amps` and corner's golden tables is a check
fleet runs itself, over the bytes the pod produced — which is why gates live
here and not in the entrypoint that wrote the file.

Every gate takes the artifact and returns a `GateResult`. They are pure and
synchronous: an artifact is a directory of small files, the whole set runs in
milliseconds, and a gate that needed the network would be a gate that can fail
for reasons that have nothing to do with the facts.

The artifact contract (corner #1745 / #1702) is::

    <artifact>/facts.json     {"subject": {...}, "facts": [fact, ...]}
    <artifact>/pages/<n>.txt  the text layer of page <n>, written by `render`
    <artifact>/scoreboard.json  optional; written only when labels exist
    <artifact>/usage.json     the model spend the extract stage actually made,
                              summed by the entrypoint and read back by the runner
                              to bill the attempt (#305). Optional: a render-only
                              artifact, or an entrypoint that has not started the
                              model calls yet, writes none and the attempt bills 0.

    fact = {
      "field": "service_amps",       # what was extracted
      "value": 200,                  # the value itself
      "page_ref": "12",              # which page it came from
      "evidence": "SERVICE: 200A",   # the span of page text it came from
      "evidence_bbox": [...],        # optional
      "confidence": 0.91,            # optional
      "extractor": "llm_vision",     # optional provenance
    }

A gate reads what it needs and *passes with a warning* when the artifact does
not carry it — an entrypoint that has not started writing page text yet must
not be reported as producing untrustworthy facts. `ok` is the verdict; `warned`
says the gate could not do its whole job, and the detail says why.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

#: The file whose presence makes an extract attempt a success.
FACTS_NAME = "facts.json"
#: Per-page text laid down by the `render` stage; `evidence-in-text` reads it.
PAGES_DIRNAME = "pages"
#: Written by the `score` stage's precursor in corner when labels exist. Optional
#: in slice 1: nothing here requires it, and `data-shaped` lists it as optional.
SCOREBOARD_NAME = "scoreboard.json"

#: Fields whose numeric value is checked by `plausible-ranges`, as
#: `field -> (low, high)`, both inclusive. Seeded with the fields
#: cornerstone/fleet#222's acceptance test names, plus the obvious neighbours.
#: A field that is not listed is **not** checked — the gate's job is to catch a
#: decimal point in the wrong place, not to become a second schema. Widen or add
#: entries here as corner's fact vocabulary grows; every one of them is a
#: default an operator may need to argue with.
PLAUSIBLE_RANGES: dict[str, tuple[float, float]] = {
    "service_amps": (1, 6000),
    "service_volts": (100, 1000),
    "stories": (1, 200),
    "year_built": (1800, 2100),
    "building_sqft": (1, 10_000_000),
    "unit_count": (1, 10_000),
    # corner's own vocabulary (`ingest/lib/plan_attributes.py::ATTRIBUTES`, #1745):
    # the names a real plan-extract artifact carries. Same bounds as the generic
    # entries above where the meaning is the same.
    "electrical_service_amps": (1, 6000),
    "electrical_service_volts": (100, 1000),
    "total_sqft": (1, 10_000_000),
    "suite_sqft": (1, 10_000_000),
    "scope_area_sqft": (1, 10_000_000),
    "clear_height_ft": (6, 120),
    "ceiling_height_ft": (6, 120),
    "building_height_ft": (6, 1000),
    "occupancy_load": (1, 100_000),
    "overhead_doors": (0, 500),
    "dock_high_doors": (0, 500),
    "drive_in_doors": (0, 500),
}

#: What `no-derived-numbers` treats as a number inside a value or an evidence
#: span. Commas and a decimal point are part of the number; a leading sign is
#: not, because "-200" and "200" cite the same characters on the page.
_NUMBER_RE = re.compile(r"\d[\d,]*(?:\.\d+)?")


@dataclass(frozen=True)
class GateResult:
    """One named check's verdict over one artifact."""

    name: str
    ok: bool
    detail: str = ""
    #: The gate ran but could not check everything it exists to check (the
    #: artifact does not carry page text, say). Passing, and worth saying.
    warned: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {"name": self.name, "ok": self.ok, "detail": self.detail, "warned": self.warned}


@dataclass
class Artifact:
    """An artifact directory, read once and handed to every gate.

    Reading is deliberately forgiving and never raises: a malformed
    `facts.json` is a *finding* (the `schema` gate says so, with the parse
    error), not an exception that takes the run's classification with it.
    """

    path: Path
    facts: list[dict[str, Any]] = field(default_factory=list)
    subject: dict[str, Any] = field(default_factory=dict)
    #: Parse/shape error found while loading, or "" when the file read cleanly.
    error: str = ""
    #: False when there is no `facts.json` at all.
    present: bool = False

    @classmethod
    def load(cls, path: str | Path) -> Artifact:
        p = Path(path)
        art = cls(path=p)
        facts_file = p / FACTS_NAME
        if not facts_file.exists():
            art.error = f"{FACTS_NAME} is missing from {p}"
            return art
        art.present = True
        try:
            raw = json.loads(facts_file.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            art.error = f"{FACTS_NAME} is not readable JSON: {exc}"
            return art
        # Two shapes are accepted: the documented object, and a bare list of
        # facts. The bare list is what a first-cut entrypoint emits, and
        # rejecting it would fail the run for a wrapper, not for its content.
        if isinstance(raw, list):
            items: Any = raw
        elif isinstance(raw, Mapping):
            art.subject = dict(raw.get("subject") or {})
            items = raw.get("facts")
        else:
            art.error = f"{FACTS_NAME} must be an object or a list, not {type(raw).__name__}"
            return art
        if not isinstance(items, list):
            art.error = f"{FACTS_NAME} has no `facts` list"
            return art
        art.facts = [dict(f) for f in items if isinstance(f, Mapping)]
        if len(art.facts) != len(items):
            art.error = f"{FACTS_NAME}: {len(items) - len(art.facts)} fact entries are not objects"
        return art

    def page_text(self, page_ref: Any) -> str | None:
        """The text layer of one page, or None when the artifact has none."""
        ref = str(page_ref or "").strip()
        if not ref:
            return None
        pages = self.path / PAGES_DIRNAME
        for candidate in (pages / f"{ref}.txt", pages / ref, pages / f"page-{ref}.txt"):
            if candidate.is_file():
                try:
                    return candidate.read_text(encoding="utf-8", errors="replace")
                except OSError:
                    return None
        return None

    @property
    def has_page_text(self) -> bool:
        return (self.path / PAGES_DIRNAME).is_dir() and any((self.path / PAGES_DIRNAME).glob("*"))


Gate = Callable[[Artifact], GateResult]


def _norm(text: str) -> str:
    """Collapse whitespace and case, so a quoted span still matches a PDF's text.

    A text layer wraps where the page wraps; a model quoting `SERVICE: 200A`
    off a line that reads `SERVICE:\\n200A` is citing the page correctly and
    must not be failed for the newline.
    """
    return re.sub(r"\s+", " ", str(text or "")).strip().casefold()


def _numbers(text: Any) -> list[Decimal]:
    # JSON may serialize a quoted 16.0 as 16. Compare exact decimal literals,
    # without float rounding, substring matches or arithmetic derivations.
    return [Decimal(m.group(0).replace(",", "")) for m in _NUMBER_RE.finditer(str(text))]


def gate_schema(art: Artifact) -> GateResult:
    """`facts.json` exists, parses, and every fact carries field + value.

    The floor. Everything else assumes it passed.
    """
    if not art.present or art.error:
        return GateResult("schema", False, art.error or f"{FACTS_NAME} is missing")
    if not art.facts:
        return GateResult("schema", False, f"{FACTS_NAME} contains no facts")
    bad = [
        f"#{i}: {'no field' if not f.get('field') else 'no value'}"
        for i, f in enumerate(art.facts)
        if not str(f.get("field") or "").strip() or f.get("value") in (None, "")
    ]
    if bad:
        return GateResult("schema", False, f"{len(bad)} malformed facts: {', '.join(bad[:5])}")
    return GateResult("schema", True, f"{len(art.facts)} facts")


def gate_citations_complete(art: Artifact) -> GateResult:
    """Every fact names the page it came from and quotes the span it came from.

    An uncited fact is indistinguishable from a guess, and the whole point of
    the artifact contract is that a human can go and look.
    """
    missing = [
        f"{f.get('field')} ({'no page_ref' if not str(f.get('page_ref') or '').strip() else 'no evidence'})"
        for f in art.facts
        if not str(f.get("page_ref") or "").strip() or not str(f.get("evidence") or "").strip()
    ]
    if missing:
        return GateResult("citations-complete", False, f"{len(missing)} uncited: {', '.join(missing[:5])}")
    return GateResult("citations-complete", True, f"{len(art.facts)} facts cited")


def gate_evidence_in_text(art: Artifact) -> GateResult:
    """Each fact's quoted evidence really appears on the page it cites.

    This is the hallucination gate: a model that invents a value usually
    invents the sentence it came from too, and that sentence is not in the
    page's text layer. Passes with a warning when the artifact carries no page
    text — a `render` stage that has not started writing it yet is not evidence
    of a bad extraction.
    """
    if not art.has_page_text:
        return GateResult(
            "evidence-in-text",
            True,
            f"no {PAGES_DIRNAME}/ text layer in the artifact; evidence spans were not verified",
            warned=True,
        )
    unverifiable: list[str] = []
    absent: list[str] = []
    for f in art.facts:
        evidence = str(f.get("evidence") or "")
        text = art.page_text(f.get("page_ref"))
        if not evidence or text is None:
            unverifiable.append(str(f.get("field")))
            continue
        if _norm(evidence) not in _norm(text):
            absent.append(f"{f.get('field')} on page {f.get('page_ref')}")
    if absent:
        return GateResult("evidence-in-text", False, f"{len(absent)} not on the cited page: {', '.join(absent[:5])}")
    if unverifiable:
        return GateResult(
            "evidence-in-text",
            True,
            f"{len(unverifiable)} facts had no page text to check against: {', '.join(unverifiable[:5])}",
            warned=True,
        )
    return GateResult("evidence-in-text", True, f"{len(art.facts)} spans found on their cited pages")


def gate_plausible_ranges(art: Artifact) -> GateResult:
    """Numeric values sit inside `PLAUSIBLE_RANGES` for the fields we know.

    Unlisted fields pass: this catches an order of magnitude, not a typo.
    """
    out_of_range: list[str] = []
    checked = 0
    for f in art.facts:
        bounds = PLAUSIBLE_RANGES.get(str(f.get("field") or ""))
        if bounds is None:
            continue
        try:
            value = float(str(f.get("value")).replace(",", "").strip().rstrip("Aa Vv"))
        except (TypeError, ValueError):
            # A non-numeric value for a field we have a *numeric* range for is
            # itself the finding: `service_amps: "two hundred"` is not a fact
            # anything downstream can store.
            out_of_range.append(f"{f.get('field')}={f.get('value')!r} is not a number")
            continue
        checked += 1
        low, high = bounds
        if not low <= value <= high:
            out_of_range.append(f"{f.get('field')}={value:g} outside [{low:g}, {high:g}]")
    if out_of_range:
        return GateResult("plausible-ranges", False, "; ".join(out_of_range[:5]))
    if not checked:
        return GateResult("plausible-ranges", True, "no fact used a field with a declared range", warned=True)
    return GateResult("plausible-ranges", True, f"{checked} numeric facts in range")


def gate_no_derived_numbers(art: Artifact) -> GateResult:
    """A numeric value must occur as an equal literal in the evidence it cites.

    Extraction reads numbers off a page; it does not compute them. A
    `building_sqft` the model reached by multiplying two dimensions is a
    *derivation*, it has no citation that supports it, and downstream it is
    indistinguishable from a measured value. Facts with no evidence span are
    left to `citations-complete`, which is the gate that owns that failure.
    """
    derived: list[str] = []
    checked = 0
    for f in art.facts:
        value_numbers = _numbers(f.get("value"))
        evidence = str(f.get("evidence") or "")
        if not value_numbers or not evidence:
            continue
        checked += 1
        present = set(_numbers(evidence))
        missing = [n for n in value_numbers if n not in present]
        if missing:
            derived.append(f"{f.get('field')}={f.get('value')!r} (not in its evidence)")
    if derived:
        return GateResult("no-derived-numbers", False, "; ".join(derived[:5]))
    if not checked:
        return GateResult("no-derived-numbers", True, "no numeric facts to check", warned=True)
    return GateResult("no-derived-numbers", True, f"{checked} numeric facts quote their own number")


#: Every gate a `validate` stage may name. A stage naming a gate that is not
#: here fails loudly rather than silently passing — an unknown gate in a
#: workflow file means the check the author asked for is not running, and a
#: check that silently does not run is worse than no check at all.
GATES: dict[str, Gate] = {
    "schema": gate_schema,
    "citations-complete": gate_citations_complete,
    "evidence-in-text": gate_evidence_in_text,
    "plausible-ranges": gate_plausible_ranges,
    "no-derived-numbers": gate_no_derived_numbers,
}


def run_gates(names: Sequence[str] | Iterable[str], artifact_path: str | Path) -> list[GateResult]:
    """Run the named gates over one artifact directory, in declared order.

    Every named gate runs, whichever of them fail: a park that reports only the
    first failure leaves the operator (and corner's `extraction_error`) one
    finding, with no idea whether the other four would have fired too
    (cornerstone/fleet#304 — run 2333 named one of five). A failing `schema` is
    no reason to skip the rest either: they read the facts list, and on an
    empty one they *pass*, `warned` where they could not check — so the schema
    failure stays the only failure, and the warnings now say why the rest
    verified nothing.
    """
    art = Artifact.load(artifact_path)
    results: list[GateResult] = []
    for name in names:
        gate = GATES.get(str(name))
        if gate is None:
            results.append(GateResult(str(name), False, f"unknown gate; this fleet has: {', '.join(sorted(GATES))}"))
            continue
        results.append(gate(art))
    return results


def failed(results: Sequence[GateResult]) -> GateResult | None:
    """The first gate that failed, or None when they all passed."""
    return next((r for r in results if not r.ok), None)


def failures(results: Sequence[GateResult]) -> list[GateResult]:
    """Every gate that failed, in declared order — all of them, not just the first."""
    return [r for r in results if not r.ok]


__all__ = [
    "FACTS_NAME",
    "GATES",
    "PAGES_DIRNAME",
    "PLAUSIBLE_RANGES",
    "SCOREBOARD_NAME",
    "Artifact",
    "Gate",
    "GateResult",
    "failed",
    "failures",
    "run_gates",
]
