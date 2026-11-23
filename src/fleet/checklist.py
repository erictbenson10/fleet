"""The pre-open checklist gates (cornerstone/fleet#201).

`tests-red-green`, `build-log` and `screenshot` are *recorded* evidence: a tool
ran, and the fact that it ran is an event in the ledger. The gates in this
module are the other kind — they are **derived from the diff itself**, because
the failures they exist to stop leave no tool call behind:

* corner#1541 typed ~35 NAICS leaves and 90+ SIC rows from memory and tested
  the table against itself. Nothing was missing from the ledger; the table was
  simply invented. → `sourced-data`.
* corner#1553 invented a 10% vacancy and a $10/sq ft opex default and thereby
  changed the product's definition of breakeven. Nobody was asked. →
  `ask-before-policy`.
* corner#1547 and corner#1497 shipped UI flows nobody clicked once. → the
  `real-run` evidence kind (recorded by `real.run` / `browser.screenshot`, see
  `mcp_tools.exec_ops`), required by the `ui`, `api` and `feature` classes.
* corner#1474 and corner#1484 opened PRs whose body was a transcript fragment
  ("Let me check the remaining pieces…"). → `pr-body`.
* corner#1470 and corner#1485 were byte-identical to already-merged PRs left
  open. → `supersede`.
* several scoring/financial changes shipped with their thresholds only in the
  code. → `algorithm-doc`.

Everything here is a pure function over a `GateInput`, so a gate can be tested
against a fixture attempt without a workspace, a pod or a Gitea. The reconcile
loop builds the input (`Reconcile._gate_input`), runs the checks the route and
the workflow ask for, and records a passing check as ordinary `evidence` — so
the merge stage's re-check reads them exactly like any other evidence name and
an attempt that never ran the check fails closed.

The heuristics are deliberately coarse and deliberately *low* precision on the
safe side: a gate that fires on an honest change costs one `ask` or one data
file, and a gate that never fires costs a merged invention.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

#: Evidence kind: the changed feature was invoked once, for real, and its
#: output recorded. Not a test — the thing itself.
EV_REAL_RUN = "real-run"

#: The derived gates. These names go in a workflow stage's `gates:` list and in
#: `change_classes.*.evidence` exactly like the recorded evidence kinds.
GATE_SOURCED_DATA = "sourced-data"
GATE_ASK_BEFORE_POLICY = "ask-before-policy"
GATE_ALGORITHM_DOC = "algorithm-doc"
GATE_SUPERSEDE = "supersede"
GATE_PR_BODY = "pr-body"

#: Source files a gate reads as code.
CODE_SUFFIXES = (".py", ".ts", ".tsx", ".js", ".jsx", ".mjs")
#: Suffixes that make a file a committed data table rather than a module.
DATA_SUFFIXES = (".csv", ".tsv", ".json", ".yaml", ".yml", ".jsonl", ".txt", ".ndjson")

#: How many code→label literal pairs make a module "a table of external codes".
#: 20 is well above what a normal module carries in passing (an enum, a small
#: mapping of internal states) and well below the 35/90 rows of corner#1541.
CODE_TABLE_MIN_PAIRS = 20


def _is_test_path(path: str) -> bool:
    p = path.replace("\\", "/").lower()
    return (
        "/tests/" in f"/{p}"
        or p.startswith("tests/")
        or "/test_" in f"/{p}"
        or p.rsplit("/", 1)[-1].startswith("test_")
        or ".test." in p
        or ".spec." in p
        or "__tests__" in p
    )


def _is_code_path(path: str) -> bool:
    return path.lower().endswith(CODE_SUFFIXES)


def _is_data_path(path: str) -> bool:
    p = path.replace("\\", "/").lower()
    return p.endswith(DATA_SUFFIXES) and ("data/" in f"/{p}".replace("//", "/") or "/data/" in f"/{p}")


@dataclass(frozen=True)
class ChangeSet:
    """What one attempt changed, in the only three shapes the gates read.

    `text` is the *post-change* content of each changed file and `added` its
    added lines; a gate that asks "did they introduce this" reads `added`, and
    one that asks "does the tree now contain this" reads `text`. Deleted files
    appear in `paths` with no entry in either.
    """

    paths: tuple[str, ...] = ()
    text: Mapping[str, str] = field(default_factory=dict)
    added: Mapping[str, tuple[str, ...]] = field(default_factory=dict)

    def code_paths(self, *, include_tests: bool = False) -> list[str]:
        return [p for p in self.paths if _is_code_path(p) and (include_tests or not _is_test_path(p))]

    def test_paths(self) -> list[str]:
        return [p for p in self.paths if _is_test_path(p)]

    def data_paths(self) -> list[str]:
        return [p for p in self.paths if _is_data_path(p)]


@dataclass(frozen=True)
class GateInput:
    """Everything the derived gates are allowed to look at.

    Deliberately small: a gate that needs a network call or a live workspace is
    a gate that cannot be re-checked at merge time, and the merge re-check is
    what stops an attempt from passing verify and then rewriting history.
    """

    changes: ChangeSet = field(default_factory=ChangeSet)
    #: The body of the PR this attempt opened, when one is open yet.
    pr_body: str | None = None
    #: The attempt called `ask` (or `request_approval`) at least once.
    asked: bool = False
    #: Open fleet PRs on the same issue from an earlier run — the ones a
    #: replacement PR supersedes.
    superseded_prs: tuple[int, ...] = ()
    #: PRs this attempt closed via `gitea.pr.close`.
    closed_prs: tuple[int, ...] = ()


# ----------------------------------------------------------------- sourced-data

#: A `"CODE": "Label"` / `'CODE': 'Label'` pair, either order of quote style.
_MAPPING_PAIR = re.compile(r"""["']([A-Za-z0-9][A-Za-z0-9._\-/ ]{0,15})["']\s*[:=]>?\s*["']([^"']{2,80})["']""")
#: A `("CODE", "Label")` / `["CODE", "Label"]` pair.
_TUPLE_PAIR = re.compile(r"""[(\[]\s*["']([A-Za-z0-9][A-Za-z0-9._\-/ ]{0,15})["']\s*,\s*["']([^"']{2,80})["']""")

#: What a key has to look like before the pair counts as an *external code*:
#: digits (NAICS/SIC/tax codes), or a short all-caps token (state, form field,
#: doc type). A lowercase word key is a config map, not a code table.
_CODE_KEY = re.compile(r"^(?:[0-9][0-9.\-]{1,14}|[A-Z][A-Z0-9._\-]{1,14})$")


def code_table_pairs(text: str) -> int:
    """How many external-code→label literal pairs a module carries.

    Counted on distinct keys: a table repeated in two directions (`CODE_TO_NAME`
    and `NAME_TO_CODE`) is one table, not two.
    """
    keys: set[str] = set()
    for pattern in (_MAPPING_PAIR, _TUPLE_PAIR):
        for match in pattern.finditer(text):
            key = match.group(1).strip()
            if _CODE_KEY.match(key):
                keys.add(key)
    return len(keys)


def code_table_modules(changes: ChangeSet) -> list[str]:
    """Changed non-test modules that now hold a table of external codes."""
    found = []
    for path in changes.code_paths():
        text = changes.text.get(path)
        if text and code_table_pairs(text) >= CODE_TABLE_MIN_PAIRS:
            found.append(path)
    return found


#: How a test says it *reads a file* rather than repeating the table inline.
_READS_A_FILE = re.compile(
    r"\b(open\(|read_text\(|read_bytes\(|readFileSync|readFile\(|loadtxt|read_csv|json\.load|yaml\.safe_load"
    r"|csv\.(?:reader|DictReader)|importlib\.resources|files\()"
)


def check_sourced_data(gi: GateInput) -> tuple[bool, str]:
    """A committed table of external codes must come from a file, with a test that opens it.

    Typing NAICS or SIC or a tax-code table out of the model's memory produces
    something that looks exactly like the real thing and is wrong in ways only
    the source can settle — and a unit test written from the same memory
    confirms it (corner#1541: the table was tested against itself). So the gate
    wants two artefacts the model cannot fake from memory: the table as a data
    file under `data/`, and a test that *reads that file*.
    """
    modules = code_table_modules(gi.changes)
    if not modules:
        return True, ""
    data_files = gi.changes.data_paths()
    if not data_files:
        return False, (
            f"{modules[0]} commits a table of {code_table_pairs(gi.changes.text.get(modules[0], ''))} external "
            "codes with no data file: commit the table under data/ with its source URL and read it"
        )
    names = {Path(p).name for p in data_files} | {p for p in data_files}
    for path in gi.changes.test_paths():
        text = gi.changes.text.get(path) or ""
        if _READS_A_FILE.search(text) and any(name in text for name in names):
            return True, ""
    return False, (
        f"{', '.join(Path(p).name for p in data_files)} is committed but no changed test opens it: "
        "a table tested against itself is a table nobody checked"
    )


# ------------------------------------------------------------ ask-before-policy

#: Names that make a number a *policy* rather than an implementation detail.
_POLICY_NAME = re.compile(
    r"(?i)\b\w*(threshold|default|rate|vacancy|opex|expense|margin|discount|cap_rate|caprate|radius|distance"
    r"|percent|pct|ratio|weight|score|fee|price|tax|min_|max_|_min|_max|limit|budget|quota|tolerance)\w*\b"
)
#: An assignment (Python or TS) of a bare number to such a name.
_NUMERIC_ASSIGN = re.compile(
    r"^\s*(?:const\s+|let\s+|var\s+|self\.)?([A-Za-z_][A-Za-z0-9_]*)\s*(?::[^=]+)?=\s*"
    r"(-?\d+(?:\.\d+)?)\s*[,)]?\s*(?:#|//|$)"
)
#: The label a policy number ships under when nobody answered the `ask`.
POLICY_PENDING_MARKER = "policy, pending human review"


def policy_numbers(changes: ChangeSet) -> list[tuple[str, str, str]]:
    """`(path, name, value)` for every policy-shaped number the diff introduces."""
    found: list[tuple[str, str, str]] = []
    for path in changes.code_paths():
        for line in changes.added.get(path, ()):  # only what this change *introduced*
            match = _NUMERIC_ASSIGN.match(line)
            if match and _POLICY_NAME.search(match.group(1)):
                found.append((path, match.group(1), match.group(2)))
    return found


def check_ask_before_policy(gi: GateInput) -> tuple[bool, str]:
    """A number that decides product behaviour is asked about, or shipped labelled.

    corner#1553 invented a 10% vacancy and a $10 opex default; both are
    defensible numbers and neither was the user's. The gate does not judge the
    value — it insists the attempt either asked a human (`ask` /
    `request_approval`) or wrote the number down as provisional, in the code
    and in the algorithm doc, with `POLICY_PENDING_MARKER`.
    """
    numbers = policy_numbers(gi.changes)
    if not numbers or gi.asked:
        return True, ""
    for path, _, _ in numbers:
        text = gi.changes.text.get(path) or ""
        if POLICY_PENDING_MARKER not in text.lower():
            named = ", ".join(f"{name}={value}" for _, name, value in numbers[:3])
            return False, (
                f"{path} introduces policy numbers the issue does not state ({named}): call `ask`, "
                f'or label them "{POLICY_PENDING_MARKER}" in the code and the algorithm doc'
            )
    return True, ""


# --------------------------------------------------------------- algorithm-doc

#: Path fragments that mark a model / scoring / classifier / financial path.
_ALGORITHM_PATH = re.compile(
    r"(?i)(scor|rank|classif|model|predict|forecast|underwrit|valuation|apprais|financ|pricing|proforma"
    r"|pro_forma|noi|cap_rate|caprate|amorti|resolution|matcher|matching|dedup|confidence)"
)
#: The doc a change on such a path has to carry.
ALGORITHM_DOC_SUFFIX = "_ALGORITHM.md"


def algorithm_paths(changes: ChangeSet) -> list[str]:
    return [p for p in changes.code_paths() if _ALGORITHM_PATH.search(p)]


def check_algorithm_doc(gi: GateInput) -> tuple[bool, str]:
    """A scoring/financial path change ships its `<MODULE>_ALGORITHM.md`.

    The operator's rule, from the facade and places work: a pipeline whose thresholds
    live only in the code is a pipeline nobody but its author can audit. The
    doc names the stages, the formulas, every threshold with its default and
    its source, and one worked example. The gate can only check that a doc was
    written and touched — the critic reads whether it says anything.
    """
    paths = algorithm_paths(gi.changes)
    if not paths:
        return True, ""
    if any(p.endswith(ALGORITHM_DOC_SUFFIX) for p in gi.changes.paths):
        return True, ""
    stem = Path(paths[0]).stem.upper()
    return False, (
        f"{paths[0]} changes a scoring/model/financial path with no {ALGORITHM_DOC_SUFFIX}: "
        f"write {stem}{ALGORITHM_DOC_SUFFIX} (stages, formulas, every threshold with default + source, "
        "one worked example)"
    )


# -------------------------------------------------------------------- supersede


def check_supersede(gi: GateInput) -> tuple[bool, str]:
    """A replacement PR closes the one it replaces, in the same attempt.

    corner#1470 and corner#1485 were byte-identical to PRs already merged and
    were left open for a human to notice. Whoever opens the replacement is the
    one who knows what it replaces.
    """
    still_open = [n for n in gi.superseded_prs if n not in gi.closed_prs]
    if not still_open:
        return True, ""
    listed = ", ".join(f"#{n}" for n in still_open)
    return False, f"superseded PR{'s' if len(still_open) > 1 else ''} {listed} left open: close them (gitea.pr.close)"


# ----------------------------------------------------------------------- pr-body

#: Phrases that only occur when a transcript was pasted into a PR body.
TRANSCRIPT_MARKERS: tuple[str, ...] = (
    "let me ",
    "let's ",
    "i'll ",
    "i will now",
    "i've ",
    "i have now",
    "now let me",
    "dsh failed",
    "tool call failed",
    "looking at the",
    "first, i",
    "next, i",
    "great!",
    "perfect!",
    "you're right",
    "as an ai",
    "<thinking>",
    "assistant:",
)

#: Headings the generated body carries. `check_pr_body` wants all of them, and
#: `render_pr_body` is the only thing that has to produce them.
PR_BODY_SECTIONS: tuple[str, ...] = ("## Problem", "## Root cause", "## Changes", "## Tests", "## Risks")


def transcript_markers(body: str) -> list[str]:
    """Transcript phrases present in `body`, in the order they are declared."""
    low = (body or "").lower()
    return [m for m in TRANSCRIPT_MARKERS if m in low]


def check_pr_body(gi: GateInput) -> tuple[bool, str]:
    """The PR body is the generated template, and carries no transcript.

    A body is checkable only once a PR exists. Before the push stage there is
    nothing to read, and the gate passes: `Reconcile._open_pr` renders the body
    from `render_pr_body` and records the evidence there, so the merge stage's
    re-check still fails closed for an attempt whose body was never checked.
    """
    if gi.pr_body is None:
        return True, ""
    return validate_pr_body(gi.pr_body)


def validate_pr_body(body: str) -> tuple[bool, str]:
    """`(ok, why)` for one PR body — the check `gitea.pr.open` refuses on."""
    text = body or ""
    if not text.strip():
        return False, "the PR body is empty"
    hits = transcript_markers(text)
    if hits:
        return False, (
            f"the PR body reads as a transcript ({', '.join(repr(h) for h in hits[:3])}): write the "
            "template — problem, root cause, changes with file refs, tests with red/green evidence, risks"
        )
    missing = [s for s in PR_BODY_SECTIONS if s.lower() not in text.lower()]
    if missing:
        return False, f"the PR body is missing {', '.join(missing)}"
    return True, ""


def render_pr_body(
    *,
    issue: int,
    problem: str = "",
    root_cause: str = "",
    changes: Sequence[str] = (),
    tests: Sequence[str] = (),
    risks: str = "",
    evidence: Sequence[str] = (),
    footer: Sequence[str] = (),
) -> str:
    """The PR body template (#201) — the only shape `validate_pr_body` accepts.

    Every section is present even when its content is thin: an empty *Risks*
    section is a claim a reviewer can disagree with, while a missing one is a
    question nobody asked.
    """

    def _bullets(items: Iterable[str], empty: str) -> str:
        lines = [f"- {str(i).strip()}" for i in items if str(i).strip()]
        return "\n".join(lines) if lines else empty

    return "\n".join(
        [
            f"refs #{issue}",
            "",
            "## Problem",
            "",
            (problem.strip() or "_See the issue._"),
            "",
            "## Root cause",
            "",
            (root_cause.strip() or "_Not established; see the change list._"),
            "",
            "## Changes",
            "",
            _bullets(changes, "_No files recorded._"),
            "",
            "## Tests",
            "",
            _bullets(tests, "_No test run recorded._"),
            f"\nEvidence: {', '.join(evidence) if evidence else 'none recorded'}",
            "",
            "## Risks",
            "",
            (risks.strip() or "_None identified._"),
            *(["", *footer] if footer else []),
            "",
        ]
    )


# ------------------------------------------------------------------- the registry

#: gate name -> checker. A name in here is *derived*; anything else required by
#: a route or a stage is a recorded evidence kind and is looked up in the ledger.
CHECKS: dict[str, Callable[[GateInput], tuple[bool, str]]] = {
    GATE_SOURCED_DATA: check_sourced_data,
    GATE_ASK_BEFORE_POLICY: check_ask_before_policy,
    GATE_ALGORITHM_DOC: check_algorithm_doc,
    GATE_SUPERSEDE: check_supersede,
    GATE_PR_BODY: check_pr_body,
}


def is_derived(gate: str) -> bool:
    return gate in CHECKS


def run_check(gate: str, gi: GateInput) -> tuple[bool, str]:
    """Run one derived gate. An unknown name is not a derived gate and passes."""
    check = CHECKS.get(gate)
    if check is None:
        return True, ""
    return check(gi)


# --------------------------------------------------------- building a ChangeSet


async def _git(workspace: Path, *args: str, timeout_s: float = 60) -> str:
    proc = await asyncio.create_subprocess_exec(
        "git",
        *args,
        cwd=str(workspace),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except TimeoutError:  # pragma: no cover - a hung git is not a gate verdict
        proc.kill()
        await proc.wait()
        raise ValueError("checklist git command timed out") from None
    if proc.returncode:
        raise ValueError("checklist git command failed")
    return out.decode(errors="replace")


#: Files bigger than this are named in `paths` but not read: a gate heuristic
#: over a 40 MB fixture is not worth the memory.
MAX_READ_BYTES = 2_000_000


async def changeset_from_workspace(workspace: Path, base: str = "master") -> ChangeSet:
    """The attempt's diff against its merge-base, in `ChangeSet` shape.

    Missing workspaces, unreadable refs and failed git commands raise. A
    missing diff must never be recorded as an empty, passing checklist.
    """
    if not workspace.is_dir():
        raise ValueError("checklist workspace unavailable")
    merge_base = ""
    for ref in (f"origin/{base}", base):
        try:
            merge_base = (await _git(workspace, "merge-base", "HEAD", ref)).strip()
        except ValueError:
            continue
        if merge_base:
            break
    if not merge_base:
        raise ValueError("checklist merge base unavailable")
    names = await _git(workspace, "diff", "--name-only", "-z", f"{merge_base}..HEAD")
    paths = tuple(p for p in names.split("\0") if p.strip())
    if not paths:
        return ChangeSet()

    text: dict[str, str] = {}
    for path in paths:
        file = workspace / path
        if not file.resolve().is_relative_to(workspace.resolve()):
            raise ValueError("checklist path escapes workspace")
        try:
            if file.is_file() and file.stat().st_size <= MAX_READ_BYTES:
                text[path] = file.read_text(encoding="utf-8", errors="replace")
        except OSError:  # pragma: no cover - unreadable file, treated as absent
            continue
    diff = await _git(workspace, "diff", "--unified=0", "--no-color", f"{merge_base}..HEAD")
    return ChangeSet(paths=paths, text=text, added=added_lines(diff))


_DIFF_HEADER = re.compile(r"^\+\+\+ b/(.+)$")


def added_lines(diff: str) -> dict[str, tuple[str, ...]]:
    """`path -> added lines` from a unified diff (the `+++ b/<path>` form)."""
    out: dict[str, list[str]] = {}
    current: str | None = None
    for line in diff.splitlines():
        header = _DIFF_HEADER.match(line)
        if header:
            current = header.group(1)
            out.setdefault(current, [])
            continue
        if line.startswith("+++") or line.startswith("---"):
            continue
        if current and line.startswith("+"):
            out[current].append(line[1:])
    return {k: tuple(v) for k, v in out.items()}


__all__ = [
    "ALGORITHM_DOC_SUFFIX",
    "CHECKS",
    "CODE_TABLE_MIN_PAIRS",
    "EV_REAL_RUN",
    "GATE_ALGORITHM_DOC",
    "GATE_ASK_BEFORE_POLICY",
    "GATE_PR_BODY",
    "GATE_SOURCED_DATA",
    "GATE_SUPERSEDE",
    "POLICY_PENDING_MARKER",
    "PR_BODY_SECTIONS",
    "TRANSCRIPT_MARKERS",
    "ChangeSet",
    "GateInput",
    "added_lines",
    "algorithm_paths",
    "changeset_from_workspace",
    "check_algorithm_doc",
    "check_ask_before_policy",
    "check_pr_body",
    "check_sourced_data",
    "check_supersede",
    "code_table_modules",
    "code_table_pairs",
    "is_derived",
    "policy_numbers",
    "render_pr_body",
    "run_check",
    "transcript_markers",
    "validate_pr_body",
]
