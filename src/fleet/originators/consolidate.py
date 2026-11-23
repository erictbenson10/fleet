"""`consolidate` — a weekly duplicate-code detector and the issues it files (§5.7).

Everything else in the fleet *adds* code. `prompts/fix.md` says "smallest change
that fixes the reported problem", which is right for a fix and is exactly why
nothing in the loop ever removes anything: over 30 days `cornerstone/corner`
gained 3390 lines in `client/src` and lost 183 (fleet#142). This originator is
the other direction — it looks for the same code written twice and files an
issue asking for one of the copies to go away.

Two halves, both pure:

* `detect(root, params)` walks a working tree and returns ranked
  `DuplicateGroup`s. It reads files and nothing else — no git, no network, no
  database — so the whole detector is testable against a fixture directory and
  can be run by hand against a checkout (`python -m fleet.originators.consolidate`).
* `ConsolidateOriginator.produce` obtains a working tree of the automation's
  repo through the sentinel's own clone path, runs `detect`, and turns the top
  groups into `Proposal`s. It writes nothing to Gitea; `Reconcile.originate`
  files, dedups and records (§2.4).

Why the normalisation is structural rather than textual: the fork this was
written against (`ingest/lib/campaign_scoring.py` vs
`mcp/tools/campaign_scoring.py`, corner#1530) is ~550 lines whose two copies
have drifted in names, constants and attribute spellings but not in shape. A
line-based diff scores them as different files; an AST with `Name`/`arg` → `V`,
`Constant` → `C` and `Attribute.attr` → `A` scores 43 of 44 top-level symbols
identical. The cost of that generality is that it also equates two genuinely
different four-statement functions that happen to share a shape, which is what
`min_statements` and the (files x lines) ranking are for: the top of the ranking
is where the real forks are, and only the top `max_groups` are ever filed.

**Tests are never scanned.** Duplicated tests are frequently deliberate (a
parametrised suite is harder to read a failure out of than five near-identical
cases), and more importantly the pod that consumes these issues must not be
handed a licence to touch a test file — see the `tests-green-unmodified` gate in
`reconcile.verify_gates`, which is the safety property of this whole automation.
"""

from __future__ import annotations

import ast
import fnmatch
import hashlib
import logging
import os
import re
import shutil
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

log = logging.getLogger(__name__)

# ---------------------------------------------------------------- thresholds
# Every default here is a threshold in the sense of docs/FLEET_ALGORITHM.md:
# named, defaulted, and overridable from `automations[].params`.

#: Where a duplicate is worth looking for. Production trees only.
DEFAULT_PATHS: tuple[str, ...] = ("ingest/", "mcp/", "client/src/")
#: A Python function body has to hold at least this many statements (counted
#: recursively) before it is fingerprinted. Below it, shape collisions are the
#: rule rather than the exception: `if x: return a` is written a thousand times.
DEFAULT_MIN_STATEMENTS = 4
#: A TypeScript function body has to span at least this many lines. Lines, not
#: statements, because there is no parser here — only a token normaliser.
DEFAULT_MIN_LINES = 12
#: How many groups one firing may propose as issues.
DEFAULT_MAX_GROUPS = 5
#: Call sites listed per copy in the issue body. A grep, not a call graph, so
#: the list is a starting point for the pod and is capped to stay one.
DEFAULT_MAX_CALLERS = 10
#: Files bigger than this are skipped: they are generated, vendored or data.
MAX_FILE_BYTES = 2_000_000

#: Suffixes the two front ends understand.
PY_SUFFIXES = (".py",)
TS_SUFFIXES = (".ts", ".tsx")

#: A path segment equal to any of these excludes the file. `tests`/`__tests__`
#: are the safety property; the rest are generated or vendored trees whose
#: duplication nobody should be asked to remove by hand.
EXCLUDED_DIRS = frozenset(
    {
        "tests",
        "__tests__",
        "test",
        "node_modules",
        "migrations",
        "__pycache__",
        ".git",
        ".next",
        ".venv",
        "dist",
        "build",
        "coverage",
        "fixtures",
        "gen",
        "generated",
    }
)
#: Filename globs that exclude a file wherever it sits.
EXCLUDED_FILE_GLOBS = ("*.test.*", "*.spec.*", "conftest.py", "test_*.py", "*_test.py", "*.d.ts")

#: Top-level tree -> the corner `area:*` label for work in it. Only labels that
#: exist in the target repo's taxonomy; an unmapped tree simply gets no area.
AREA_BY_PROJECT: Mapping[str, str] = {
    "ingest": "area:pipeline",
    "mcp": "area:api",
    "client": "area:ui",
}

#: Labels every consolidation issue carries.
BASE_LABELS: tuple[str, ...] = ("type:consolidation", "priority:medium")
#: Added when a group spans two projects that do not import each other.
CROSS_PROJECT_LABELS: tuple[str, ...] = ("needs-human",)
CROSS_PROJECT_NOTE = "needs a shared-package decision first"

#: The dedup-key prefix; `key` is `<PREFIX><sha1 of the sorted file:symbol set>`.
KEY_PREFIX = "consolidate:"
#: The doc-table issue is filed at most once a day and never bumped.
DOC_TABLE_KEY_PREFIX = "consolidate:doc-table:"
#: Trees whose public helpers are expected to appear in corner's CLAUDE.md
#: table. `ingest/ingest/lib/` and not `ingest/lib/`: CLAUDE.md writes the
#: import path, but on disk `ingest/` the repo directory holds `ingest/` the
#: package. Both spellings are listed so the detector keeps working whichever
#: layout it is pointed at — a scope that does not exist is skipped.
DOC_TABLE_DIRS: tuple[str, ...] = ("ingest/ingest/lib/", "ingest/lib/", "mcp/tools/")
DOC_TABLE_FILE = "CLAUDE.md"
#: Helpers listed in the doc-table issue body before it is truncated.
DOC_TABLE_MAX_LISTED = 40


# ------------------------------------------------------------------- results


@dataclass(frozen=True)
class Occurrence:
    """One copy of a duplicated body."""

    #: Repo-relative, forward-slashed.
    path: str
    #: `func`, `Class.method`, or the best name the TS scanner could read.
    symbol: str
    start_line: int
    end_line: int
    #: Top-level tree: `ingest`, `mcp`, `client`.
    project: str
    #: The normalised-body hash this copy shares with the others.
    fingerprint: str = ""

    @property
    def lines(self) -> int:
        return self.end_line - self.start_line + 1

    @property
    def where(self) -> str:
        return f"{self.path}:{self.start_line}-{self.end_line}"

    @property
    def ident(self) -> str:
        """`file:symbol` — the unit the dedup key is built from."""
        return f"{self.path}:{self.symbol}"


@dataclass(frozen=True)
class DuplicateGroup:
    """One consolidation task: everything duplicated across the *same* file set.

    A fingerprint is per function body, but an issue is per *fork*: the
    `campaign_scoring` fork in corner#1530 is one 550-line file copied into a
    second project, and filing four issues for four of its functions would put
    four pods on one piece of work and fill the whole weekly quota with it. So
    fingerprints whose copies land in exactly the same set of files are merged
    into one group, and `bodies` says how many distinct duplicated bodies it
    holds.
    """

    language: str
    occurrences: tuple[Occurrence, ...]
    #: The copy the fix should keep. `detect` fills this in with the `lib/`
    #: rule; the originator refines it with file age when git is available.
    canonical: Occurrence | None = None
    #: Call sites per occurrence ident, grep-derived and capped.
    callers: Mapping[str, tuple[str, ...]] = field(default_factory=dict)

    @property
    def fingerprints(self) -> tuple[str, ...]:
        return tuple(sorted({o.fingerprint for o in self.occurrences}))

    @property
    def bodies(self) -> int:
        """How many distinct duplicated function bodies this group covers."""
        return len(self.fingerprints)

    @property
    def files(self) -> tuple[str, ...]:
        return tuple(sorted({o.path for o in self.occurrences}))

    @property
    def projects(self) -> tuple[str, ...]:
        return tuple(sorted({o.project for o in self.occurrences}))

    @property
    def cross_project(self) -> bool:
        """Copies live in trees that are separate uv projects and cannot import each other."""
        return len(self.projects) > 1

    @property
    def lines(self) -> int:
        """Duplicated lines: one representative copy of each body, summed.

        The *largest* copy of a body, not the total of all of them: what a
        consolidation removes is every copy but one, and quoting the sum over
        all copies would inflate a three-way duplication by 3x.
        """
        by_body: dict[str, int] = {}
        for occurrence in self.occurrences:
            by_body[occurrence.fingerprint] = max(by_body.get(occurrence.fingerprint, 0), occurrence.lines)
        return sum(by_body.values())

    @property
    def rank(self) -> int:
        """(distinct files) x (duplicated lines) — spec §5.7."""
        return len(self.files) * self.lines

    @property
    def key(self) -> str:
        """Stable across firings: sha1 over the sorted `file:symbol` set.

        Deliberately not over the fingerprints: a copy that gets a variable
        renamed changes its fingerprint and would file a second issue for the
        same fork, while the file and the symbol it lives in stay put.
        """
        digest = hashlib.sha1("\n".join(sorted(o.ident for o in self.occurrences)).encode()).hexdigest()
        return f"{KEY_PREFIX}{digest}"

    @property
    def title(self) -> str:
        where = " / ".join(self.files[:2]) + (" +more" if len(self.files) > 2 else "")
        if self.bodies > 1:
            what = f"{self.bodies} duplicated bodies"
        else:
            what = f"`{self.occurrences[0].symbol.split('.')[-1]}` is duplicated"
        return f"consolidate: {what} in {where} ({self.lines} lines x {len(self.occurrences)} copies)"

    def labels(self) -> list[str]:
        out = list(BASE_LABELS)
        for project in self.projects:
            area = AREA_BY_PROJECT.get(project)
            if area and area not in out:
                out.append(area)
        if self.cross_project:
            out += [label for label in CROSS_PROJECT_LABELS if label not in out]
        return out


# --------------------------------------------------------------- path policy


def _relative(root: Path, path: Path) -> str:
    return path.relative_to(root).as_posix()


def project_of(rel: str) -> str:
    """The top-level tree a repo-relative path belongs to."""
    return rel.split("/", 1)[0] if "/" in rel else ""


def is_excluded(rel: str) -> bool:
    """Is this repo-relative path outside what the detector may look at?

    Tests first: excluding them is the safety property, not an optimisation.
    """
    parts = rel.split("/")
    if any(part in EXCLUDED_DIRS for part in parts[:-1]):
        return True
    name = parts[-1]
    if name in EXCLUDED_DIRS:
        return True
    return any(fnmatch.fnmatch(name, glob) for glob in EXCLUDED_FILE_GLOBS)


def iter_source_files(root: Path, paths: Sequence[str], suffixes: Sequence[str]) -> list[Path]:
    """Every file under `paths` with one of `suffixes` that policy allows, sorted."""
    found: list[Path] = []
    for scope in paths:
        base = (root / scope).resolve()
        if not base.exists():
            continue
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = sorted(d for d in dirnames if d not in EXCLUDED_DIRS)
            for filename in sorted(filenames):
                if not filename.endswith(tuple(suffixes)):
                    continue
                full = Path(dirpath) / filename
                try:
                    rel = _relative(root, full)
                except ValueError:  # pragma: no cover - a symlink out of the tree
                    continue
                if is_excluded(rel) or full.stat().st_size > MAX_FILE_BYTES:
                    continue
                found.append(full)
    return sorted(set(found))


# ------------------------------------------------------------ python front end


class _Anonymise(ast.NodeTransformer):
    """Erase names, constants and attribute spellings; keep the shape (§5.7).

    Deliberately *not* erasing call structure or control flow: what survives is
    "a loop over something, calling one method, guarded by a comparison", which
    is the level at which a copy-pasted helper stays recognisable after someone
    has renamed its variables.
    """

    def visit_Name(self, node: ast.Name) -> ast.AST:  # noqa: N802 - ast API
        self.generic_visit(node)
        return ast.copy_location(ast.Name(id="V", ctx=node.ctx), node)

    def visit_arg(self, node: ast.arg) -> ast.AST:
        node.arg = "V"
        node.annotation = None
        return node

    def visit_Constant(self, node: ast.Constant) -> ast.AST:  # noqa: N802 - ast API
        return ast.copy_location(ast.Constant(value="C"), node)

    def visit_Attribute(self, node: ast.Attribute) -> ast.AST:  # noqa: N802 - ast API
        self.generic_visit(node)
        node.attr = "A"
        return node


def _statement_count(body: Sequence[ast.stmt]) -> int:
    """Statements in a body, counted recursively.

    Recursive because a wrapper whose whole body is one `for` holding eight
    statements is substantial code; counting only the top level would let it
    through the floor unfingerprinted.
    """
    total = 0
    for stmt in body:
        for node in ast.walk(stmt):
            if isinstance(node, ast.stmt):
                total += 1
    return total


def _py_body_fingerprint(node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    """md5 over `ast.dump` of the anonymised body."""
    module = ast.Module(body=[ast.fix_missing_locations(s) for s in node.body], type_ignores=[])
    anonymised = _Anonymise().visit(ast.parse(ast.unparse(module)))
    dumped = ast.dump(anonymised, annotate_fields=True, include_attributes=False)
    return hashlib.md5(dumped.encode()).hexdigest()


def _py_end_line(node: ast.AST, default: int) -> int:
    return int(getattr(node, "end_lineno", None) or default)


def scan_python(root: Path, path: Path, *, min_statements: int) -> list[tuple[str, Occurrence]]:
    """`(fingerprint, occurrence)` for every function/method body in one file."""
    rel = _relative(root, path)
    try:
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"), filename=str(path))
    except (SyntaxError, ValueError, OSError) as exc:
        log.debug("consolidate: skipping %s (%s)", rel, exc)
        return []

    out: list[tuple[str, Occurrence]] = []
    stack: list[str] = []

    def walk(node: ast.AST) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                stack.append(child.name)
                walk(child)
                stack.pop()
                continue
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                if _statement_count(child.body) >= min_statements:
                    try:
                        fingerprint = _py_body_fingerprint(child)
                    except (SyntaxError, ValueError, RecursionError) as exc:  # pragma: no cover - malformed source
                        log.debug("consolidate: cannot fingerprint %s in %s (%s)", child.name, rel, exc)
                        fingerprint = ""
                    if fingerprint:
                        out.append(
                            (
                                fingerprint,
                                Occurrence(
                                    path=rel,
                                    symbol=".".join([*stack, child.name]),
                                    start_line=child.lineno,
                                    end_line=_py_end_line(child, child.lineno),
                                    project=project_of(rel),
                                    fingerprint=fingerprint,
                                ),
                            )
                        )
                stack.append(child.name)
                walk(child)
                stack.pop()
                continue
            walk(child)

    walk(tree)
    return out


# -------------------------------------------------------- typescript front end

#: Words that must survive normalisation: erasing them would make `if` and
#: `return` the same token and every function the same shape.
TS_KEYWORDS = frozenset(
    """
    abstract any as async await boolean break case catch class const constructor continue declare default delete do
    else enum export extends false finally for from function get if implements import in infer instanceof interface
    is keyof let new null number object of private protected public readonly return satisfies set static string super
    switch symbol this throw true try type typeof undefined unknown var void while with yield
    """.split()
)
#: An identifier or a number, for the token normaliser.
TS_TOKEN_RE = re.compile(r"[A-Za-z_$][A-Za-z0-9_$]*|[0-9][0-9._eExXa-fA-F]*|[^\sA-Za-z0-9_$]")
#: Where a function body can start. Checked against the *masked* source, so a
#: brace inside a string or a comment can never open one.
TS_HEADERS = (
    # function foo(...) {   /   export default function (...) {
    re.compile(r"\bfunction\s*\*?\s*(?P<name>[A-Za-z_$][A-Za-z0-9_$]*)?\s*(?:<[^<>{}]*>)?\s*\([^()]*\)[^{;=]*\{"),
    # const foo = (...) => {   /   foo: async (...) => {
    re.compile(r"(?P<name>[A-Za-z_$][A-Za-z0-9_$]*)\s*[=:]\s*(?:async\s*)?(?:<[^<>{}]*>)?\([^()]*\)[^{;=]*=>\s*\{"),
    # class / object method shorthand:  foo(...) {   with modifiers
    re.compile(
        r"(?:^|[\n;}{])\s*(?:(?:public|private|protected|static|async|readonly|get|set)\s+)*"
        r"(?P<name>[A-Za-z_$][A-Za-z0-9_$]*)\s*(?:<[^<>{}]*>)?\([^()]*\)\s*(?::[^{;=]*)?\{"
    ),
)
#: Method-shorthand hits whose "name" is really a control keyword.
TS_NOT_A_FUNCTION = frozenset({"if", "for", "while", "switch", "catch", "do", "else", "return", "with", "function"})


def mask_ts(text: str) -> str:
    """`text` with comments and literal contents blanked, positions preserved.

    Brace matching and header detection both run on this, so a `{` inside a
    string, a template literal or a comment cannot open or close a body. The
    result is the same length as the input, which is what lets every offset
    found here index straight back into the original source.
    """
    out = list(text)
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            while i < n and text[i] != "\n":
                out[i] = " "
                i += 1
            continue
        if ch == "/" and nxt == "*":
            out[i] = out[i + 1] = " "
            i += 2
            while i < n and not (text[i] == "*" and i + 1 < n and text[i + 1] == "/"):
                if text[i] != "\n":
                    out[i] = " "
                i += 1
            for _ in range(2):
                if i < n:
                    out[i] = " "
                    i += 1
            continue
        if ch in "\"'`":
            quote = ch
            i += 1
            while i < n:
                if text[i] == "\\":
                    out[i] = " "
                    if i + 1 < n and text[i + 1] != "\n":
                        out[i + 1] = " "
                    i += 2
                    continue
                if text[i] == quote:
                    out[i] = "'" if quote != "`" else "'"
                    i += 1
                    break
                if text[i] != "\n":
                    out[i] = " "
                i += 1
            continue
        i += 1
    return "".join(out)


def _match_brace(masked: str, open_at: int) -> int | None:
    """Index of the `}` closing the `{` at `open_at`, or None if unbalanced."""
    depth = 0
    for i in range(open_at, len(masked)):
        if masked[i] == "{":
            depth += 1
        elif masked[i] == "}":
            depth -= 1
            if depth == 0:
                return i
    return None


def normalise_ts(body: str) -> str:
    """Identifiers -> `V`, literals -> `C`, whitespace and comments gone."""
    masked = mask_ts(body)
    tokens: list[str] = []
    for match in TS_TOKEN_RE.finditer(masked):
        token = match.group(0)
        if token[0].isdigit():
            tokens.append("C")
        elif token[0].isalpha() or token[0] in "_$":
            tokens.append(token if token in TS_KEYWORDS else "V")
        elif token == "'":
            # A masked string literal collapses to its two quote characters;
            # emit one `C` for the pair rather than two bare quotes.
            if tokens and tokens[-1] == "C":
                continue
            tokens.append("C")
        else:
            tokens.append(token)
    return " ".join(tokens)


def scan_typescript(root: Path, path: Path, *, min_lines: int) -> list[tuple[str, Occurrence]]:
    """`(fingerprint, occurrence)` for every function body in one .ts/.tsx file."""
    rel = _relative(root, path)
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:  # pragma: no cover - unreadable file
        log.debug("consolidate: skipping %s (%s)", rel, exc)
        return []
    masked = mask_ts(text)
    line_of = _line_index(text)

    seen: set[tuple[int, int]] = set()
    out: list[tuple[str, Occurrence]] = []
    for pattern in TS_HEADERS:
        for match in pattern.finditer(masked):
            name = match.group("name") or "(anonymous)"
            if name in TS_NOT_A_FUNCTION:
                continue
            open_at = masked.index("{", match.end() - 1)
            close_at = _match_brace(masked, open_at)
            if close_at is None:
                continue
            span = (open_at, close_at)
            if span in seen:
                continue
            seen.add(span)
            start_line, end_line = line_of(open_at), line_of(close_at)
            if end_line - start_line + 1 < min_lines:
                continue
            body = normalise_ts(text[open_at + 1 : close_at])
            if not body:
                continue
            fingerprint = hashlib.md5(body.encode()).hexdigest()
            out.append(
                (
                    fingerprint,
                    Occurrence(
                        path=rel,
                        symbol=name,
                        start_line=start_line,
                        end_line=end_line,
                        project=project_of(rel),
                        fingerprint=fingerprint,
                    ),
                )
            )
    return out


def _line_index(text: str):
    """A callable mapping a character offset to a 1-based line number."""
    starts = [0]
    for i, ch in enumerate(text):
        if ch == "\n":
            starts.append(i + 1)

    def line_of(offset: int) -> int:
        low, high = 0, len(starts) - 1
        while low < high:
            mid = (low + high + 1) // 2
            if starts[mid] <= offset:
                low = mid
            else:
                high = mid - 1
        return low + 1

    return line_of


# ------------------------------------------------------------------- detection


def _canonical_by_rule(occurrences: Sequence[Occurrence], ages: Mapping[str, float] | None = None) -> Occurrence:
    """Which copy to keep: the `lib/` one, else the oldest, else the first path.

    `ages` maps a repo-relative path to the unix time its file was added; the
    originator fills it in from git when it has a working tree, and `detect`
    calls this without it so the detector stays pure.
    """
    in_lib = [o for o in occurrences if "/lib/" in f"/{o.path}"]
    pool = in_lib or list(occurrences)
    if ages:
        dated = [o for o in pool if o.path in ages]
        if dated:
            return min(dated, key=lambda o: (ages[o.path], o.path))
    return min(pool, key=lambda o: o.path)


def detect(root: Path, params: Mapping[str, Any] | None = None) -> list[DuplicateGroup]:
    """Duplicate bodies under `root`, ranked by (files x lines), highest first.

    Pure: it reads files under `root` and returns dataclasses. A group needs
    copies in **two or more distinct files** — two similar helpers inside one
    module are a local decision, not a consolidation issue.
    """
    params = dict(params or {})
    paths = [str(p) for p in (params.get("paths") or DEFAULT_PATHS)]
    min_statements = int(params.get("min_statements") or DEFAULT_MIN_STATEMENTS)
    min_lines = int(params.get("min_lines") or DEFAULT_MIN_LINES)
    root = Path(root)

    buckets: dict[tuple[str, str], list[Occurrence]] = {}
    for path in iter_source_files(root, paths, PY_SUFFIXES):
        for fingerprint, occurrence in scan_python(root, path, min_statements=min_statements):
            buckets.setdefault(("python", fingerprint), []).append(occurrence)
    for path in iter_source_files(root, paths, TS_SUFFIXES):
        for fingerprint, occurrence in scan_typescript(root, path, min_lines=min_lines):
            buckets.setdefault(("typescript", fingerprint), []).append(occurrence)

    # Merge every fingerprint whose copies land in the same set of files: that
    # is one fork, and therefore one issue.
    forks: dict[tuple[str, tuple[str, ...]], list[Occurrence]] = {}
    for (language, _fingerprint), occurrences in buckets.items():
        files = tuple(sorted({o.path for o in occurrences}))
        if len(files) < 2:
            continue
        forks.setdefault((language, files), []).extend(occurrences)

    groups = [
        DuplicateGroup(
            language=language,
            occurrences=(ordered := tuple(sorted(occurrences, key=lambda o: (o.path, o.start_line)))),
            canonical=_canonical_by_rule(ordered),
        )
        for (language, _files), occurrences in forks.items()
    ]
    # Deterministic: rank desc, then the key, so two runs over the same tree
    # produce the same order and therefore the same issues.
    groups.sort(key=lambda g: (-g.rank, g.key))
    return groups


# ------------------------------------------------------------------- callers


def find_callers(root: Path, symbol: str, *, paths: Sequence[str], limit: int) -> list[str]:
    """`path:line` for up to `limit` apparent call sites of `symbol`.

    A grep, not a call graph: it looks for `name(`, qualified or not, and skips
    the line that defines it. It is a starting point for the pod, which is why
    it is capped and why the prompt tells the pod to verify each one.

    Qualified calls are *not* excluded — `crawl_policy.is_public_http_url(url)`
    is the commonest way corner calls a shared helper, and a lookbehind that
    rejected a leading `.` reported "no call sites found" for a function with
    five of them. The cost is that an unrelated `obj.same_name(...)` can appear;
    the prompt says to verify, and the cap keeps the list short.

    Files that define a copy are searched too: a call *inside* the file the
    definition is moving out of still has to be updated.
    """
    name = symbol.split(".")[-1]
    if not name or name == "(anonymous)":
        return []
    pattern = re.compile(rf"(?<![A-Za-z0-9_$]){re.escape(name)}\s*\(")
    hits: list[str] = []
    for suffixes in (PY_SUFFIXES, TS_SUFFIXES):
        for path in iter_source_files(root, paths, suffixes):
            rel = _relative(root, path)
            try:
                text = path.read_text(encoding="utf-8", errors="replace")
            except OSError:  # pragma: no cover
                continue
            if name not in text:
                continue
            for number, line in enumerate(text.splitlines(), start=1):
                if pattern.search(line) and f"def {name}" not in line and f"function {name}" not in line:
                    hits.append(f"{rel}:{number}")
                    if len(hits) >= limit:
                        return hits
    return hits


# --------------------------------------------------------- undocumented helpers


def public_helpers(root: Path, dirs: Sequence[str]) -> list[tuple[str, str]]:
    """`(module, function)` for every public top-level function under `dirs`."""
    out: list[tuple[str, str]] = []
    for path in iter_source_files(root, dirs, PY_SUFFIXES):
        rel = _relative(root, path)
        if Path(rel).name == "__init__.py":
            continue
        try:
            tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"))
        except (SyntaxError, ValueError, OSError):
            continue
        for node in tree.body:
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and not node.name.startswith("_"):
                out.append((rel, node.name))
    return out


def undocumented_helpers(root: Path, dirs: Sequence[str] = DOC_TABLE_DIRS) -> list[tuple[str, str]]:
    """Public helpers under `dirs` whose names appear nowhere in CLAUDE.md.

    Prevention outranks cleanup (fleet#142): most duplication is a pod that did
    not know `golden_validation.scrub_nonnegative` existed, and the module table
    in CLAUDE.md is what it reads instead of the tree.

    "Appears" is a plain substring test over the whole file, not a parse of the
    table: the point is whether a reader of CLAUDE.md could plausibly find the
    name, and prose outside the table counts. It errs toward silence — a helper
    whose name is a substring of a documented one reads as documented — which
    is the right direction for an automation that files issues unprompted.
    """
    doc = root / DOC_TABLE_FILE
    if not doc.exists():
        return []
    text = doc.read_text(encoding="utf-8", errors="replace")
    return [(module, name) for module, name in public_helpers(root, dirs) if name not in text]


# ------------------------------------------------------------------ proposals


def _issue_body(group: DuplicateGroup) -> str:
    canonical = group.canonical or group.occurrences[0]
    lines = [
        f"The fleet's duplicate detector found {group.bodies} duplicated {group.language} "
        f"{'body' if group.bodies == 1 else 'bodies'} across {len(group.files)} files "
        f"({group.lines} duplicated lines, {len(group.occurrences)} copies in total). "
        "Names, constants and attribute spellings are normalised away before hashing, "
        "so the copies may have drifted in wording but not in shape.",
        "",
        "## The copies",
        "",
        "| file:lines | symbol | lines |",
        "| --- | --- | --- |",
    ]
    for occurrence in group.occurrences:
        lines.append(f"| `{occurrence.where}` | `{occurrence.symbol}` | {occurrence.lines} |")
    lines += [
        "",
        f"## Suggested canonical home: `{canonical.path}`",
        "",
        (
            "It is the `lib/` copy. "
            if "/lib/" in f"/{canonical.path}"
            else "It is the older of the copies (first added to the repo). "
        )
        + "Keep that one, delete the others, and point every caller at it.",
        "",
        "## Callers (grep, not a call graph — verify each one)",
        "",
    ]
    any_callers = False
    for occurrence in group.occurrences:
        found = list(group.callers.get(occurrence.ident, ()))
        any_callers = any_callers or bool(found)
        listed = ", ".join(f"`{c}`" for c in found) if found else "no call sites found"
        lines.append(f"- `{occurrence.ident}` — {listed}")
    if not any_callers:
        lines.append("")
        lines.append(
            "No call sites were found for any copy. That is itself worth knowing: "
            "one of these may be dead code, which is a deletion rather than a merge."
        )
    lines += [
        "",
        "## The invariant this fix must keep",
        "",
        "- **Behaviour does not change.** This is a removal, not a redesign.",
        "- **No test file is edited.** Not to rename an import, not to relax an assertion. "
        "The `tests-green-unmodified` gate fails the attempt if a committed path is under "
        "`tests/`, `__tests__/`, or matches `*.test.*` / `*.spec.*` / `conftest.py`.",
        "- **Public names stay importable.** If a caller outside this repo's own tree imports "
        "the copy you delete, re-export it from its old home rather than breaking the import.",
        "- **The suite is green after the last commit**, run from the branch.",
    ]
    if group.cross_project:
        lines += [
            "",
            "## Cross-project — " + CROSS_PROJECT_NOTE,
            "",
            f"The copies span {', '.join(f'`{p}`' for p in group.projects)}, which are separate uv "
            "projects that do not import each other. There is no shared package to move the "
            "canonical copy into, so this cannot be consolidated by editing imports. A human has "
            "to decide where shared code lives first; until then this issue is a record of the "
            "fork, not a task.",
        ]
    return "\n".join(lines)


def _doc_table_body(missing: Sequence[tuple[str, str]], dirs: Sequence[str]) -> str:
    by_module: dict[str, list[str]] = {}
    for module, name in missing:
        by_module.setdefault(module, []).append(name)
    lines = [
        f"{len(missing)} public helpers under {', '.join(f'`{d}`' for d in dirs)} are named nowhere in "
        f"`{DOC_TABLE_FILE}`. A pod (or a person) reading the module table to find out whether a helper "
        "already exists will not find these, and will write them again — which is where most of the "
        "duplication in this repo comes from.",
        "",
        "Add the ones that are genuinely shared to the module table; the rest are module-private in "
        "everything but name and could take a leading underscore.",
        "",
    ]
    listed = 0
    for module in sorted(by_module):
        if listed >= DOC_TABLE_MAX_LISTED:
            lines.append(f"- … and {len(missing) - listed} more")
            break
        names = sorted(by_module[module])[: DOC_TABLE_MAX_LISTED - listed]
        listed += len(names)
        lines.append(f"- `{module}` — " + ", ".join(f"`{n}`" for n in names))
    return "\n".join(lines)


@register("consolidate")
class ConsolidateOriginator:
    """Weekly: clone, detect, propose the worst duplications as issues (§5.7)."""

    name = "consolidate"

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        params = ctx.params
        repo = ctx.repo
        if not repo:
            return []
        root, cleanup = await self._working_tree(ctx, repo)
        try:
            return self._propose(ctx, root, params)
        finally:
            if cleanup:
                shutil.rmtree(root, ignore_errors=True)

    # ---------------------------------------------------------------- helpers

    async def _working_tree(self, ctx: OriginateContext, repo: str) -> tuple[Path, bool]:
        """A checkout of `repo`, and whether we own it and must remove it.

        `params.root` short-circuits the clone (tests, and running the detector
        against a checkout by hand). Otherwise this is the sentinel's own clone
        — `default_origin` for the URL and `shallow_clone` for the fetch — so
        there is exactly one place in the fleet that knows how to get a tree of
        a Gitea repo, and a local `FLEET_ORIGIN_BASE` origin keeps working here
        for free.
        """
        override = ctx.params.get("root")
        if override:
            return Path(str(override)), False

        from fleet.sentinel import default_origin, shallow_clone

        workdir = Path(ctx.cfg.node.workdir)
        workdir.mkdir(parents=True, exist_ok=True)
        into = workdir / f"consolidate-{uuid.uuid4().hex[:8]}"
        token = None if os.environ.get("FLEET_ORIGIN_BASE") else ctx.cfg.gitea.token()
        await shallow_clone(default_origin(ctx.cfg, repo), into, cwd=workdir, token=token)
        return into, True

    def _file_ages(self, root: Path, paths: Iterable[str]) -> dict[str, float]:
        """Unix time each path was first added, from git; empty when git is absent."""
        import subprocess

        ages: dict[str, float] = {}
        for rel in paths:
            try:
                out = subprocess.run(  # noqa: S603 - fixed argv, path from our own scan
                    ["git", "log", "--diff-filter=A", "--format=%at", "-1", "--", rel],
                    cwd=root,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
            except (OSError, subprocess.SubprocessError):
                return {}
            stamp = out.stdout.strip().splitlines()
            if out.returncode == 0 and stamp and stamp[0].isdigit():
                ages[rel] = float(stamp[0])
        return ages

    def _propose(self, ctx: OriginateContext, root: Path, params: Mapping[str, Any]) -> list[Proposal]:
        paths = [str(p) for p in (params.get("paths") or DEFAULT_PATHS)]
        max_groups = int(params.get("max_groups") or DEFAULT_MAX_GROUPS)
        max_callers = int(params.get("max_callers") or DEFAULT_MAX_CALLERS)

        groups = detect(root, params)[:max_groups]
        proposals: list[Proposal] = []
        for group in groups:
            ages = self._file_ages(root, group.files)
            enriched = DuplicateGroup(
                language=group.language,
                occurrences=group.occurrences,
                canonical=_canonical_by_rule(group.occurrences, ages),
                callers={
                    o.ident: tuple(find_callers(root, o.symbol, paths=paths, limit=max_callers))
                    for o in group.occurrences
                },
            )
            proposals.append(
                Proposal(
                    title=enriched.title,
                    body=_issue_body(enriched),
                    labels=enriched.labels(),
                    key=enriched.key,
                    on_duplicate="bump",
                )
            )

        doc_dirs = [str(d) for d in (params.get("doc_table_paths") or DOC_TABLE_DIRS)]
        missing = undocumented_helpers(root, doc_dirs)
        if missing:
            today = params.get("today") or date.today().isoformat()
            proposals.append(
                Proposal(
                    title=f"{len(missing)} helpers are missing from the CLAUDE.md module table",
                    body=_doc_table_body(missing, doc_dirs),
                    labels=[*BASE_LABELS, "area:pipeline"],
                    key=f"{DOC_TABLE_KEY_PREFIX}{today}",
                    # Never bumped: last week's list is a different list, and a
                    # bump would keep one stale issue alive forever.
                    on_duplicate="ignore",
                )
            )
        ctx.log.info("consolidate: %d groups over %s, proposing %d", len(groups), ", ".join(paths), len(proposals))
        return proposals


def _main(argv: Sequence[str] | None = None) -> int:  # pragma: no cover - operator tool
    """`python -m fleet.originators.consolidate <checkout> [n]` — the ranking, as a table."""
    import sys

    args = list(argv if argv is not None else sys.argv[1:])
    root = Path(args[0]) if args else Path.cwd()
    top = int(args[1]) if len(args) > 1 else DEFAULT_MAX_GROUPS
    groups = detect(root)
    print(f"{len(groups)} duplicate groups under {root}\n")
    for i, group in enumerate(groups[:top], start=1):
        print(
            f"{i}. rank={group.rank} files={len(group.files)} lines={group.lines} "
            f"bodies={group.bodies} {group.language} {group.key}"
        )
        for occurrence in group.occurrences:
            print(f"     {occurrence.where}  {occurrence.symbol}")
        print()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(_main())
