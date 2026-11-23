"""`fleet graph` — the fleet as a tree, and as DOT (spec §12c).

Tables stop showing relationships once there is more than one pod: which pods
are on which deployment, which two of them are writing to the same file, which
PR is red, which run spawned which issues.  This module is the renderer for
that picture.  Like `cli/render.py` it is **pure**: every function here is a
function of `store.graph_snapshot()`'s dict and nothing else — no clock, no
client, no terminal.

Two views over the same snapshot:

* :func:`render_tree` — box drawing for a terminal, `node → model → attempt →
  (files · PR · question)`, with the cross-cutting facts (child issues,
  contested files) as a short block underneath, because they are relations
  *between* branches of the tree and would be lies drawn inside one.
* :func:`render_dot` — the same graph as DOT for `dot -Tsvg`, where a real
  layout engine can draw the edges the tree has to flatten.
* :func:`cosmo_document` — the same graph as the `{nodes, edges}` document
  **Cosmo** (`cosmo-flow`, the terminal graph viewer) opens: boxes you pan
  and search.  This is what bare `fleet graph` shows.

The tree groups attempts by node, then by `model_name`.  Deployments the
ledger knows but nothing is running on are still listed (dim, `0 pods`): an
idle deployment is a fact about the fleet, and leaving it out is how a swapped
model plane goes unnoticed.  They hang off the first node — they belong to no
node in particular, and inventing a node line for them would be a second lie.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from fleet.cli.render import clip, row_ref
from fleet.cli.tui import BULLETS, STATE_ORDER, fmt_elapsed, fmt_short, fmt_tokens
from fleet.questions import question_label, question_metadata
from fleet.store import prs_from_rows

__all__ = [
    "IDLE_LABEL",
    "STAGES",
    "UNLEASED",
    "cosmo_document",
    "flow_document",
    "render_dot",
    "render_flow",
    "render_gantt",
    "render_runs",
    "render_tree",
    "runs_document",
]

#: Group heading for attempts with no model (queued pods hold no lease yet).
UNLEASED = "unleased"
#: What a deployment with no pods on it says.
IDLE_LABEL = "0 pods"
#: How many claimed globs a pod's `files` line names before it counts the rest.
FILES_SHOWN = 2

_TEE, _ELBOW, _PIPE, _GAP = "├─ ", "└─ ", "│  ", "   "

_STATE_RANK: dict[str, int] = {name: i for i, name in enumerate(STATE_ORDER)}


# ------------------------------------------------------------------- indexing


def _parse_ts(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if not value:
        return None
    try:
        moment = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def _now(snapshot: Mapping[str, Any]) -> datetime:
    return _parse_ts(snapshot.get("now")) or datetime.now(UTC)


def _colour(state: str) -> str:
    """The panel's colour for an attempt state, so both screens agree."""
    return BULLETS.get(str(state), ("○", "d"))[1]


def _host(endpoint: str | None) -> str:
    """`http://10.0.3.31:8001/v1` → `10.0.3.31:8001`."""
    if not endpoint:
        return ""
    rest = str(endpoint).split("://", 1)[-1]
    return rest.split("/", 1)[0]


def _by_attempt(rows: Iterable[Mapping[str, Any]], key: str = "attempt_id") -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        out.setdefault(str(row.get(key) or ""), []).append(dict(row))
    return out


def _contested(claims: Sequence[Mapping[str, Any]], known: set[str]) -> dict[str, set[str]]:
    """Overlaps under the same advisory rule used by the claim tool and panel."""
    from fleet.mcp_tools.coord_ops import globs_overlap

    holders: dict[str, set[str]] = {}
    active = [claim for claim in claims if str(claim.get("attempt_id") or "") in known]
    for index, first in enumerate(active):
        for second in active[index + 1 :]:
            if first.get("repo") != second.get("repo") or first["attempt_id"] == second["attempt_id"]:
                continue
            left, right = str(first.get("path_glob") or ""), str(second.get("path_glob") or "")
            if globs_overlap(left, right):
                for glob in (left, right):
                    holders.setdefault(glob, set()).update([first["attempt_id"], second["attempt_id"]])
    return holders


def _state_order(state: str) -> int:
    """The panel's pod ordering (`tui.STATE_ORDER`), so both screens agree."""
    return _STATE_RANK.get(str(state), len(_STATE_RANK))


def _groups(
    attempts: Sequence[Mapping[str, Any]], models: Sequence[Mapping[str, Any]]
) -> dict[str, list[tuple[str, list[dict[str, Any]]]]]:
    """`node -> [(model name, its attempts)]`, in the order the tree draws them."""
    rank = {str(m.get("name")): i for i, m in enumerate(models)}
    buckets: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for attempt in attempts:
        node = str(attempt.get("node") or "unassigned")
        model = str(attempt.get("model_name") or UNLEASED)
        buckets.setdefault((node, model), []).append(dict(attempt))
    out: dict[str, list[tuple[str, list[dict[str, Any]]]]] = {}
    for (node, model), pods in buckets.items():
        pods.sort(key=lambda p: (_state_order(str(p.get("state"))), str(p.get("id"))))
        out.setdefault(node, []).append((model, pods))
    for node in out:
        out[node].sort(
            key=lambda item: (
                2 if item[0] == UNLEASED else (0 if item[0] in rank else 1),
                rank.get(item[0], 0),
                item[0],
            )
        )
    return dict(sorted(out.items()))


# ---------------------------------------------------------------- tree pieces


def _model_line(model: Mapping[str, Any] | None, name: str, pods: int) -> str:
    if model is None:
        return f"{{w}}{name}{{/}}  {{d}}{pods} pod{'' if pods == 1 else 's'}{{/}}"
    bits = [str(model.get("tier") or "")]
    host = _host(model.get("endpoint"))
    if host:
        bits.append(host)
    bits.append(f"{pods} pod{'' if pods == 1 else 's'}" if pods else IDLE_LABEL)
    body = " · ".join(b for b in bits if b)
    colour = "w" if pods else "d"
    return f"{{{colour}}}{name}{{/}}  {{d}}{body}{{/}}"


def _attempt_line(attempt: Mapping[str, Any], now: datetime) -> str:
    state = str(attempt.get("state") or "")
    started = _parse_ts(attempt.get("started_at"))
    ended = _parse_ts(attempt.get("ended_at"))
    elapsed = ((ended or now) - started).total_seconds() if started else None
    tokens = sum(int(attempt.get(k) or 0) for k in ("tokens_in", "tokens_out", "tokens_cache"))
    head = f"{attempt.get('id')}  {{b}}{row_ref(attempt)}{{/}} {attempt.get('name') or ''}".rstrip()
    return f"{head}  {{{_colour(state)}}}{state}{{/}}  {{d}}{fmt_elapsed(elapsed)} · {fmt_tokens(tokens)}{{/}}"


def _files_line(claims: Sequence[Mapping[str, Any]], contested: Mapping[str, set[str]], attempt_id: str) -> str:
    globs = [str(c.get("path_glob") or "") for c in claims]
    shown = ", ".join(globs[:FILES_SHOWN])
    extra = f" (+{len(globs) - FILES_SHOWN})" if len(globs) > FILES_SHOWN else ""
    others = sorted({a for g in globs for a in contested.get(g, set()) if a != attempt_id})
    warn = f"   {{r}}⚠ contested with {', '.join(others)}{{/}}" if others else ""
    return f"{{d}}files{{/}}  {shown}{extra}{warn}"


def _pr_line(pr: Mapping[str, Any]) -> str:
    status = str(pr.get("ci_status") or "—")
    colour = {"success": "g", "failure": "r", "pending": "d"}.get(status, "d")
    total = int(pr.get("ci_total") or 0)
    checks = f" {int(pr.get('ci_green') or 0)}/{total}" if total else ""
    merged = "  {g}merged{/}" if pr.get("merged") else ""
    return f"{{w}}PR #{pr.get('pr')}{{/}}  {{d}}ci{{/}} {{{colour}}}{status}{checks}{{/}}{merged}"


def _question_line(question: Mapping[str, Any], now: datetime) -> str:
    asked = _parse_ts(question.get("ts"))
    ttl = int(question.get("ttl_s") or 0)
    left = ttl - (now - asked).total_seconds() if asked else ttl
    qid = str(question.get("qid") or "").upper()
    return f"{{a}}{qid} open{{/}}  {{d}}{question_label(question)} · ttl {fmt_short(left)}{{/}}"


# ------------------------------------------------------------------- the tree


def render_tree(snapshot: Mapping[str, Any], width: int = 120) -> list[str]:
    """The fleet as a tree of `node → model → pod → (files · PR · question)`.

    Returns marked-up lines (see `cli/render.py`), each clipped to `width`. An
    empty fleet returns one line saying so, rather than an empty list: a
    command that prints nothing reads as a command that failed.
    """
    attempts = [dict(a) for a in snapshot.get("attempts") or []]
    models = [dict(m) for m in snapshot.get("models") or []]
    if not attempts:
        return [" {d}no pods{/}"]

    now = _now(snapshot)
    known = {str(a.get("id")) for a in attempts}
    claims = [dict(c) for c in snapshot.get("claims") or []]
    contested = _contested(claims, known)
    claims_by = _by_attempt(claims)
    prs_by = _by_attempt(snapshot.get("prs") or [])
    questions_by = _by_attempt(snapshot.get("questions") or [])
    model_by_name = {str(m.get("name")): m for m in models}
    grouped = _groups(attempts, models)
    busy = {name for groups in grouped.values() for name, _ in groups}
    idle = [str(m.get("name")) for m in models if str(m.get("name")) not in busy]

    lines: list[str] = []
    nodes = list(grouped)
    for node_index, node in enumerate(nodes):
        lines.append(f"{{w}}{node}{{/}}")
        groups: list[tuple[str, list[dict[str, Any]]]] = list(grouped[node])
        if node_index == 0:
            groups += [(name, []) for name in idle]
        for group_index, (model_name, pods) in enumerate(groups):
            last_group = group_index == len(groups) - 1
            lines.append(
                (_ELBOW if last_group else _TEE) + _model_line(model_by_name.get(model_name), model_name, len(pods))
            )
            group_prefix = _GAP if last_group else _PIPE
            for pod_index, pod in enumerate(pods):
                last_pod = pod_index == len(pods) - 1
                lines.append(group_prefix + (_ELBOW if last_pod else _TEE) + _attempt_line(pod, now))
                attempt_id = str(pod.get("id"))
                pod_prefix = group_prefix + (_GAP if last_pod else _PIPE)
                leaves: list[str] = []
                if claims_by.get(attempt_id):
                    leaves.append(_files_line(claims_by[attempt_id], contested, attempt_id))
                leaves += [_pr_line(pr) for pr in prs_by.get(attempt_id, [])]
                leaves += [_question_line(q, now) for q in questions_by.get(attempt_id, [])]
                for leaf_index, leaf in enumerate(leaves):
                    lines.append(pod_prefix + (_ELBOW if leaf_index == len(leaves) - 1 else _TEE) + leaf)

    for line in _child_issue_lines(snapshot.get("child_issues") or []):
        lines.append(line)
    for glob, ids in sorted(contested.items()):
        lines.append(f"{{d}}contested{{/}}      {glob}   {{r}}{' ↔ '.join(sorted(ids))}{{/}}")
    return [clip(line, width) for line in lines]


def _child_issue_lines(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """One line per run that filed issues: `child issues   c72f #975 → #1601 #1602`."""
    by_run: dict[tuple[str, Any], list[int]] = {}
    for row in rows:
        number = row.get("issue")
        if number is None:
            continue
        by_run.setdefault((str(row.get("run") or row.get("attempt_id") or ""), row.get("parent_issue")), []).append(
            int(number)
        )
    out = []
    for (run, parent), numbers in sorted(by_run.items()):
        filed = " ".join(f"#{n}" for n in sorted(dict.fromkeys(numbers)))
        out.append(f"{{d}}child issues{{/}}   {run} {{b}}#{parent}{{/}} → {filed}")
    return out


# -------------------------------------------------------------------- the DOT


def _dot_id(kind: str, value: Any) -> str:
    return _quote(f"{kind}:{value}")


def _quote(text: Any) -> str:
    """One DOT string literal. Backslashes are escaped, so a label is inert text."""
    body = str(text).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")
    return f'"{body}"'


def _label(*parts: Any) -> str:
    """A multi-line DOT label: each part quoted as text, joined by a real `\\n`.

    Building it by hand would mean not escaping the parts; escaping the joined
    string would turn the line break into the two characters a reader sees as
    `\\n` in the rendered box.
    """
    return '"' + "\\n".join(_quote(p)[1:-1] for p in parts) + '"'


def render_dot(snapshot: Mapping[str, Any]) -> str:
    """The same graph as DOT, for `fleet graph --dot | dot -Tsvg -o fleet.svg`.

    Every identifier is quoted: run ids, model names and path globs all contain
    characters (`.`, `@`, `/`) that DOT would otherwise read as syntax.
    """
    attempts = [dict(a) for a in snapshot.get("attempts") or []]
    models = [dict(m) for m in snapshot.get("models") or []]
    claims = [dict(c) for c in snapshot.get("claims") or []]
    known = {str(a.get("id")) for a in attempts}
    contested = _contested(claims, known)

    lines = ["digraph fleet {", "  rankdir=LR;", '  node [shape=box, fontname="Helvetica"];']
    nodes: list[str] = []
    edges: list[str] = []

    for node in sorted({str(a.get("node") or "unassigned") for a in attempts}):
        nodes.append(f"  {_dot_id('node', node)} [label={_quote(node)}, shape=box3d];")
    for model in models:
        name = str(model.get("name"))
        nodes.append(f"  {_dot_id('model', name)} [label={_label(name, model.get('tier') or '?')}, shape=component];")
    for attempt in attempts:
        attempt_id = str(attempt.get("id"))
        label = _label(attempt_id, f"{row_ref(attempt)} {attempt.get('state')}")
        nodes.append(f"  {_dot_id('attempt', attempt_id)} [label={label}];")
        node = str(attempt.get("node") or "unassigned")
        model = str(attempt.get("model_name") or UNLEASED)
        if model == UNLEASED:
            nodes.append(f"  {_dot_id('model', UNLEASED)} [label={_quote(UNLEASED)}, shape=component];")
        edges.append(f"  {_dot_id('node', node)} -> {_dot_id('model', model)};")
        edges.append(f"  {_dot_id('model', model)} -> {_dot_id('attempt', attempt_id)};")
    for claim in claims:
        glob = str(claim.get("path_glob") or "")
        hot = glob in contested
        colour = ", color=red, fontcolor=red" if hot else ""
        nodes.append(f"  {_dot_id('file', glob)} [label={_quote(glob)}, shape=note{colour}];")
        edges.append(f"  {_dot_id('attempt', claim.get('attempt_id'))} -> {_dot_id('file', glob)}{_edge_colour(hot)};")
    for pr in snapshot.get("prs") or []:
        number = pr.get("pr")
        label = _label(f"PR #{number}", f"ci {pr.get('ci_status') or '—'}")
        nodes.append(f"  {_dot_id('pr', number)} [label={label}, shape=oval];")
        edges.append(f"  {_dot_id('attempt', pr.get('attempt_id'))} -> {_dot_id('pr', number)};")
    for question in snapshot.get("questions") or []:
        qid = str(question.get("qid") or "")
        nodes.append(f"  {_dot_id('question', qid)} [label={_quote(qid.upper())}, shape=diamond];")
        edges.append(f"  {_dot_id('attempt', question.get('attempt_id'))} -> {_dot_id('question', qid)};")
    for row in snapshot.get("child_issues") or []:
        number = row.get("issue")
        if number is None:
            continue
        nodes.append(f"  {_dot_id('issue', number)} [label={_quote(f'#{number}')}, shape=folder];")
        edges.append(f"  {_dot_id('attempt', row.get('attempt_id'))} -> {_dot_id('issue', number)};")

    lines += list(dict.fromkeys(nodes)) + list(dict.fromkeys(edges)) + ["}"]
    return "\n".join(lines) + "\n"


def _edge_colour(contested: bool) -> str:
    return " [color=red]" if contested else ""


# --------------------------------------------------------------------- cosmo


#: States whose name does not fit a Cosmo box next to an issue number.
_COSMO_STATE = {"needs_answer": "blocked", "ci_wait": "ci wait", "verifying": "verify"}


#: Cosmo draws a node as two 16-column boxes (id above value) and replaces any
#: text of 14+ characters with its first 12 and `..` — so 13 is the real limit.
COSMO_TEXT = 13


def _cosmo_label(text: str, width: int = COSMO_TEXT) -> str:
    """``text`` as Cosmo will show it whole: front-loaded, cut by us, never by Cosmo.

    A status one character over (`✗ parked infra`) loses the space after its
    mark rather than its last word.
    """
    text = " ".join(str(text).split())
    if len(text) == width + 1 and len(text) > 2 and text[1] == " ":
        text = text[0] + text[2:]
    return text if len(text) <= width else text[: width - 1] + "…"


def cosmo_document(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    """The snapshot as Cosmo's `{nodes: [{id, value}], edges: [{id, source, target}]}`.

    Same nodes and edges as :func:`render_dot`, with one difference: only the
    *contested* files become nodes.  Every claimed glob would drown the graph in
    leaves; the tree already lists them, and a file two pods both hold is the
    relationship a picture is for.
    """
    nodes: list[dict[str, str]] = []
    edges: list[dict[str, str]] = []
    labels: dict[str, str] = {}  # full id → the ≤14-column label Cosmo shows

    def node(full_id: str, value: str) -> str:
        """Register ``full_id`` once and return its label.

        Two ids that only differ past column 14 (`Qwen3.8-27B-FP8@a` and `@b`)
        must not fold into one node: on a collision the label keeps the tail,
        which is where deployments differ.
        """
        if full_id in labels:
            return labels[full_id]
        label = full_id[:8] + "…" + full_id[-4:] if full_id in ambiguous else _cosmo_label(full_id)
        while label in labels.values():
            label = label[:-1] + "'"
        labels[full_id] = label
        nodes.append({"id": label, "value": _cosmo_label(value)})
        return label

    def ref(full_id: str) -> str:
        return labels.get(full_id) or node(full_id, "")

    def edge(source: str, target: str) -> None:
        edges.append({"id": f"{source}->{target}", "source": source, "target": target})

    attempts = list(snapshot.get("attempts") or [])
    known = {str(a.get("id")) for a in attempts}
    # Deployment names that agree for 14 columns (`…FP8@a` / `…FP8@b`) all take
    # the tail form, so the first one does not get the ambiguous label.
    deployments = {str(m.get("name")) for m in snapshot.get("models") or []}
    deployments |= {str(a.get("model_name") or UNLEASED) for a in attempts}
    by_label: dict[str, set[str]] = {}
    for name in deployments:
        by_label.setdefault(_cosmo_label(name), set()).add(name)
    ambiguous = {name for names in by_label.values() if len(names) > 1 for name in names}
    node_names = [str(n.get("node") or "?") for n in snapshot.get("nodes") or []] or ["fleet"]
    for name in node_names:
        node(name, "node")
    models = {str(m.get("name")): m for m in snapshot.get("models") or []}
    pods_on: dict[str, int] = {}
    for attempt in attempts:
        deployment = str(attempt.get("model_name") or UNLEASED)
        pods_on[deployment] = pods_on.get(deployment, 0) + 1
    for name, model in models.items():
        n = pods_on.get(name, 0)
        model_id = node(name, f"{model.get('tier') or ''} {n} pod{'s' if n != 1 else ''}".strip())
        edge(node_names[0], model_id)
    for attempt in sorted(attempts, key=lambda a: (_state_order(str(a.get("state") or "")), str(a.get("id")))):
        attempt_id = str(attempt.get("id"))
        model_name = str(attempt.get("model_name") or UNLEASED)
        if model_name not in models and model_name not in labels:
            model_id = node(model_name, IDLE_LABEL if model_name != UNLEASED else "no lease yet")
            edge(ref(str(attempt.get("node") or node_names[0])), model_id)
        else:
            model_id = ref(model_name)
        state = str(attempt.get("state") or "")
        this = node(attempt_id, f"{row_ref(attempt)} {_COSMO_STATE.get(state, state)}")
        edge(model_id, this)
    for question in snapshot.get("questions") or []:
        owner = str(question.get("attempt_id") or "")
        if owner not in known:
            continue
        qid = node(str(question.get("qid") or "?").upper(), question_metadata(question)["category"])
        edge(ref(owner), qid)
    for pr in snapshot.get("prs") or []:
        owner = str(pr.get("attempt_id") or "")
        if owner not in known:
            continue
        state = "merged" if pr.get("merged") else f"ci {pr.get('ci_status') or '?'}"
        pr_id = node(f"PR {pr.get('pr')}", state)
        edge(ref(owner), pr_id)
    contested = _contested(list(snapshot.get("claims") or []), known)
    for path, holders in sorted(contested.items()):
        file_id = node(path.rsplit("/", 1)[-1] or path, "⚠ contested")
        for holder in sorted(holders):
            edge(ref(holder), file_id)
    for child in snapshot.get("child_issues") or []:
        owner = str(child.get("attempt_id") or "")
        if owner not in known:
            continue
        parent = child.get("parent_issue")
        child_id = node(f"#{child.get('issue')}", f"child of {f'#{parent}' if parent is not None else 'this run'}")
        edge(ref(owner), child_id)
    return {"nodes": nodes, "edges": edges}


# ---------------------------------------------------------------- one job's flow

#: The spine both shipped workflows share (workflows/bugfix.yaml, feature.yaml).
#: `fix` is where the attempts live; every other stage is a fact the ledger records.
STAGES: tuple[str, ...] = ("triage", "fix", "verify", "push", "ci", "review", "merge", "smoke", "close")
#: Which stage a run's *state* says it is in. Attempt-level states point at `fix`.
_STAGE_OF_STATE = {
    "queued": "fix",
    "admitted": "fix",
    "running": "fix",
    "needs_answer": "fix",
    "verifying": "verify",
    "pushed": "push",
    "ci_wait": "ci",
    "review": "review",
    "merging": "merge",
    "smoke": "smoke",
    "done": "close",
}
DONE, NOW, TODO, FAIL = "✓", "●", "○", "✗"


def _flow_facts(doc: Mapping[str, Any]) -> dict[str, Any]:
    """What the events say happened to this job, keyed by stage."""
    events = list(doc.get("events") or [])
    facts: dict[str, Any] = {"verified": False, "verdicts": [], "merged": False, "answered": set()}
    for e in events:
        kind, payload = str(e.get("kind")), e.get("payload") or {}
        if kind == "evidence" and payload.get("type") == "tests-red-green" and payload.get("ok", True):
            facts["verified"] = True
        elif kind == "verdict":
            facts["verdicts"].append(str(payload.get("verdict") or payload.get("state") or "verdict"))
        elif kind == "merge":
            facts["merged"] = True
        elif kind == "answer" and payload.get("qid"):
            facts["answered"].add(str(payload["qid"]).lower())
    prs = list(doc.get("prs") or [])
    facts["pr"] = prs[-1] if prs else None
    if facts["pr"] and facts["pr"].get("merged"):
        facts["merged"] = True
    return facts


def _attempt_value(attempt: Mapping[str, Any], now: datetime, sep: str = " ") -> str:
    """`✗ parked infra` for Cosmo (14 columns); the tree passes `sep=" · "`."""
    state = str(attempt.get("state") or "")
    if state in ("parked", "failed", "declined", "escalated"):
        detail = attempt.get("failure_class") or attempt.get("outcome") or ""
        return f"{FAIL} {state}{sep}{detail}" if detail else f"{FAIL} {state}"
    if state == "done":
        return f"{DONE} done"
    started = _parse_ts(attempt.get("started_at"))
    elapsed = fmt_short((now - started).total_seconds()) if started and not attempt.get("ended_at") else ""
    word = {"needs_answer": "blocked", "ci_wait": "ci wait"}.get(state, state)
    return f"{NOW} {word} {elapsed}".strip()


def stage_values(doc: Mapping[str, Any]) -> dict[str, str]:
    """`stage → status text` for every stage but `fix` (the attempts are `fix`)."""
    run = doc.get("run") or {}
    route = doc.get("route") or {}
    facts = _flow_facts(doc)
    state = str(run.get("state") or "")
    current = _STAGE_OF_STATE.get(state, "fix")
    reached = STAGES.index(current)
    terminal = state in ("parked", "declined", "escalated", "failed")

    def default(stage: str) -> str:
        i = STAGES.index(stage)
        if i < reached:
            return DONE
        if i == reached and not terminal:
            return NOW
        return TODO

    values = {"triage": f"{DONE} {route.get('change_class')}" if route else f"{DONE} routed"}
    values["verify"] = f"{DONE} red→green" if facts["verified"] else default("verify")
    pr = facts["pr"]
    values["push"] = f"{DONE} PR #{pr['pr']}" if pr else default("push")
    if pr and pr.get("ci_status"):
        status = str(pr["ci_status"])
        count = f" {pr.get('ci_green', 0)}/{pr.get('ci_total', 0)}" if pr.get("ci_total") else ""
        mark = DONE if status == "success" else FAIL if status in ("failure", "error") else NOW
        values["ci"] = f"{mark} {status}{count}"
    else:
        values["ci"] = default("ci")
    if facts["verdicts"]:
        last = facts["verdicts"][-1]
        holds = sum(1 for v in facts["verdicts"] if v == "held")
        values["review"] = f"{DONE if last == 'approved' else NOW} {last}" + (f" ×{holds}" if holds > 1 else "")
    else:
        values["review"] = default("review")
    values["merge"] = f"{DONE} merged" if facts["merged"] else default("merge")
    values["smoke"] = default("smoke")
    values["close"] = f"{DONE} closed" if state == "done" else default("close")
    return values


def flow_document(doc: Mapping[str, Any]) -> dict[str, Any]:
    """One job as Cosmo's `{nodes, edges}`: the stage spine, attempts (and retries)
    standing in for `fix`, questions and child issues hanging off the attempt
    that raised them.

    Node ids are the stage names and `attempt N`; values are the status in
    ≤14 columns (`✓ PR #1568`, `● blocked 3h24`, `✗ parked infra`).
    """
    now = _now(doc)
    values = stage_values(doc)
    facts = _flow_facts(doc)
    nodes: list[dict[str, str]] = []
    edges: list[dict[str, str]] = []

    def node(node_id: str, value: str) -> str:
        node_id = _cosmo_label(node_id)
        nodes.append({"id": node_id, "value": _cosmo_label(value)})
        return node_id

    def edge(source: str, target: str) -> None:
        edges.append({"id": f"{source}->{target}", "source": source, "target": target})

    attempts = sorted(doc.get("attempts") or [], key=lambda a: int(a.get("n") or 0))
    previous = node("triage", values["triage"])
    if not attempts:
        previous_id = node("fix", TODO)
        edge(previous, previous_id)
        previous = previous_id
    for attempt in attempts:
        this = node(f"attempt {attempt.get('n')}", _attempt_value(attempt, now))
        edge(previous, this)
        aid = str(attempt.get("id"))
        for q in doc.get("questions") or []:
            if str(q.get("attempt_id")) != aid:
                continue
            qid = str(q.get("qid") or "?")
            answered = qid.lower() in facts["answered"]
            # Cosmo has only 13 columns: keep the whole category here;
            # the question screen and text tree show the route and TTL.
            status = f"{DONE} answered" if answered else f"{NOW} {question_metadata(q)['category']}"
            if q.get("archived"):
                status = "archived · " + str(q.get("archive_reason") or "attempt ended")
                if q.get("superseded_by"):
                    status += " → " + str(q["superseded_by"])
            edge(this, node(qid.upper(), status))
        for child in doc.get("child_issues") or []:
            if str(child.get("attempt_id")) == aid and child.get("issue") is not None:
                edge(this, node(f"#{child['issue']}", "child issue"))
        previous = this
    for stage in STAGES[2:]:
        this = node(stage, values[stage])
        edge(previous, this)
        previous = this
    return {"nodes": nodes, "edges": edges, "renderNodeId": True}


def render_gantt(doc: Mapping[str, Any], width: int = 120) -> list[str]:
    """One job as a time chart: each attempt is a bar of wall clock.

    This is the tuning view `fleet graph` was missing — order and state are in
    the Cosmo spine; *where the minutes went* is here. Pure function of the
    same run document as `render_flow`.
    """
    run = doc.get("run") or {}
    now = _now(doc)
    attempts = sorted(doc.get("attempts") or [], key=lambda a: int(a.get("n") or 0))
    if not attempts:
        return [" {d}no attempts{/}"]
    spans: list[tuple[str, datetime, datetime, str]] = []
    for attempt in attempts:
        started = _parse_ts(attempt.get("started_at")) or _parse_ts(attempt.get("created_at"))
        ended = _parse_ts(attempt.get("ended_at")) or now
        if started is None:
            continue
        if ended < started:
            ended = started
        label = f"attempt {attempt.get('n')}"
        state = str(attempt.get("state") or "")
        spans.append((label, started, ended, state))
    if not spans:
        return [" {d}no timed attempts{/}"]
    t0 = min(s[1] for s in spans)
    t1 = max(s[2] for s in spans)
    total = max((t1 - t0).total_seconds(), 1.0)
    label_w = max(len(s[0]) for s in spans)
    bar_w = max(10, min(60, width - label_w - 24))
    head = (
        f" {{w}}{row_ref(run)}{{/}} {run.get('name') or ''}   {{d}}"
        f"{run.get('repo') or ''} · {run.get('workflow') or ''} · "
        f"{fmt_elapsed(total)} wall{{/}}"
    )
    lines = [head]
    for label, started, ended, state in spans:
        colour = _colour(state)
        offset = int(((started - t0).total_seconds() / total) * bar_w)
        filled = max(1, int(((ended - started).total_seconds() / total) * bar_w))
        offset = min(offset, bar_w - 1)
        filled = min(filled, bar_w - offset)
        bar = " " * offset + "█" * filled
        bar = bar.ljust(bar_w)
        elapsed = (ended - started).total_seconds()
        lines.append(f" {label.ljust(label_w)}  {{{colour}}}{bar}{{/}}  {{d}}{fmt_elapsed(elapsed)} · {state}{{/}}")
    return [clip(line, width) for line in lines]


def render_flow(doc: Mapping[str, Any], width: int) -> list[str]:
    """The same job as a progress tree: the head says how far along, every row
    says `mark word · detail`, attempts hang under `fix` with their questions and
    child issues, the first unreached stage names what it waits on, and the
    unreached tail collapses to one row. Same shape as a Claude Code workflow's
    progress tree, which is where the form came from.
    """
    run = doc.get("run") or {}
    now = _now(doc)
    state = str(run.get("state") or "")
    terminal = state in ("parked", "declined", "escalated", "failed")
    facts = _flow_facts(doc)
    attempts = sorted(doc.get("attempts") or [], key=lambda a: int(a.get("n") or 0))
    text = _text_values(doc, attempts, terminal)
    done = sum(1 for v in text.values() if v.startswith(DONE))
    head = (
        f" {{w}}{row_ref(run)}{{/}} {run.get('name') or ''}   {{d}}{run.get('repo') or ''} · "
        f"{run.get('workflow') or ''} · run {run.get('id')} · {{/}}"
        + _mark_state(state)
        + f" {{d}}· {done} of {len(STAGES)} stages{{/}}"
    )
    lines = [clip(head, width)]

    # The unreached tail: every TODO stage after the first unreached one folds
    # into one row, because seven bare `○` rows say nothing the head did not.
    unreached = [s for s in STAGES if text[s].startswith(TODO)]
    first_open = None if terminal or not unreached else unreached[0]
    tail = [s for s in unreached if s != first_open]
    if len(tail) < 2:
        tail = []
    rows: list[tuple[str, str]] = [(s, text[s]) for s in STAGES if s not in tail]
    if tail:
        rows.append((" · ".join(tail), f"{TODO} not reached"))

    for i, (name, value) in enumerate(rows):
        last = i == len(rows) - 1
        gap = " " if len(name) <= 8 else "   "
        lines.append(f" {'└─' if last else '├─'} {name:<8}{gap}{_colour_value(value)}")
        if name != "fix":
            continue
        stem = "   " if last else "│  "
        for j, attempt in enumerate(attempts):
            last_attempt = j == len(attempts) - 1
            aid = str(attempt.get("id") or f"attempt {attempt.get('n')}")
            status = _colour_value(_attempt_text(attempt, now))
            lines.append(f" {stem}{'└─' if last_attempt else '├─'} {aid:<8} {status}")
            leaves = _attempt_leaves(doc, aid, facts, now)
            sub = stem + ("   " if last_attempt else "│  ")
            for k, (label, status) in enumerate(leaves):
                tee = "└─" if k == len(leaves) - 1 else "├─"
                lines.append(f" {sub}{tee} {label} {status}")
    return [clip(line, width) for line in lines]


def _attempt_text(attempt: Mapping[str, Any], now: datetime) -> str:
    """The tree's attempt row: Cosmo's value with ` · ` before the detail, and how long a done attempt took."""
    value = _attempt_value(attempt, now, " · ")
    started, ended = _parse_ts(attempt.get("started_at")), _parse_ts(attempt.get("ended_at"))
    if value == f"{DONE} done" and started and ended:
        return f"{value} · {fmt_short((ended - started).total_seconds())}"
    return value


def _attempt_leaves(doc: Mapping[str, Any], aid: str, facts: Mapping[str, Any], now: datetime) -> list[tuple[str, str]]:
    """What hangs off one attempt: its questions (with the question itself) and child issues."""
    leaves: list[tuple[str, str]] = []
    for q in doc.get("questions") or []:
        if str(q.get("attempt_id")) != aid:
            continue
        age = (now - (_parse_ts(q.get("ts")) or now)).total_seconds()
        left = float(q.get("ttl_s") or 14400) - age
        qid = str(q.get("qid", "")).upper()
        if q.get("archived"):
            status = "{d}archived · " + str(q.get("archive_reason") or "attempt ended")
            if q.get("superseded_by"):
                status += " → " + str(q["superseded_by"])
            status += "{/}"
        elif qid.lower() in facts["answered"]:
            status = _colour_value(f"{DONE} answered")
        else:
            status = _colour_value(f"{NOW} {question_label(q)} · ttl {fmt_short(left)}")
            if q.get("summary"):
                status += f' {{d}}· "{q["summary"]}"{{/}}'
        leaves.append((f"{{r}}{qid:<8}{{/}}", status))
    for child in doc.get("child_issues") or []:
        if str(child.get("attempt_id")) == aid and child.get("issue") is not None:
            leaves.append((f"#{child['issue']:<7}", "{d}child issue{/}"))
    return leaves


def _text_values(doc: Mapping[str, Any], attempts: Sequence[Mapping[str, Any]], terminal: bool) -> dict[str, str]:
    """`stage → mark word · detail` for the tree, from the same facts Cosmo draws.

    Cosmo's values stay at ≤14 columns (`✓ PR #1568`); the tree has the room to
    say `✓ done · PR #1568`, and to say what a `○` stage is waiting on.
    """
    values = stage_values(doc)
    run = doc.get("run") or {}
    state = str(run.get("state") or "")
    reached = STAGES.index(_STAGE_OF_STATE.get(state, "fix"))
    out: dict[str, str] = {}
    waiting_on: str | None = None
    for stage in STAGES:
        value = values.get(stage, TODO)
        mark, _, rest = value.partition(" ")
        if stage == "fix":
            last = attempts[-1] if attempts else None
            if last is None:
                text = f"{TODO} {state or 'queued'}"
            elif reached > STAGES.index("fix"):
                text = f"{DONE} done · {len(attempts)} attempt{'' if len(attempts) == 1 else 's'}"
            elif terminal:
                detail = last.get("failure_class") or last.get("outcome") or ""
                text = f"{FAIL} {state}" + (f" · {detail}" if detail else "")
            else:
                text = f"{NOW} attempt {last.get('n')}"
            waiting_on = "fix" if last is None or text.startswith(DONE) else str(last.get("id"))
        elif mark == TODO:
            text = f"{TODO} waiting on {waiting_on}" if waiting_on and not terminal else TODO
            waiting_on = None  # only the first unreached stage names its blocker
        elif mark == DONE:
            if stage in ("triage", "verify", "push"):
                text = f"{DONE} done · {rest}" if rest else f"{DONE} done"
            elif stage == "ci":
                text = _ci_text(mark, rest)
            else:
                text = value if rest else f"{DONE} done"
            waiting_on = stage
        elif mark == NOW:
            text = _ci_text(mark, rest) if stage == "ci" else (value if rest else f"{NOW} running")
            waiting_on = stage
        else:
            text = value
            waiting_on = stage
        out[stage] = text
    return out


def _ci_text(mark: str, rest: str) -> str:
    status, _, count = rest.partition(" ")
    return f"{mark} {status}" + (f" · {count} checks" if count else "")


def _colour_value(value: str) -> str:
    key = "g" if value.startswith(DONE) else "a" if value.startswith(NOW) else "r" if value.startswith(FAIL) else "d"
    return "{" + key + "}" + value + "{/}"


def _mark_state(state: str) -> str:
    return "{" + _colour(state) + "}" + state + "{/}"


# ---------------------------------------------------------------- the runs graph
#
# `fleet graph --once` (spec §12c): the ledger as it actually is, one edge at a
# time — run → attempt → claimed file · PR, and run → child issue. Unlike
# :func:`cosmo_document` (a deployment picture) this hangs off *runs*, so a
# retry is a new branch under the same run, and a file two pods fight over is
# the one relationship that gets a red edge and a line of its own.
#
# The renderer is a function of one dict — `runs_document()`'s output — and
# nothing else: no clock, no client, no terminal. The dict is assembled from
# exactly three ledger reads (`stats_for_watch`, `active_claims`,
# `list_run_events`), so the view invents no data the ledger does not already
# hold.


def runs_document(
    stats: Mapping[str, Any],
    claims: Sequence[Mapping[str, Any]],
    events_by_run: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, Any]:
    """Join the three ledger reads into the runs-graph document.

    `stats` is `stats_for_watch()` (its `active` rows are the attempts, already
    grouped by `run_id`), `claims` is `active_claims()`, and `events_by_run`
    maps a run id to its `list_run_events()` rows. A claim or event whose attempt
    is not on the picture is dropped, never invented: the graph is a join, and a
    join that makes up its right-hand side is a lie. PRs are assembled from the
    `push` payloads' `pr` with the same rules the ledger itself uses
    (:func:`fleet.store.prs_from_rows`); child issues are the
    `gitea.issue.create` tool calls. Runs sort by repo then issue, so the tree
    is stable to read down.
    """
    runs: dict[str, dict[str, Any]] = {}
    for attempt in stats.get("active") or []:
        run_id = str(attempt.get("run_id") or "")
        if not run_id:
            continue
        run = runs.setdefault(
            run_id,
            {
                "id": run_id,
                "repo": attempt.get("repo"),
                "issue": attempt.get("issue"),
                "ref": attempt.get("ref"),
                "name": attempt.get("name"),
                "workflow": attempt.get("run_workflow"),
                "attempts": [],
                "claims": [],
                "prs": [],
                "child_issues": [],
            },
        )
        run["attempts"].append(dict(attempt))

    run_of_attempt = {str(attempt.get("id")): run_id for run_id, run in runs.items() for attempt in run["attempts"]}
    for claim in claims:
        run_id = run_of_attempt.get(str(claim.get("attempt_id") or ""))
        if run_id is not None:
            runs[run_id]["claims"].append(dict(claim))

    for run in runs.values():
        events = [dict(e) for e in events_by_run.get(run["id"], [])]
        pr_rows = [e for e in events if str(e.get("kind")) in ("push", "ci", "merge")]
        run["prs"] = [pr for _, pr in sorted(prs_from_rows(pr_rows).items())]
        run["child_issues"] = [
            {"attempt_id": e.get("attempt_id"), "issue": (e.get("payload") or {}).get("issue")}
            for e in events
            if str(e.get("kind")) == "tool.call"
            and (e.get("payload") or {}).get("tool") == "gitea.issue.create"
            and (e.get("payload") or {}).get("issue") is not None
        ]

    ordered = sorted(
        runs.values(),
        key=lambda r: (
            str(r.get("repo") or ""),
            int(r.get("issue")) if r.get("issue") is not None else 10**9,
            str(r.get("name") or ""),
            r["id"],
        ),
    )
    return {"now": stats.get("now"), "runs": ordered}


def _runs_attempt_line(attempt: Mapping[str, Any], now: datetime) -> str:
    """One attempt's row: id, coloured state (with its failure detail), elapsed, tokens."""
    state = str(attempt.get("state") or "")
    detail = str(attempt.get("failure_class") or attempt.get("outcome") or attempt.get("reason") or "")
    colour = _colour(state)
    word = f"{state} · {detail}" if detail and state in ("parked", "failed", "escalated", "declined") else state
    started = _parse_ts(attempt.get("started_at"))
    ended = _parse_ts(attempt.get("ended_at"))
    elapsed = ((ended or now) - started).total_seconds() if started else None
    tokens = sum(int(attempt.get(k) or 0) for k in ("tokens_in", "tokens_out", "tokens_cache"))
    return f"{attempt.get('id')}  {{{colour}}}{word}{{/}}  {{d}}{fmt_elapsed(elapsed)} · {fmt_tokens(tokens)}{{/}}"


def render_runs(doc: Mapping[str, Any], width: int = 120) -> list[str]:
    """The runs graph as a tree: `run → attempt → (files · PR)`, child issues as
    the run's last child, contested globs named at the bottom.

    Returns marked-up lines (see `cli/render.py`), each clipped to `width`. An
    empty fleet returns one line saying so, rather than an empty list: a command
    that prints nothing reads as a command that failed.
    """
    runs = [dict(r) for r in doc.get("runs") or []]
    if not runs:
        return [" {d}no open runs{/}"]
    now = _now(doc)
    known = {str(a.get("id")) for run in runs for a in run.get("attempts") or []}
    contested = _contested([dict(c) for run in runs for c in run.get("claims") or []], known)

    lines: list[str] = []
    for run in runs:
        attempts = [dict(a) for a in run.get("attempts") or []]
        children = sorted({int(c.get("issue")) for c in run.get("child_issues") or [] if c.get("issue") is not None})
        claims_by = _by_attempt(run.get("claims") or [])
        prs_by = _by_attempt(run.get("prs") or [])
        head = (
            f" {{w}}{row_ref(run)} {run.get('name') or ''}{{/}}  "
            f"{{d}}{run.get('repo') or ''} · {run.get('workflow') or ''} · "
            f"{len(attempts)} pod{'' if len(attempts) == 1 else 's'}{{/}}"
        ).rstrip()
        lines.append(head)
        child_line = bool(children)
        for attempt_index, attempt in enumerate(attempts):
            last_attempt = attempt_index == len(attempts) - 1 and not child_line
            lines.append((_ELBOW if last_attempt else _TEE) + _runs_attempt_line(attempt, now))
            attempt_id = str(attempt.get("id"))
            stem = _GAP if last_attempt else _PIPE
            leaves: list[str] = []
            if claims_by.get(attempt_id):
                leaves.append(_files_line(claims_by[attempt_id], contested, attempt_id))
            leaves += [_pr_line(pr) for pr in prs_by.get(attempt_id, [])]
            for leaf_index, leaf in enumerate(leaves):
                lines.append(stem + (_ELBOW if leaf_index == len(leaves) - 1 else _TEE) + leaf)
        if child_line:
            lines.append(_ELBOW + "{d}child issues{/}   " + " ".join(f"#{n}" for n in children))
    for glob, ids in sorted(contested.items()):
        lines.append(f"{{d}}contested{{/}}      {glob}   {{r}}{' ↔ '.join(sorted(ids))}{{/}}")
    return [clip(line, width) for line in lines]
