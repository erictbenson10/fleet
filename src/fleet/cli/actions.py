"""The non-curses verbs: `answer eject pause resume caps route held digest` (spec §7).

Each one is a thin, scriptable wrapper over :class:`~fleet.cli.client.FleetClient`
and each write carries `by` (defaults to `$USER`) so the event log says who did
it.  Runs are addressed the way a human says them out loud — a run id (`7f3a`),
an attempt id (`7f3a.2`) or the run's slug — and :func:`resolve_attempt` turns
that into the attempt the daemon knows about.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import click

from fleet.cli.client import FleetClient, FleetError
from fleet.cli.render import row_ref, strip, to_ansi
from fleet.cli.tui import TOOL_NAMES, fmt_short, fmt_tokens
from fleet.harness import tmux
from fleet.queue import parse_target

#: How far back `fleet graph --all` reaches for attempts that already ended.
GRAPH_ENDED_WINDOW_H = 24


class ResolveError(FleetError):
    """The identifier did not name exactly one attempt."""


def _candidates(client: FleetClient) -> list[dict[str, Any]]:
    stats = client.status()
    rows = [dict(a) for a in stats.get("active") or []]
    known = {r.get("id") for r in rows}
    for item in stats.get("parked") or []:
        if item.get("attempt") not in known:
            rows.append({"id": item.get("attempt"), "run_id": item.get("run"), "name": "", "n": item.get("n", 1)})
    return rows


def resolve_attempt(client: FleetClient, ident: str) -> str:
    """`7f3a.2` → itself; `7f3a` or `dead-package-report-button` → its latest attempt."""
    ident = ident.strip()
    if "." in ident:
        return ident
    matches = [r for r in _candidates(client) if ident in (r.get("run_id"), r.get("name"))]
    if not matches:
        raise ResolveError(f"no active run matches {ident!r} (use a run id, an attempt id, or the run name)")
    matches.sort(key=lambda r: int(r.get("n") or 0))
    return str(matches[-1]["id"])


def _echo(payload: Any, as_json: bool, human: str) -> None:
    if as_json:
        click.echo(json.dumps(payload, indent=2, sort_keys=True, default=str))
    else:
        click.echo(to_ansi(human))


json_option = click.option("--json", "as_json", is_flag=True, help="Print the raw response instead of a line.")


def _post_answer(client: FleetClient, qid: str, body: str, by: str) -> tuple[dict[str, Any], str]:
    """Resolve a bare option number to the sentence the pod offered, then post it."""
    from fleet.cli.tui import option_for

    body = body.strip()
    if body.isdigit():
        question = next((q for q in client.questions() if str(q.get("qid", "")).lower() == qid.lower()), None)
        if question is None:
            raise click.UsageError(f"no open question {qid.upper()} to pick option {body} from")
        resolved = option_for(question, body)
        if resolved == body:
            n = len(question.get("options") or [])
            raise click.UsageError(f"{qid.upper()} has {n} option(s); {body} is not one of them")
        body = resolved
    return client.answer(qid.lower(), body, by), body


@click.command("q")
@click.argument("qid", required=False)
@click.argument("text", nargs=-1)
@click.option("--all", "show_all", is_flag=True, help="Print every question whole, not the list.")
@click.option("--width", type=int, default=None, help="Wrap at this many columns (default: the terminal).")
@json_option
@click.pass_obj
def questions_cmd(
    obj: Any, qid: str | None, text: Sequence[str], show_all: bool, width: int | None, as_json: bool
) -> None:
    """Questions, grouped by pod. `fleet q QID` reads one; `fleet q QID 2` answers."""
    from fleet.cli.render import to_ansi
    from fleet.cli.tui import _age, attention_rows, pods_by_attempt, question_brief, question_head, question_lines
    from fleet.questions import question_label

    client = obj.client()
    if qid and text:
        payload, body = _post_answer(client, qid, " ".join(text), obj.by)
        _echo(payload, as_json, f" {{g}}answered{{/}} {qid.upper()} → {body}")
        return
    questions = client.questions()
    if qid:
        questions = [q for q in questions if str(q.get("qid", "")).lower() == qid.lower()]
        if not questions:
            raise click.UsageError(f"no open question {qid.upper()}")
    if as_json:
        click.echo(json.dumps(questions, indent=2, default=str))
        return
    if not questions:
        click.echo(" no open questions")
        return
    stats = client.status()
    w = width or shutil.get_terminal_size((120, 40)).columns
    out: list[str] = []
    if not (qid or show_all):
        for row in attention_rows(stats, questions_only=True):
            if row.kind == "pod":
                p = row.pod
                issue = f"#{p.get('issue')} " if p.get("issue") not in (None, "") else ""
                out.append(
                    f" {{w}}{p.get('id')}{{/}}  {issue}{p.get('name') or p.get('run_name') or ''}  "
                    f"{{d}}{p.get('state') or ''}{{/}}"
                )
                continue
            q = row.question or {}
            left = float(q.get("ttl_s", 14400)) - (_age(stats, q.get("ts")) or 0.0)
            label = question_label(q)
            brief = question_brief(q, max(w - 27 - len(label), 12))
            out.append(
                f"    {{r}}{str(q.get('qid', '?')).upper()}{{/}}  {{a}}[{label}]{{/}} {brief}  "
                f"{{d}}ttl {fmt_short(left)}{{/}}"
            )
        out.append(" {d}fleet q QID · fleet q QID N answers{/}")
        click.echo(to_ansi("\n".join(out)))
        return
    pods = pods_by_attempt(stats)
    for q in questions:
        pod = pods.get(str(q.get("attempt_id")))
        out.append(question_head(q, stats, pod=pod))
        out.extend(question_lines(q, w, pod=pod))
        n = len(q.get("options") or [])
        how = f"fleet q {q.get('qid')} 1..{n}" if n else f'fleet q {q.get("qid")} "…"'
        out.append("  " + "{d}→ " + how + "{/}")
        out.append("")
    click.echo(to_ansi("\n".join(out)))


@click.command("answer")
@click.argument("qid")
@click.argument("text", nargs=-1, required=True)
@json_option
@click.pass_obj
def answer_cmd(obj: Any, qid: str, text: Sequence[str], as_json: bool) -> None:
    """Same as `fleet q QID 2` — kept for scripts."""
    payload, body = _post_answer(obj.client(), qid, " ".join(text), obj.by)
    _echo(payload, as_json, f" {{g}}answered{{/}} {qid.upper()} → {body}")


@click.command("eject")
@click.argument("run")
@click.argument("reason")
@json_option
@click.pass_obj
def eject_cmd(obj: Any, run: str, reason: str, as_json: bool) -> None:
    """Stop an attempt and decline it: `fleet eject 7f3a "wrong issue"`."""
    client = obj.client()
    attempt_id = resolve_attempt(client, run)
    payload = client.eject(attempt_id, reason, obj.by)
    _echo(payload, as_json, f" {{r}}ejected{{/}} {attempt_id} — {reason}")


def _one_target(run: str | None, all_: bool, verb: str) -> None:
    """`RUN` and `--all` name different things, so giving both is a mistake.

    It used to be a *silent* mistake: `fleet pause 7f3a --all` paused the whole
    fleet and said nothing about the run the operator had actually named
    (cornerstone/fleet#70). Refusing is the only safe reading — the two
    intentions are not orderable, and guessing either one is wrong half the
    time.
    """
    if run and all_:
        raise click.UsageError(f"{verb}: give a RUN or --all, not both")
    if not run and not all_:
        raise click.UsageError("give a RUN or --all")


@click.command("pause")
@click.argument("run", required=False)
@click.option("--all", "all_", is_flag=True, help="Pause the whole daemon (kv.paused).")
@click.option(
    "--drain",
    is_flag=True,
    help="Also drain: let in-flight attempts finish before the pods stop (with --all).",
)
@json_option
@click.pass_obj
def pause_cmd(obj: Any, run: str | None, all_: bool, drain: bool, as_json: bool) -> None:
    """Pause one attempt after its current tool call, or the whole fleet with --all."""
    _one_target(run, all_, "pause")
    client = obj.client()
    if all_:
        payload = client.pause(obj.by, drain=drain)
        tail = " — no new admissions, pods stop after the current tool call"
        if drain:
            tail = " — no new admissions; in-flight attempts may finish (draining), pods stop on the current tool call"
        _echo(payload, as_json, " {a}fleet paused{/}" + tail)
        return
    if drain:
        raise click.UsageError("--drain is only valid with --all")
    attempt_id = resolve_attempt(client, run)
    payload = client.set_policy(attempt_id, {"paused": True}, obj.by)
    _echo(payload, as_json, f" {{a}}paused{{/}} {attempt_id}")


@click.command("resume")
@click.argument("run", required=False)
@click.option("--all", "all_", is_flag=True, help="Resume the whole daemon.")
@json_option
@click.pass_obj
def resume_cmd(obj: Any, run: str | None, all_: bool, as_json: bool) -> None:
    """Undo a pause, for one attempt or for the fleet."""
    _one_target(run, all_, "resume")
    client = obj.client()
    if all_:
        payload = client.resume(obj.by)
        _echo(payload, as_json, " {g}fleet resumed{/}")
        return
    attempt_id = resolve_attempt(client, run)
    payload = client.set_policy(attempt_id, {"paused": False}, obj.by)
    _echo(payload, as_json, f" {{g}}resumed{{/}} {attempt_id}")


def apply_caps(current: Sequence[str], changes: Sequence[str]) -> list[str]:
    """`['git.diff'] + ['+tests.run', '-git.diff']` → `['tests.run']`, in §6 order.

    An empty current list means "nothing declared yet", which the sentinel reads
    as *allow all*; the first `+tool` therefore starts from the full tool list
    minus nothing, and the first `-tool` starts from the full list.
    """
    unknown = [c for c in changes if c.lstrip("+-") not in TOOL_NAMES]
    if unknown:
        raise ResolveError(f"unknown tool(s): {', '.join(unknown)}; known: {', '.join(TOOL_NAMES)}")
    selected = set(current) if current else set(TOOL_NAMES)
    for change in changes:
        tool = change.lstrip("+-")
        if change.startswith("-"):
            selected.discard(tool)
        else:
            selected.add(tool)
    return [t for t in TOOL_NAMES if t in selected]


# `-git.push` looks like a bundle of short options to click. `ignore_unknown_options`
# passes it through, and dropping `-h` from this command's help aliases stops
# `-git.push` from being read as `-h`.
@click.command("caps", context_settings={"ignore_unknown_options": True, "help_option_names": ["--help"]})
@click.argument("run")
@click.argument("changes", nargs=-1, type=click.UNPROCESSED)
@json_option
@click.pass_obj
def caps_cmd(obj: Any, run: str, changes: Sequence[str], as_json: bool) -> None:
    """Show or edit an attempt's tool allowlist: `fleet caps 7f3a +tests.run -git.push`."""
    client = obj.client()
    attempt_id = resolve_attempt(client, run)
    doc = client.attempt(attempt_id)
    policy = (doc.get("attempt") or {}).get("policy") or {}
    current = list(policy.get("tools") or [])
    if not changes:
        shown = ", ".join(current) if current else "all (none declared)"
        _echo({"attempt": attempt_id, "tools": current}, as_json, f" caps {attempt_id}: {shown}")
        return
    tools = apply_caps(current, changes)
    payload = client.set_policy(attempt_id, {"tools": tools}, obj.by)
    _echo(payload, as_json, f" {{g}}caps{{/}} {attempt_id}: {', '.join(tools) or 'none'}")


def known_routing(config: str | None) -> tuple[list[str], list[str]]:
    """`(workflow names, change classes)` this fleet actually has.

    Both are *deployment* facts, not constants: the workflows are whatever files
    sit in `workflows/`, and the change classes are whatever `config.yaml`
    declares. That is why this cannot be a `click.Choice` on the decorator —
    the choices are not known until `--config`/`$FLEET_CONFIG` has been read.
    A directory or config we cannot read yields an empty list, which
    :func:`_check_choice` treats as "cannot validate" rather than "nothing is
    valid": refusing every value because a config file moved would be worse
    than the bug this closes (cornerstone/fleet#71).
    """
    from fleet import config as config_mod
    from fleet.workflow import load_workflows, workflows_dir

    try:
        cfg = config_mod.load(config)
    except Exception:  # noqa: BLE001 - a broken config must not break `route`
        return [], []
    try:
        names = sorted(load_workflows(workflows_dir(config), cfg))
    except Exception:  # noqa: BLE001 - one invalid workflow file, same reasoning
        names = []
    return names, sorted(cfg.change_classes)


def _check_choice(value: str | None, known: Sequence[str], option: str) -> None:
    """Reject a value the fleet has no definition for, naming what it does have."""
    if value is None or not known or value in known:
        return
    raise click.UsageError(f"{option}: unknown value {value!r}; this fleet has: {', '.join(known)}")


@click.command("route")
@click.argument("issue", type=int)
@click.option("--repo", required=True, help="owner/name, e.g. cornerstone/corner")
@click.option("--to", "owner", type=click.Choice(["agent", "human"]), required=True, help="Who owns the issue.")
@click.option("--workflow", default=None, help="A workflow name from workflows/ (bugfix | bugbash | review | triage).")
@click.option(
    "--change-class", "change_class", default=None, help="A change class from config.yaml (code-shaped | risky-diff …)."
)
@click.option("--config", default=None, envvar="FLEET_CONFIG", help="Path to config.yaml (or $FLEET_CONFIG).")
@json_option
@click.pass_obj
def route_cmd(
    obj: Any,
    issue: int,
    repo: str,
    owner: str,
    workflow: str | None,
    change_class: str | None,
    config: str | None,
    as_json: bool,
) -> None:
    """Correct the routing decision for an issue: `fleet route 1420 --repo … --to human`."""
    workflows, change_classes = known_routing(config)
    _check_choice(workflow, workflows, "--workflow")
    _check_choice(change_class, change_classes, "--change-class")
    client = obj.client()
    patch = {"owner": owner, "workflow": workflow, "change_class": change_class}
    payload = client.route(repo, issue, {k: v for k, v in patch.items() if v is not None}, obj.by)
    _echo(payload, as_json, f" {{g}}routed{{/}} {repo}#{issue} → owner:{owner}")


@click.command("run")
@click.argument("target", required=False)
@click.option("--workflow", default=None, help="bugfix | bugbash | review | triage (default: the trigger's).")
@click.option("--harness", default=None, help="dsh | claude-code | fake — overrides the workflow's pod.")
@click.option("--model", "model", default=None, help="Model group to run on, e.g. Qwen3.8-27B-FP8.")
@click.option("--priority", type=click.Choice(["low", "medium", "high", "critical"]),
              help="Recorded operator override; budgets and review gates still apply.")
@click.option(
    "--subject",
    "subjects",
    multiple=True,
    help="A subject ref for a submit workflow, e.g. sha256:<hash>. Repeatable: one run each, one batch.",
)
@click.option("--repo", default=None, help="owner/name for a --subject run (default: the fleet's first repo).")
@click.option(
    "--interactive",
    is_flag=True,
    help="Host the pod in a tmux session `fleet attach` can join.",
)
@json_option
@click.pass_obj
def run_cmd(
    obj: Any,
    target: str | None,
    workflow: str | None,
    harness: str | None,
    model: str | None,
    priority: str | None,
    subjects: Sequence[str],
    repo: str | None,
    interactive: bool,
    as_json: bool,
) -> None:
    """Queue a run now: `fleet run cornerstone/corner#1420 --harness claude-code`.

    Or queue a subject-keyed one (#222):
    `fleet run --workflow plan-extract --subject sha256:<hash>`. `--subject`
    repeats, and repeats make one batch of one run each.

    The run is *queued*, not started: admission still applies every budget,
    lease and seat rule, so a hand-queued run cannot jump the model plane's
    limits — it only jumps the label scan.
    """
    if subjects:
        if target:
            raise click.UsageError("give an issue target or --subject, not both: a run is keyed by one of them")
        if not workflow:
            raise click.UsageError("--workflow is required with --subject (e.g. --workflow plan-extract)")
        patch = {"workflow": workflow, "model": model, "priority": priority, "subjects": [{"ref": s} for s in subjects]}
        payload = obj.client().create_run(repo or "", None, {k: v for k, v in patch.items() if v}, obj.by)
        runs = payload.get("runs") or []
        _echo(
            payload,
            as_json,
            f" {{g}}queued{{/}} {len(runs)} run(s) in batch {payload.get('batch', '?')}  "
            f"{{d}}{workflow} · {payload.get('repo', '')}{{/}}\n"
            + "\n".join(f"   {r.get('run')}  {r.get('name') or ''}" for r in runs),
        )
        return
    if not target:
        raise click.UsageError("give an issue target (owner/repo#123) or --subject <ref>")
    repo, issue = parse_target(target)
    patch = {"workflow": workflow, "harness": harness, "model": model, "priority": priority, "interactive": interactive}
    payload = obj.client().create_run(repo, issue, {k: v for k, v in patch.items() if v}, obj.by)
    where = f"{repo}#{issue}"
    extra = " · ".join(x for x in (harness, model, "interactive" if interactive else "") if x)
    _echo(
        payload,
        as_json,
        f" {{g}}queued{{/}} {payload.get('run', '?')} ({payload.get('name') or where}) → attempt "
        f"{payload.get('attempt', '?')}" + (f"  {{d}}{extra}{{/}}" if extra else ""),
    )


@click.command("say")
@click.argument("run")
@click.argument("text", nargs=-1, required=True)
@json_option
@click.pass_obj
def say_cmd(obj: Any, run: str, text: Sequence[str], as_json: bool) -> None:
    """Say something to a running pod: `fleet say 7f3a "use the golden resolver"`.

    The pod reads it on its next fleet-mcp tool call, so a message lands within
    one tool call rather than instantly — a pod deep in a model turn is not
    interruptible, and pretending otherwise would only lose the message.
    """
    client = obj.client()
    attempt_id = resolve_attempt(client, run)
    body = " ".join(text)
    payload = client.say(attempt_id, body, obj.by)
    _echo(payload, as_json, f" {{g}}sent{{/}} to {attempt_id} — delivered on its next tool call")


@click.command("attach")
@click.argument("run")
@click.option("--print", "print_only", is_flag=True, help="Print the command instead of running it.")
@click.pass_obj
def attach_cmd(obj: Any, run: str, print_only: bool) -> None:
    """Join an interactive pod's terminal: `fleet attach 7f3a`.

    Only pods queued with `fleet run --interactive` have a session to join;
    everything else runs headless, and `fleet say` is how you talk to those.
    Attaching works on the node the pod runs on, so from a laptop this prints
    the command to run there rather than pretending to connect.
    """
    client = obj.client()
    attempt_id = resolve_attempt(client, run)
    doc = client.attempt(attempt_id)
    attempt = doc.get("attempt") or {}
    policy = attempt.get("policy") or {}
    node = attempt.get("node") or "the fleet node"
    command = tmux.attach_command(attempt_id)
    printable = " ".join(command)
    if not policy.get("interactive"):
        raise ResolveError(
            f"{attempt_id} is not an interactive pod (queue one with `fleet run --interactive`); "
            f"use `fleet say {attempt_id} ...` to talk to it"
        )
    if print_only or not _session_here(attempt_id):
        click.echo(to_ansi(f" run this on {{w}}{node}{{/}}: {printable}"))
        return
    os.execvp(command[0], command)  # noqa: S606 - a fixed argv, and attaching replaces this process


def _session_here(attempt_id: str) -> bool:
    """Is the pod's tmux session on *this* machine?"""
    if not tmux.available():
        return False
    try:
        return (
            subprocess.run(  # noqa: S603 - fixed argv
                tmux.tmux("has-session", "-t", tmux.session_name(attempt_id)),
                capture_output=True,
                timeout=5,
            ).returncode
            == 0
        )
    except (OSError, subprocess.SubprocessError):
        return False


@click.command("held")
@json_option
@click.pass_obj
def held_cmd(obj: Any, as_json: bool) -> None:
    """List current blockers and historical review/park outcomes."""
    client = obj.client()
    stats = client.status()
    held = list(stats.get("held") or [])
    parked = list(stats.get("parked") or [])
    if as_json:
        # #140: the machine contract distinguishes what needs a human (the
        # flag's predicate) from what is history (superseded, advisory, stale).
        # Rows without the marker — an older daemon — keep the old placement.
        document = {
            "needs_human": {
                "held": [h for h in held if h.get("waiting", True)],
                "parked": [p for p in parked if p.get("waiting", True)],
            },
            "recent_outcomes": {
                "held": [h for h in held if not h.get("waiting", True)],
                "parked": [p for p in parked if not p.get("waiting", True)],
            },
        }
        click.echo(json.dumps(document, indent=2, sort_keys=True, default=str))
        return
    if not held and not parked:
        click.echo(to_ansi(" {d}nothing held or parked{/}"))
        return
    # The store bakes `tier` and `priority` into every row (issue 141); the
    # listing just reads them, so this output and the panel can never disagree.
    for item in held:
        context = "history · " if item.get("waiting") is False else ""
        colour = "r" if item.get("tier") == "blocking" else "d"
        click.echo(
            to_ansi(
                f" {context}{{{colour}}}review:{item.get('verdict', 'held')}{{/}}  {row_ref(item)} "
                f"{item.get('name') or item.get('run')}  {{d}}{fmt_short(item.get('age_s'))}  "
                f"{item.get('reason', '')}{{/}}"
            )
        )
    for item in parked:
        context = "history · " if item.get("waiting") is False else ""
        # labelled=false is the park whose Gitea label did not land
        # (cornerstone/fleet#106): the issue sits with no label and no human
        # signal, so the row says so in the loudest colour we have.
        if item.get("labelled") is False:
            missing = f" ({item.get('label')})" if item.get("label") else ""
            flag = f" {{r}}labelled=false{missing}{{/}}"
        else:
            flag = ""
        colour = "a" if item.get("tier") == "landable" else "d"
        click.echo(
            to_ansi(
                f" {context}{{{colour}}}parked{{/}}        {item.get('attempt')}  "
                f"{{{colour}}}{item.get('failure_class') or item.get('state')}{{/}}  "
                f"{{d}}{item.get('reason') or ''}{{/}}{flag}"
            )
        )


#: Where `cosmo` lives when it is not on PATH: the CT installs node under this prefix.
COSMO_CANDIDATES = ("/usr/local/node-22/bin/cosmo", "/usr/local/bin/cosmo")
COSMO_THEMES = ("aura", "dracula", "atom", "catppuccin")


def find_cosmo() -> str | None:
    """The `cosmo` binary (npm i -g cosmo-flow), or None when it is not installed here."""
    found = shutil.which("cosmo")
    if found:
        return found
    return next((c for c in COSMO_CANDIDATES if os.access(c, os.X_OK)), None)


@click.command("graph")
@click.argument("job", required=False)
@click.option("--fleet", "whole_fleet", is_flag=True, help="The whole fleet (node → model → pod) instead of one job.")
@click.option("--repo", default=None, help="Only this repo's runs (owner/name).")
@click.option("--all", "include_ended", is_flag=True, help="Fleet view: also draw attempts that ended in the last 24h.")
@click.option("--run", "run_id", default=None, help="The §12c runs graph, narrowed to one run.")
@click.option("--once", is_flag=True, help="Runs graph: render one frame to stdout and exit — no curses, no viewer.")
@click.option("--tree", "as_tree", is_flag=True, help="Print text instead of opening Cosmo.")
@click.option("--gantt", "as_gantt", is_flag=True, help="One job as a wall-clock bar chart (tuning).")
@click.option("--dot", "as_dot", is_flag=True, help="Fleet view: emit DOT for `dot -Tsvg`.")
@click.option("--cosmo-json", "as_cosmo", is_flag=True, help="Print the {nodes, edges} document Cosmo opens.")
@click.option("--theme", type=click.Choice(COSMO_THEMES), default="dracula", show_default=True)
@click.option("--width", type=int, default=None, help="Text width instead of the terminal's.")
@json_option
@click.pass_obj
def graph_cmd(
    obj: Any,
    job: str | None,
    whole_fleet: bool,
    repo: str | None,
    include_ended: bool,
    run_id: str | None,
    once: bool,
    as_tree: bool,
    as_gantt: bool,
    as_dot: bool,
    as_cosmo: bool,
    theme: str,
    as_json: bool,
    width: int | None,
) -> None:
    """The ledger as a graph, three ways.

    `fleet graph #1572` (or a run id) opens Cosmo on that job's flow: triage →
    fix (attempts) → verify → push → ci → review → merge. With no job it lists
    the open runs to pick from; `--fleet` is the whole fleet (node → model →
    pod). `--run ID` (with `--once` for one non-interactive frame) is the §12c
    runs graph: run → attempts → claimed files · PR · child issues, from the
    ledger's own reads. `--tree` prints text, `--cosmo-json` the document,
    `--json` the raw ledger document. Redirected input or output automatically
    uses the text form.
    """
    from fleet.cli.graph import (
        cosmo_document,
        flow_document,
        render_dot,
        render_flow,
        render_gantt,
        render_tree,
    )

    client = obj.client()
    if (once or run_id is not None) and job:
        raise click.UsageError("give a job or --run/--once, not both")
    if once or run_id is not None:
        _runs_graph(client, run_id, repo, as_json=as_json, width=width)
        return
    whole_fleet = whole_fleet or (not job and (as_dot or bool(repo) or include_ended))
    if not job and not whole_fleet:
        runs = [a for a in (client.status().get("active") or [])]
        if not runs:
            click.echo(to_ansi(" {d}no open runs · fleet graph --fleet for the whole fleet{/}"))
            return
        seen: set[str] = set()
        for pod in runs:
            run_id = str(pod.get("run_id") or "")
            if run_id in seen:
                continue
            seen.add(run_id)
            click.echo(
                to_ansi(
                    f" {{w}}{run_id}{{/}}  {row_ref(pod)} {pod.get('name') or ''}  {{d}}{pod.get('state') or ''}{{/}}"
                )
            )
        click.echo(to_ansi(" {d}fleet graph <run|#issue> opens one · --fleet the whole fleet{/}"))
        return
    if whole_fleet:
        since = (datetime.now(UTC) - timedelta(hours=GRAPH_ENDED_WINDOW_H)).isoformat() if include_ended else None
        document = client.graph(repo, since)
        text = lambda: render_tree(document, width or shutil.get_terminal_size((120, 24)).columns)  # noqa: E731
        cosmo_doc = cosmo_document(document)
    else:
        document = client.run(str(job))
        cols = width or shutil.get_terminal_size((120, 24)).columns
        if as_gantt:
            text = lambda: render_gantt(document, cols)  # noqa: E731
            as_tree = True
        else:
            text = lambda: render_flow(document, cols)  # noqa: E731
        cosmo_doc = flow_document(document)
        as_dot = False
    if as_json:
        click.echo(json.dumps(document, indent=2, sort_keys=True, default=str))
        return
    if as_dot:
        click.echo(render_dot(document), nl=False)
        return
    if as_cosmo:
        click.echo(json.dumps(cosmo_doc, indent=1, ensure_ascii=False))
        return
    interactive = sys.stdin.isatty() and sys.stdout.isatty()
    cosmo = None if as_tree or not interactive else find_cosmo()
    if cosmo is None:
        for line in text():
            click.echo(to_ansi(line))
        if not as_tree and interactive:
            click.echo(to_ansi(" {d}cosmo is not installed here (npm i -g cosmo-flow); this is the text form{/}"))
        return
    if not cosmo_doc["nodes"]:
        click.echo(to_ansi(" {d}no pods{/}"))
        return
    with tempfile.NamedTemporaryFile("w", prefix="fleet-graph-", suffix=".json", delete=False) as handle:
        json.dump(cosmo_doc, handle, ensure_ascii=False)
        path = handle.name
    client.close()
    os.execv(cosmo, [cosmo, "--file", path, "--colorscheme", theme])


def _runs_graph(client: Any, run_id: str | None, repo: str | None, *, as_json: bool, width: int | None) -> None:
    """`fleet graph --once [--run ID] [--repo R]` — the §12c runs graph.

    The view reads exactly three ledger methods: `stats_for_watch()` (runs and
    attempts), `active_claims()` (claimed path globs) and `list_run_events()`
    per run (PRs from `push` payloads, child issues from `gitea.issue.create`).
    `--once` renders one frame to stdout and exits — no curses, no viewer.
    """
    from fleet.cli.graph import render_runs, runs_document

    # The kinds the view reads: a PR from `push`/`ci`/`merge`, a child issue
    # from `tool.call`. Narrowing here keeps a long run's budget and lease
    # noise from crowding those facts out of the event window.
    kinds = ("push", "ci", "merge", "tool.call")
    stats = client.status()
    active = [dict(a) for a in stats.get("active") or []]
    if repo is not None:
        active = [a for a in active if a.get("repo") == repo]
    open_run_ids = {str(a.get("run_id") or "") for a in active}
    if run_id is not None:
        if run_id not in open_run_ids:
            raise click.UsageError(f"no such open run: {run_id}")
        active = [a for a in active if str(a.get("run_id") or "") == run_id]
    events_by_run: dict[str, list[dict[str, Any]]] = {}
    for rid in dict.fromkeys(str(a.get("run_id") or "") for a in active):
        events_by_run[rid] = client.run_events(rid, kinds)
    # The filter is real: the document is built from what remains, so a repo
    # or run that matches nothing renders as an empty picture, not the whole
    # fleet with a note.
    document = runs_document({**stats, "active": active}, client.claims(repo), events_by_run)
    if as_json:
        click.echo(json.dumps(document, indent=2, sort_keys=True, default=str))
        return
    for line in render_runs(document, width or shutil.get_terminal_size((120, 24)).columns):
        click.echo(to_ansi(line))


def digest_text(stats: Mapping[str, Any]) -> list[str]:
    """The 07:00 issue, rendered from the same data the panel draws (§7)."""
    counts = stats.get("counts") or {}
    funnel = stats.get("funnel") or {}
    failures = stats.get("failures_today") or {}
    budget = stats.get("budget_today") or {}
    active = stats.get("active") or []
    lines = [
        " {w}fleet digest{/}",
        "",
        f" runs: {int(counts.get('done', 0))} done · {len(active)} active · "
        f"{int(counts.get('parked', 0))} parked · {int(counts.get('declined', 0))} declined",
        f" today: {int(funnel.get('queued', 0))} queued → {int(funnel.get('pr', 0))} pushed → "
        f"{int(funnel.get('approved', 0))} approved → {int(funnel.get('merged', 0))} merged",
        " failures: " + (", ".join(f"{k} {v}" for k, v in sorted(failures.items())) or "none"),
        " spend: " + (", ".join(f"{k} {fmt_tokens(v)}" for k, v in sorted(budget.items())) or "none"),
        "",
    ]
    held = list(stats.get("held") or [])
    lines.append(" {a}needs a human{/}" if held or stats.get("questions") else " {g}nothing needs a human{/}")
    for item in held:
        lines.append(
            f"   review:{item.get('verdict')} {row_ref(item)} {item.get('name') or ''} "
            f"({fmt_short(item.get('age_s'))}) — {item.get('reason', '')}"
        )
    for question in stats.get("questions") or []:
        lines.append(f"   {str(question.get('qid', '')).upper()} {question.get('q_class')} — {question.get('summary')}")
    for item in stats.get("parked") or []:
        lines.append(f"   parked {item.get('attempt')} ({item.get('failure_class')}) — {item.get('reason') or ''}")
    return lines


@click.command("digest")
@json_option
@click.pass_obj
def digest_cmd(obj: Any, as_json: bool) -> None:
    """Print what the 07:00 digest issue would say right now."""
    stats = obj.client().status()
    if as_json:
        # The colour markers (`{w}…{/}`) are a *rendering* concern; a consumer
        # piping `--json` into jq got them inside string values
        # (cornerstone/fleet#72). The structured half is built
        # from `stats` directly, and the human lines are stripped on the way
        # out — the one place a rendered string is unavoidable.
        document = {
            "digest": [strip(line) for line in digest_text(stats)],
            "counts": dict(stats.get("counts") or {}),
            "funnel": dict(stats.get("funnel") or {}),
            "failures_today": dict(stats.get("failures_today") or {}),
            "budget_today": dict(stats.get("budget_today") or {}),
            "active": list(stats.get("active") or []),
            "held": list(stats.get("held") or []),
            "questions": list(stats.get("questions") or []),
            "parked": list(stats.get("parked") or []),
        }
        click.echo(json.dumps(document, indent=2, default=str))
        return
    for line in digest_text(stats):
        click.echo(to_ansi(line))


@click.command("merit")
@click.option("--area", default=None, help="Only the given area, e.g. `client`.")
@click.option("--model", "model_name", default=None, help="Only the given model, e.g. `Qwen3.8-27B-FP8`.")
@click.option("--json", "as_json", is_flag=True, help="Machine output.")
@click.pass_obj
def merit_cmd(obj: Any, area: str | None, model_name: str | None, as_json: bool) -> None:
    """Merit score per (model, prompt version, effort, area) — the ledger's trust (spec 13b).

    A ledger read like `demo`/`db migrate`: it goes to Postgres directly
    (`--pg` or `$FLEET_PG_URL`), not through the daemon.
    """
    from fleet.cli.client import PgClient

    pg = obj.pg_url()
    with PgClient(pg) as client:
        rows = client.merit(area=area, model_name=model_name)
    if as_json:
        click.echo(json.dumps({"merit": rows}, indent=2, default=str))
        return
    if not rows:
        click.echo(to_ansi(" {d}no merit rows match (no attempts have a model lease yet){/}"))
        return
    headers = ("model_name", "prompt_version", "effort", "area", "score", "n_attempts", "n_rejected")
    widths = {h: max(len(h), *(len(str(r.get(h, ""))) for r in rows)) for h in headers}
    line = "  ".join(h.ljust(widths[h]) for h in headers)
    click.echo(to_ansi(f" {{w}}{line}{{/}}"))
    for r in rows:
        click.echo("  ".join(str(r.get(h, "")).ljust(widths[h]) for h in headers))


__all__ = [
    "ResolveError",
    "known_routing",
    "answer_cmd",
    "apply_caps",
    "attach_cmd",
    "caps_cmd",
    "digest_cmd",
    "digest_text",
    "eject_cmd",
    "held_cmd",
    "merit_cmd",
    "pause_cmd",
    "resolve_attempt",
    "resume_cmd",
    "route_cmd",
    "run_cmd",
    "say_cmd",
]
