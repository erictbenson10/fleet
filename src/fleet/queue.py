"""Hand-queued runs — the `fleet run` path (spec §7).

The label scan is how the fleet finds work on its own; this is how a human
hands it a specific issue *now*, optionally on a harness or model that is not
the workflow's default. It is deliberately the same shape as
`Reconcile._maybe_create_run`: a route row, a run, and attempt 1 queued for the
next tick to admit. Nothing here starts a pod — admission still owns that, so a
hand-queued run obeys every budget, lease and seat rule an automatic one does.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import ValidationError

from fleet.model import Policy, Route, Run, Subject, slugify, subject_ref
from fleet.scheduling import PRIORITIES

#: Overrides `fleet run` accepts. Anything else is a typo, not a feature.
OVERRIDE_KEYS = ("harness", "model", "interactive", "by", "priority")


class QueueError(RuntimeError):
    """The run could not be queued (already open, unknown workflow, bad target)."""


def parse_target(target: str) -> tuple[str, int]:
    """`cornerstone/corner#1420` → `("cornerstone/corner", 1420)`."""
    text = str(target or "").strip().lstrip("#")
    repo, sep, number = text.partition("#")
    if not sep:
        repo, sep, number = text.rpartition("/")[0], "#", text.rpartition("/")[2]
    repo = repo.strip().strip("/")
    if not repo or repo.count("/") != 1 or not number.strip().isdigit():
        raise QueueError(f"target must look like owner/repo#123: {target!r}")
    return repo, int(number)


def branch_for(run: Run) -> str:
    """The branch a hand-queued run's first attempt owns — `fix/issue-<N>-<slug>`.

    The same rule the sentinel uses, imported from it so the two can never
    drift: a hand-queued run must land on the branch every other part of the
    loop expects to find it on.
    """
    from fleet.sentinel import branch_name  # noqa: PLC0415 - avoids a cycle at import time

    return branch_name(run)


async def queue_run(
    store: Any,
    *,
    repo: str,
    issue: int,
    workflow: str = "bugfix",
    harness: str | None = None,
    model: str | None = None,
    priority: str | None = None,
    interactive: bool = False,
    by: str = "human",
    instruction: str | None = None,
    title: str | None = None,
    labels: Sequence[str] | None = None,
    change_class: str = "code-shaped",
    required_evidence: Sequence[str] = (),
    default_harness: str | None = None,
    policy_tools: Sequence[str] | None = None,
    branch_name: Any = None,
) -> dict[str, Any]:
    """Open a route (if the issue has none), a run and attempt 1, all `queued`.

    An existing route is left alone apart from its owner: a human queueing an
    issue is a statement that the agent may have it, but the change class and
    evidence a previous triage decided are not this command's to overwrite.

    `instruction` is free text from whoever opened the run — the `@fleet …`
    comment the mention trigger read, say. It is stored on the run rather than
    injected into a prompt here, because every attempt of the run has to see it,
    including one queued after a restart.

    `policy_tools` is the workflow's fix-stage allowlist, computed by the
    caller the same way `default_harness` is: this module does not load
    workflows. Callers with an intentionally empty workflow catalog pass none,
    which leaves the attempt's policy open as before. Both configured manual
    queue backends pass the selected workflow's allowlist.
    """
    if priority is not None and priority not in PRIORITIES:
        raise QueueError("priority must be low, medium, high, or critical")
    if await store.get_open_run(repo, issue) is not None:
        raise QueueError(f"a run is already open for {repo}#{issue}")

    existing = await store.get_route(repo, issue)
    if existing is None:
        route = await store.upsert_route(
            Route(
                repo=repo,
                issue=issue,
                labels_seen=list(labels or []),
                workflow=workflow,
                change_class=change_class,
                owner="agent",
                required_evidence=list(required_evidence),
                decided_by=f"human:{by}",
            )
        )
    elif existing.owner != "agent":
        route = await store.upsert_route(existing.model_copy(update={"owner": "agent", "decided_by": f"human:{by}"}))
    else:
        route = existing

    overrides: dict[str, Any] = {"by": by}
    if priority is not None:
        overrides["priority"] = priority
    if harness:
        overrides["harness"] = harness
    if model:
        overrides["model"] = model
    if interactive:
        overrides["interactive"] = True
    if instruction:
        # What the person who opened this run actually asked for, over and above
        # the issue. The sentinel copies it into `CONTEXT.md` under "Operator
        # instruction"; it lives on the run so it survives every attempt.
        overrides["instruction"] = instruction

    run = await store.create_run(
        repo,
        issue,
        workflow,
        title=title,
        name=slugify(title or "") or None,
        route_id=route.id,
        overrides=overrides,
    )
    namer = branch_name or branch_for
    attempt = await store.create_attempt(
        run.id,
        1,
        branch=namer(run),
        harness=(harness or default_harness or "dsh"),
        policy=Policy(tools=list(policy_tools or []), interactive=interactive),
    )
    return {"run": run.id, "name": run.name, "attempt": attempt.id, "repo": repo, "issue": issue, "queued": True}


async def queue_subject_runs(
    store: Any,
    *,
    repo: str,
    workflow: str,
    subjects: Sequence[Mapping[str, Any]],
    harness: str = "runner",
    model: str | None = None,
    priority: str | None = None,
    by: str = "api",
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Open one run per subject, all sharing a `batch_id` (spec §222).

    The submit path. It is deliberately *not* `queue_run` with an optional
    issue: almost everything `queue_run` does is issue-shaped — a route row
    keyed on `(repo, issue)`, a "one open run per issue" check, a triage
    decision, a Gitea title — and none of it has a meaning for a document.
    What the two do share is the part that matters: nothing is started here.
    Every run is left `queued` for admission to lease under the same GPU,
    seat and budget rules an issue-keyed run obeys, which is the entire reason
    a batch of 200 documents belongs in fleet rather than in a Dagster asset.

    A batch is *not* atomic. One malformed subject fails validation before any
    run is opened (see `_validated`), but a store error partway through leaves
    the runs already opened in place — they are real work, correctly queued,
    and rolling them back would be a bigger lie than a short batch. The result
    reports exactly which runs exist.
    """
    validated = [_validated(s, index=i) for i, s in enumerate(subjects)]
    if not validated:
        raise QueueError("no subjects given")
    batch = batch_id or uuid.uuid4().hex[:12]
    overrides: dict[str, Any] = {"by": by}
    if priority is not None:
        if priority not in PRIORITIES:
            raise QueueError("priority must be low, medium, high, or critical")
        overrides["priority"] = priority
    if harness:
        overrides["harness"] = harness
    if model:
        overrides["model"] = model

    runs: list[dict[str, Any]] = []
    for subject in validated:
        run = await store.create_run(
            repo,
            None,
            workflow,
            name=slugify(subject_ref(subject)) or None,
            overrides=overrides,
            subject=subject,
            batch_id=batch,
        )
        attempt = await store.create_attempt(
            run.id,
            1,
            branch=branch_for(run),
            harness=harness or "runner",
            # No tool allowlist: a runner pod calls no fleet-mcp tools at all,
            # and an empty list is what `Policy.allows` reads as "nothing
            # declared". The gate on a runner pod is its entrypoint, not a
            # tool list it never reaches.
            policy=Policy(),
        )
        runs.append({"run": run.id, "name": run.name, "attempt": attempt.id, "subject": subject})
    return {"batch": batch, "repo": repo, "workflow": workflow, "runs": runs, "queued": len(runs)}


def _validated(subject: Mapping[str, Any] | Any, *, index: int) -> dict[str, Any]:
    """One subject, checked before any run is opened.

    Validation is up front for the whole batch on purpose: a 200-subject POST
    whose 137th entry has no `ref` should be a 400 the submitter can fix, not
    136 queued runs and an error.
    """
    if not isinstance(subject, Mapping):
        raise QueueError(f"subject {index}: must be an object, not {type(subject).__name__}")
    try:
        return Subject.model_validate(dict(subject)).model_dump()
    except ValidationError as exc:
        first = exc.errors()[0]
        loc = ".".join(str(part) for part in first.get("loc", ())) or "subject"
        raise QueueError(f"subject {index}: {loc}: {first.get('msg')}") from exc


def clean_overrides(patch: Mapping[str, Any] | None) -> dict[str, Any]:
    """Drop unknown keys and empty values from an override patch."""
    return {k: v for k, v in dict(patch or {}).items() if k in OVERRIDE_KEYS and v not in (None, "", False)}


__all__ = [
    "OVERRIDE_KEYS",
    "QueueError",
    "branch_for",
    "clean_overrides",
    "parse_target",
    "queue_run",
    "queue_subject_runs",
]
