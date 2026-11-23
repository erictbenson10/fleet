"""Workflows are templates, not code (spec §8b).

The loop executes a *declared* stage list. W1 (`workflows/bugfix.yaml`) is the
only file in v1; adding W2–W4 later is adding files. Everything the loop needs
to know about a workflow — which labels trigger it, how many attempts the fix
pod gets, which gates verify it, who reviews it and what each verdict means —
lives in the file, and `${…}` references resolve against `config.yaml` so a
workflow never hard-codes a model or a harness name.

JSON is accepted as well as YAML: it is the same schema, and a generated
workflow is easier to emit as JSON.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from fleet.model import Limits
from fleet.scheduling import Priority

#: `${models.ic}` — a dotted path into the config object.
REF_RE = re.compile(r"\$\{([a-zA-Z0-9_.]+)\}")

#: Where workflows live when nothing says otherwise.
WORKFLOWS_DIR_ENV = "FLEET_WORKFLOWS_DIR"
DEFAULT_DIR_NAME = "workflows"

#: Only read-only Claude built-ins may supplement Read,Glob,Grep. Agent enables
#: ultrareview fan-out (fleet#302); WebSearch is reserved for dependency audits.
NATIVE_TOOLS_ALLOWED = frozenset({"Agent", "WebSearch"})


class _Base(BaseModel):
    model_config = ConfigDict(extra="forbid")


class DshPodConfig(_Base):
    """Per-stage dsh plugin knobs. `None` on a field leaves the shipped dsh-base default.

    These only affect the `dsh` harness. Claude Code ultrareview uses
    `native_tools: [Agent]` instead; a local Qwen clone of the same conductor
    uses dsh's `subagent` tool, which this block can cap or disable.
    """

    #: `True` keeps auto-compact (dsh-base default). `False` sets `auto: false`
    #: so a short review does not summarise CONTEXT.md away. A dict is passed
    #: through as `compaction-basic` config (`auto`, `thresholdRatio`, `retainRatio`).
    compaction: bool | dict[str, Any] | None = None
    #: A smaller request window for workflows that need early compaction.
    #: Capped at the leased model's declared capacity; not a token-budget increase.
    context_window: int | None = Field(default=None, gt=0, strict=True)
    #: Additional repository instruction filenames alongside mandatory AGENTS.md.
    #: None keeps dsh's defaults (including CLAUDE.md); [] loads only AGENTS.md.
    #: Local overlays and global AGENTS.md keep their existing discovery rules.
    extra_instruction_files: list[str] | None = None
    #: Concurrent native subagents. `0` disables `tool-subagent` / `tool-subagent-fork`.
    #: `None` leaves the shipped tools mounted (uncapped, which is today's default).
    subagents: int | None = Field(default=None, ge=0)
    #: `False` disables native `tool-bash` so tests must go through `tests.run`
    #: and actually bind evidence. `None`/`True` leave bash mounted.
    native_bash: bool | None = None

    @model_validator(mode="after")
    def plain_instruction_filenames(self) -> DshPodConfig:
        for name in self.extra_instruction_files or []:
            if name in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
                raise ValueError("dsh.extra_instruction_files must contain plain filenames")
        return self


class PodSpec(_Base):
    """The pod a stage spawns: which harness, which model, what it may touch."""

    harness: str = ""
    model: str = ""
    prompt: str | None = None
    tools: list[str] = Field(default_factory=list)
    read_only: bool = False
    #: The module the `runner` harness executes for this stage — `python -m
    #: <entry> --subject <ref> --out <dir>` (#222). Meaningless for an agent
    #: harness, which is told what to do by a prompt, not by an entrypoint.
    entry: str | None = None
    #: Reasoning effort for this stage's model call, overriding `harness.effort`.
    #: A merit-ledger key: extraction A/Bs low against medium on the same model.
    #: Wired into dsh `settings.yaml` (the provider `reasoning:` key), not just
    #: the ledger stamp.
    effort: str | None = None
    #: dsh-only plugin policy for this stage. Ignored by claude-code / runner.
    dsh: DshPodConfig | None = None

    #: Extra environment variable **names** this stage's pod may see, on top of
    #: `sandbox.ENV_ALLOW` (docs/AUTOMATIONS.md §5.4). Names, never values — the
    #: value comes from fleetd's own environment (`/opt/fleet/.env`), so a
    #: workflow file grants access to a credential without ever holding one.
    #:
    #: The default really is "nothing extra": `GITEA_TOKEN` and `FLEET_PG_URL`
    #: are kept out of every pod on purpose, and this list is the one way to
    #: widen that, per workflow, in a file a human reviews.
    env: list[str] = Field(default_factory=list)
    #: Extra `host:port` endpoints this stage's pod may reach, on top of
    #: `sandbox.egress.allow`. The lab is dropped by default, and the app a UI
    #: suite drives lives in it, so the suite's workflow has to say so out loud.
    egress: list[str] = Field(default_factory=list)

    #: Claude built-in tools beyond Read,Glob,Grep. Validated at workflow load
    #: so a pod cannot enable editing or code execution. Agent enables the
    #: ultrareview fan-out; without it the prompt runs inline (fleet#302).
    native_tools: list[str] = Field(default_factory=list)
    #: Per-call token cap for this stage, overriding `review_routing.paid_call_tokens`
    #: / `local_call_tokens`. The run and day caps (`paid_run_tokens`,
    #: `paid_day_tokens`, `budgets.day.review_tokens`) still apply and are the
    #: real ceiling. Set on the ultrareview stage (fleet#302), whose one harness
    #: call fans out into dozens of model calls.
    call_tokens: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def allowed_native_tools(self) -> PodSpec:
        for tool in self.native_tools:
            if tool not in NATIVE_TOOLS_ALLOWED:
                raise ValueError(f"pod.native_tools: {tool!r} is not an allowed native tool")
        return self


class Trigger(_Base):
    labels: list[str] = Field(default_factory=list)
    #: The workflow is started by a client posting a run, never by a label
    #: (#222). The label scan skips it entirely, and `labels.trigger` — which is
    #: the authority on what a *label* may start — has nothing to say about it.
    submit: bool = False


class Stage(_Base):
    """One declared step. Unknown-to-the-loop stages are skipped, not fatal."""

    id: str
    pod: PodSpec | None = None
    prompt: str | None = None
    attempts: int | None = None
    gates: list[str] = Field(default_factory=list)
    wait: str | None = None
    independent_of: str | None = None
    verdicts: dict[str, str] = Field(default_factory=dict)
    max_holds: int = 2
    requires: list[str] = Field(default_factory=list)
    run: str | None = None
    by: str | None = None
    #: Passed verbatim to the `run:` action (`fleet.actions.ACTIONS`).
    params: dict[str, Any] = Field(default_factory=dict)
    #: When this stage runs at all. `None` (the default) is "always", which is
    #: every stage that shipped before this field existed.
    #:
    #: `previous_failed` is what makes a rollback stage expressible: it runs
    #: only when an earlier `run:` stage in the same `advance` failed, which is
    #: precisely when a recovery step is wanted and precisely when the normal
    #: stage list should stop. `all_ok` is its complement, written out
    #: explicitly on the stages that need it rather than left implicit — a
    #: release check that quietly ran its UI suite against a prod whose
    #: `/health` had already failed would spend ten minutes to learn something
    #: it already knew.
    when: Literal["previous_failed", "all_ok"] | None = None
    #: What "success" means for this stage's pod. `report` (§3) is the one the
    #: loop knows: the deliverable is a comment or a filed issue, so the
    #: sentinel's "no changes produced" rule does not apply and the evidence
    #: `report-posted` is what verify checks. `None` is the code-shaped default.
    deliverable: str | None = None

    def prompt_path(self) -> str | None:
        """A stage's prompt, whether declared on the stage or on its pod."""
        return self.prompt or (self.pod.prompt if self.pod else None)


class CrewTask(_Base):
    """A bounded task; required dependencies use an all-accepted join."""

    id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,47}$")
    workflow: str
    role: str = "implementation"
    depends_on: list[str] = Field(default_factory=list)
    acceptance: str = Field(min_length=1)
    instructions: str = Field(min_length=1)
    optional: bool = False
    attempts: int = Field(default=3, ge=1, le=20)


class CrewBudget(_Base):
    tokens: int = Field(default=2000000, gt=0)
    wall_s: int = Field(default=14400, gt=0)
    max_parallel: int = Field(default=4, ge=1, le=32)


class WorkflowBudget(_Base):
    """Explicit, positive per-pod budgets; omitted values inherit daemon defaults."""

    wall_s: int | None = Field(default=None, gt=0)
    tokens: int | None = Field(default=None, gt=0)
    stall_s: int | None = Field(default=None, gt=0)

    def limits(self, defaults: Limits) -> Limits:
        return defaults.model_copy(update=self.model_dump(exclude_none=True))


class WorkflowSpec(_Base):
    """A workflow file, validated."""

    name: str
    #: Default urgency when no issue label or recorded operator override exists.
    priority: Priority = "medium"
    #: Applies to worker/reviewer pods. Recorded attempt policy overrides win.
    pod_budget: WorkflowBudget = Field(default_factory=WorkflowBudget)
    #: Which engine runs this workflow's stages:
    #:   code    — an agent pod on a git checkout, working toward a PR (W1/W5).
    #:   meeting — the native meeting service (`fleet.meetings`).
    #:   extract — a `runner` pod executing declared entrypoints over a subject,
    #:             producing an artifact the submitter collects (#222).
    executor: Literal["code", "meeting", "extract", "crew", "actions", "design", "application"] = "code"
    trigger: Trigger = Field(default_factory=Trigger)
    stages: list[Stage] = Field(default_factory=list)
    tasks: list[CrewTask] = Field(default_factory=list)
    crew_budget: CrewBudget = Field(default_factory=CrewBudget)
    #: A workflow may pin its change class (§3): `report` for the workflows
    #: whose deliverable is prose. Triage uses it instead of deriving one from
    #: the issue's labels, because the labels on an originator-filed issue
    #: describe the *subject*, not what this workflow will produce.
    change_class: str | None = None
    #: Directory the file was loaded from; prompt paths resolve against its parent.
    source: Path | None = None

    @model_validator(mode="after")
    def validate_graph(self) -> WorkflowSpec:
        if self.executor != "crew":
            if self.tasks:
                raise ValueError("only crew workflows may declare tasks")
            return self
        if not self.tasks or self.stages:
            raise ValueError("crew workflows require tasks and no sequential stages")
        ids = {task.id for task in self.tasks}
        if "coordinator" in ids:
            raise ValueError("coordinator is reserved for the crew owner")
        if len(ids) != len(self.tasks):
            raise ValueError("duplicate crew task id")
        by_id = {task.id: task for task in self.tasks}
        seen: set[str] = set()
        visiting: set[str] = set()

        def visit(task_id: str) -> None:
            if task_id in visiting:
                raise ValueError("crew workflow graph contains a cycle")
            if task_id in seen:
                return
            if task_id not in by_id:
                raise ValueError(f"unknown task dependency: {task_id}")
            visiting.add(task_id)
            for dependency in by_id[task_id].depends_on:
                if dependency == task_id:
                    raise ValueError("a task cannot depend on itself")
                visit(dependency)
            visiting.remove(task_id)
            seen.add(task_id)

        for task in self.tasks:
            visit(task.id)
        integrations = [task for task in self.tasks if task.role == "integration"]
        if len(integrations) != 1 or integrations[0].optional:
            raise ValueError("crew requires exactly one required integration task")
        integration = integrations[0]
        ancestors: set[str] = set()

        def collect(task_id: str) -> None:
            for dependency in by_id[task_id].depends_on:
                ancestors.add(dependency)
                collect(dependency)

        collect(integration.id)
        if any(task.id != integration.id and task.id not in ancestors for task in self.tasks):
            raise ValueError("integration must depend on every task, directly or transitively")
        return self

    @property
    def submit_only(self) -> bool:
        """True when only a client may start this workflow (#222).

        The label scan asks this before it maps a label to a workflow: a submit
        workflow has no labels to claim, and one that declares them anyway is a
        configuration mistake worth a warning rather than a second door in.
        """
        return bool(self.trigger.submit)

    def entry_stages(self) -> list[Stage]:
        """The stages a `runner` pod executes, in declared order (#222).

        These are the stages with an `entry` on their pod. They are what one
        extract attempt actually *runs*; every stage after the last of them is
        fleet's own work (gates, delivery) and is driven by `advance`.
        """
        return [s for s in self.stages if s.pod is not None and s.pod.entry]

    def last_entry_stage_id(self) -> str | None:
        """The id `advance` continues from after an extract attempt's pod work."""
        entries = self.entry_stages()
        return entries[-1].id if entries else None

    def stage(self, stage_id: str) -> Stage | None:
        for stage in self.stages:
            if stage.id == stage_id:
                return stage
        return None

    def stage_ids(self) -> list[str]:
        return [s.id for s in self.stages]

    def next_after(self, stage_id: str) -> Stage | None:
        """The stage declared after `stage_id`, or None at the end of the list."""
        ids = self.stage_ids()
        if stage_id not in ids:
            return None
        index = ids.index(stage_id) + 1
        return self.stages[index] if index < len(self.stages) else None

    def stages_after(self, stage_id: str) -> list[Stage]:
        ids = self.stage_ids()
        if stage_id not in ids:
            return list(self.stages)
        return self.stages[ids.index(stage_id) + 1 :]

    def deliverable(self, stage_id: str = "fix") -> str | None:
        """The declared deliverable of one stage — `report`, or None."""
        stage = self.stage(stage_id)
        return stage.deliverable if stage else None

    def any_deliverable(self) -> str | None:
        """The first deliverable any stage declares. A workflow declares one kind."""
        for stage in self.stages:
            if stage.deliverable:
                return stage.deliverable
        return None

    def has_stage_when(self, when: str, *, after: str | None = None) -> bool:
        """Whether a stage with this `when:` is declared (optionally, below `after`).

        `advance` asks this before deciding what a failed `run:` stage means: a
        workflow that declares a recovery stage wants the walk to continue into
        it, and one that does not wants the run parked right there.
        """
        stages = self.stages_after(after) if after is not None else self.stages
        return any(s.when == when for s in stages)

    def resolve_prompt(self, stage: Stage) -> Path | None:
        """Absolute path of a stage's prompt file.

        Prompt paths in a workflow are written relative to the repo root
        (`prompts/critic.md`), and workflows live in `<root>/workflows/`, so the
        root is the workflow directory's parent.
        """
        rel = stage.prompt_path()
        if not rel:
            return None
        candidate = Path(rel)
        if candidate.is_absolute():
            return candidate
        root = self.source.parent.parent if self.source else Path.cwd()
        return root / candidate


def prompt_version(path: Path | None) -> str:
    """`<name>@<sha1[:8]>` — a prompt's identity, for the independence check.

    Two pods with the same model are independent only if their prompts differ,
    so the prompt's *content* (not its filename) has to be part of the key.
    """
    if path is None or not Path(path).exists():
        return "none"
    data = Path(path).read_bytes()
    return f"{Path(path).stem}@{hashlib.sha1(data).hexdigest()[:8]}"


def _lookup(cfg: Any, dotted: str) -> Any:
    node: Any = cfg
    for part in dotted.split("."):
        node = getattr(node, part, None) if not isinstance(node, dict) else node.get(part)
        if node is None:
            raise KeyError(f"config has no {dotted!r}")
    return node


def resolve_refs(value: Any, cfg: Any) -> Any:
    """Replace every `${dotted.path}` with the config value it names."""
    if isinstance(value, str):
        match = REF_RE.fullmatch(value.strip())
        if match:
            return _lookup(cfg, match.group(1))
        return REF_RE.sub(lambda m: str(_lookup(cfg, m.group(1))), value)
    if isinstance(value, list):
        return [resolve_refs(v, cfg) for v in value]
    if isinstance(value, dict):
        return {k: resolve_refs(v, cfg) for k, v in value.items()}
    return value


def load_workflow(path: str | Path, cfg: Any) -> WorkflowSpec:
    """Load and validate one workflow file (YAML or JSON)."""
    p = Path(path)
    text = p.read_text(encoding="utf-8")
    raw = json.loads(text) if p.suffix == ".json" else yaml.safe_load(text)
    if not isinstance(raw, dict):
        raise ValueError(f"workflow {p} must be a mapping")
    spec = WorkflowSpec.model_validate({**resolve_refs(raw, cfg), "source": p})
    return spec


def workflow_error_message(exc: Exception, path: str | Path) -> str:
    """One line an operator can act on, for a `load_workflow` failure.

    `fleet workflows` and `fleetd` both print this instead of a traceback:
    the file, then the first validation error when there is one.
    """
    path = str(path)
    if isinstance(exc, ValidationError):
        first = exc.errors()[0]
        loc = ".".join(str(part) for part in first.get("loc", ()))
        detail = f"{loc}: " if loc else ""
        return f"{path}: invalid workflow: {detail}{first.get('msg')} (pydantic: {first.get('type')})"
    return f"{path}: {exc}"


def workflows_dir(config_path: str | Path | None = None) -> Path:
    """`$FLEET_WORKFLOWS_DIR`, else next to config.yaml, else with the package.

    The last branch has to work both ways the package gets imported. An editable
    src-layout checkout has no copy inside `fleet/` — its workflows live at the
    repo root, one level above `src/`. An installed wheel ships its copy inside
    the package (`fleet/workflows/`, see the force-include in pyproject.toml),
    so it sits right next to this file. Checking the in-package copy first costs
    nothing in the checkout: the directory does not exist there.
    """
    env = os.environ.get(WORKFLOWS_DIR_ENV)
    if env:
        return Path(env)
    if config_path is not None:
        candidate = Path(config_path).parent / DEFAULT_DIR_NAME
        if candidate.is_dir():
            return candidate
    package = Path(__file__).resolve().parent
    bundled = package / DEFAULT_DIR_NAME
    if bundled.is_dir():
        return bundled
    return package.parents[1] / DEFAULT_DIR_NAME


def load_workflows(directory: str | Path | None, cfg: Any) -> dict[str, WorkflowSpec]:
    """Every workflow in a directory, keyed by name. A missing directory is empty."""
    d = Path(directory) if directory is not None else workflows_dir()
    if not d.is_dir():
        return {}
    out: dict[str, WorkflowSpec] = {}
    for path in sorted(d.iterdir()):
        if path.suffix.lower() not in (".yaml", ".yml", ".json"):
            continue
        spec = load_workflow(path, cfg)
        out[spec.name] = spec
    return out


__all__ = [
    "DEFAULT_DIR_NAME",
    "REF_RE",
    "WORKFLOWS_DIR_ENV",
    "DshPodConfig",
    "PodSpec",
    "Stage",
    "Trigger",
    "WorkflowSpec",
    "load_workflow",
    "load_workflows",
    "prompt_version",
    "resolve_refs",
    "workflow_error_message",
    "workflows_dir",
]
