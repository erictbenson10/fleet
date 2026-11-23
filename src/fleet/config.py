"""Config file loading and validation (spec §8).

`config.example.yaml` is the shape of record. Two environment variables win
over the file: `FLEET_CONFIG` (which file to read) and `FLEET_PG_URL` (the
database, so systemd and CI never have to template a file).

Unknown keys are rejected: a typo in a config file is a silent misconfiguration
otherwise, and this file is a P6 change-controlled artifact.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

CONFIG_ENV = "FLEET_CONFIG"
PG_URL_ENV = "FLEET_PG_URL"
DEFAULT_CONFIG_NAME = "config.yaml"
#: Where `deploy/bootstrap-ct.sh` puts the config on a fleet node. The last
#: resort after the argument, the env and the cwd: the `fleet` wrapper runs from
#: whatever cwd `pct exec` hands it, and a node whose `.env` predates the
#: `FLEET_CONFIG` line drew every KV bar in `fleet watch` against a pool of 0.
DEPLOY_CONFIG_PATH = Path("/opt/fleet/config.yaml")


class _Base(BaseModel):
    model_config = ConfigDict(extra="forbid")


class NodeConfig(_Base):
    name: str = "fleet-1"
    disk_max: float = 0.8
    workdir: Path = Path("/var/lib/fleet/work")
    keep_workspaces: int = 3
    # GPU seats are not CPU/disk capacity. Include provisioning and reviewers.
    max_active_pods: int = Field(default=12, ge=1)
    max_extract_pods: int = Field(default=8, ge=1)
    # Per active/starting pod on workdir and each additional filesystem.
    workspace_reserve_bytes: int = Field(default=2 * 1024**3, ge=0)
    # Additional filesystems used by pods (e.g. the dedicated container disk).
    storage_paths: list[Path] = Field(default_factory=list)
    #: Prune `workdir` of orphan attempt trees at most this often, in seconds
    #: (0 = every tick). A daemon killed mid-attempt never runs `cleanup`, so
    #: without this a dead daemon's trees sit until some *other* attempt
    #: finishes (cornerstone/fleet#177).
    sweep_interval_s: int = 600
    #: Byte cap for `workdir`: `keep_workspaces` is clamped to what this
    #: affords at the current mean attempt size. 0 = no cap.
    workdir_max_bytes: int = 0
    #: Byte cap for the kept dsh session logs under `<workdir>/logs`, oldest
    #: dropped first by the periodic sweep. They are spend forensics
    #: (`fleet dsh-usage`), ~1 GB/day at 2026-09 pod rates; nothing pruned them
    #: and they reached 15 GB of a 100 GB root (cornerstone/fleet#419). 0 = no cap.
    session_logs_max_bytes: int = 8 * 1024**3

    @field_validator("sweep_interval_s", "workdir_max_bytes", "session_logs_max_bytes")
    @classmethod
    def _non_negative(cls, value: int) -> int:
        if value < 0:
            raise ValueError("must be >= 0")
        return value


class GiteaConfig(_Base):
    url: str = "https://git.example.internal"
    token_env: str = "GITEA_TOKEN"
    bot_login: str = "claude-bot"
    #: Environment variable holding the *reviewer* identity's token. corner's
    #: master requires one approval from a whitelisted approver, and Gitea
    #: forbids a PR's author from approving its own PR — so the critic's
    #: approval has to be submitted under a different account than `bot_login`.
    #: Unset means "no approvals": the fleet still reviews, but Gitea refuses
    #: the merge with 405 "Does not have enough approvals".
    reviewer_token_env: str = "FLEET_REVIEWER_TOKEN"
    #: The Gitea account that token belongs to; recorded on the `review` event.
    reviewer_login: str = "pr-review-prep-agent"

    #: Environment variable holding the *merger* identity's token. corner's
    #: master sets `enable_merge_whitelist` and names only a few accounts in
    #: `merge_whitelist_usernames`; the author bot is not one of them, so the
    #: merge is answered 405 "User not allowed to merge PR". Unset means "merge
    #: as the author", which is right for any repo without a merge whitelist.
    merger_token_env: str = "FLEET_MERGER_TOKEN"
    #: The Gitea account that token belongs to; recorded on the `merge` event.
    merger_login: str = "pr-merge-agent"

    def token(self) -> str | None:
        """The token itself is never in the config file, only its variable name."""
        return os.environ.get(self.token_env) or None

    def reviewer_token(self) -> str | None:
        """The reviewer identity's token, or None when none is provisioned."""
        return os.environ.get(self.reviewer_token_env) or None

    def merger_token(self) -> str | None:
        """The merger identity's token, or None when none is provisioned."""
        return os.environ.get(self.merger_token_env) or None


class SchedulingConfig(_Base):
    """One admission policy, shared by workers and reviewers."""

    priority_repos: list[str] = Field(default_factory=lambda: ["cornerstone/cods"])
    aging_interval_s: int = Field(default=3600, ge=0)
    aging_max_steps: int = Field(default=1, ge=0, le=2)
    #: Spare job capacity per model group, shared across its deployments.
    #: Priority repos and explicitly critical jobs can use it. Zero disables it.
    urgent_headroom_jobs: int = Field(default=0, ge=0)


class ModelPlaneConfig(_Base):
    kv_pool_tokens: dict[str, int] = Field(default_factory=dict)
    max_seqs: int = 256
    #: `extract` is deliberately an order of magnitude smaller than the others.
    #: A fix pod holds one long conversation and wants a fix pod's window; an
    #: extract pod makes many *short* calls — one per page or page region, 2-10k
    #: tokens each, because a 248-page plan set does not fit in any window and is
    #: never sent as one sequence (the operator, corner #1702). The reservation is
    #: therefore per concurrent page call, multiplied by `subagent_headroom` the
    #: same way a pod's subagents are: `reservation()` is unchanged, and a
    #: document costs the KV pool what its concurrent page calls cost, not what
    #: its page count would.
    ctx_reserve: dict[str, int] = Field(
        default_factory=lambda: {"triage": 131072, "fix": 262144, "review": 262144, "extract": 16384}
    )
    #: One job is not one sequence: a real dsh run fanned out 7 subagents at
    #: once, so a lease reserves KV and sequence slots for the pod *and* its
    #: subagents (spec §8, 2026-09-03).
    subagent_headroom: int = 4
    probe_interval_s: int = 120

    #: Serving deployments explicitly reserved by the operator; empty by default.
    #: Excluded from new fleet leases, including retries and explicit models.
    #: Existing leases finish normally; this is admission control, not eviction.
    reserved_deployments: list[str] = Field(default_factory=list)

    def reserved_for_interactive(self, model: Any) -> bool:
        return getattr(model, "name", model) in self.reserved_deployments

    def reserve_for(self, stage: str) -> int:
        """KV tokens a lease for `stage` reserves; falls back to the fix reservation."""
        return self.ctx_reserve.get(stage, self.ctx_reserve.get("fix", 262144))

    def pool_for(self, model: Any) -> int:
        """The KV pool for one deployment. 0 = none declared = unlimited.

        Keyed by **deployment** first (`Qwen3.8-27B-FP8@a`), then by its group.
        A KV cache belongs to a serving process, not to a logical model, and on
        a real fleet two deployments of one group are not the same size — the
        two here measured 542,222 and 1,586,044 tokens.

        The deployment-first lookup is also a fix, not just a generalisation:
        this was keyed by the group in config and called with the deployment
        row name, so it returned 0 for every `…@a`-style row and the KV guard
        never applied at all.
        """
        name = getattr(model, "name", model)
        if name in self.kv_pool_tokens:
            return self.kv_pool_tokens[name]
        group = getattr(model, "group_name", None) or name
        return self.kv_pool_tokens.get(group, 0)


class ModelsConfig(_Base):
    ic: str = "Qwen3.8-27B-FP8"
    review: str = "claude-opus-5"
    #: The model an `extract` workflow's model-bearing stages run on (#222).
    #: Its own key rather than a reuse of `ic` because it is the merit ledger's
    #: A/B axis: the point of scoring extraction per configuration is being able
    #: to move this one line and measure the difference.
    extract: str = "Qwen3.8-27B-FP8"

    #: The adversarial re-reviewer (`adversarial-review`, #199). Empty means
    #: `review`: a second pass by the same model group is still worth having,
    #: because the brief is different — but a *different* group is better, and
    #: this is the one place to say so.
    adversary: str = ""

    @property
    def adversary_group(self) -> str:
        """The model group the adversary runs on; `review` when none is declared."""
        return self.adversary or self.review


class ReviewRoutingConfig(_Base):
    """Local independent review first; paid escalation is explicit and bounded."""

    local_first: bool = True
    paid_risks: list[str] = Field(default_factory=lambda: ["security", "money", "pii", "migration"])
    paid_on_advisory: bool = False
    local_call_tokens: int = Field(default=128_000, ge=1)
    paid_call_tokens: int = Field(default=100_000, ge=1)
    paid_run_tokens: int = Field(default=300_000, ge=0)
    paid_day_tokens: int = Field(default=600_000, ge=0)
    call_wall_s: int = Field(default=900, ge=1)


class AdviceConfig(_Base):
    enabled: bool = True
    tokens: int = Field(default=32_000, ge=1)
    wall_s: int = Field(default=180, ge=1)
    max_requests_per_run: int = Field(default=3, ge=0, le=20)
    queue_timeout_s: int = Field(default=600, ge=1)


class DshTelemetryConfig(_Base):
    """Native dsh session telemetry uses OTLP logs; export is opt-in."""

    mode: Literal["DISABLED", "FULL", "FEEDBACK_ONLY"] = "DISABLED"
    endpoint: str = ""
    shutdown_timeout_ms: int = Field(default=3000, ge=1, le=30000)

    @model_validator(mode="after")
    def valid_collector(self) -> DshTelemetryConfig:
        from urllib.parse import urlsplit

        if self.mode != "DISABLED":
            parsed = urlsplit(self.endpoint)
            if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.path != "/v1/logs":
                raise ValueError("enabled dsh telemetry needs an HTTP(S) collector endpoint ending /v1/logs")
        return self


class DshConfig(_Base):
    telemetry: DshTelemetryConfig = Field(default_factory=DshTelemetryConfig)
    bin: str = "/opt/fleet/dsh/node_modules/.bin/dsh"
    #: Source-built headless release; interactive TUI keeps its own compatible
    #: legacy binary until a replacement interactive UI has been validated.
    headless_bin: str = ""
    headless_template_home: str = ""
    #: Verified source runtime mounted read-only at its host path in worker pods.
    headless_runtime: str = ""
    #: Serving image-count limits for the reviewed source-built adapter. Keys
    #: are deployment names or model groups; omission preserves upstream policy.
    headless_max_request_images: dict[str, Annotated[int, Field(strict=True, gt=0, le=2**53 - 1)]] = Field(
        default_factory=dict
    )
    node: str = "/usr/local/node-22/bin/node"
    #: Written into the generated `settings.yaml` provider block. It is *not* an
    #: env var: nothing in `@deepseek-ai/dsh-llm-pi-ai` reads `DSH_STREAM_IDLE_MS`
    #: (verified against a real install, cornerstone/fleet#18).
    stream_idle_ms: int = 1_800_000
    #: The shared `DSH_HOME` every per-attempt home is copied from: its
    #: `profiles/headless/` carries the plugin bundles and the `dsh-mcp-client`
    #: package a pod needs. Built once by `deploy/bootstrap-ct.sh`; the sentinel
    #: only ever reads it. Empty disables the copy (dev boxes with no dsh).
    template_home: str = "/opt/fleet/dsh-home-template"
    #: The profile an interactive pod boots (`fleet run --interactive`). The
    #: `headless` profile answers one task and exits — there is nothing to type
    #: at — so an attachable pod needs dsh's terminal UI profile, which
    #: `deploy/bootstrap-ct.sh` materialises alongside `headless`.
    interactive_profile: str = "tui"


class RunnerConfig(_Base):
    """The `runner` harness (#222): how a declared entrypoint is executed.

    `python` is the interpreter, used as `python -m <entry>`. `bin` replaces it
    outright and is the hook a consumer repo needs when its entrypoint has
    dependencies the node's interpreter does not have — `uv run python` in
    corner's checkout, say. Both run with the workspace as the cwd, so `-m`
    resolves the module out of the checked-out repo and nothing has to be
    installed on the node.
    """

    python: str = "python3"
    bin: str = ""


class ClaudeCodeConfig(_Base):
    """The `claude-code` adapter. `args` accepts safe optional CLI controls,
    such as effort, max turns and per-call cost; role overrides are rejected."""

    bin: str = "claude"
    args: list[str] = Field(default_factory=list)


#: dsh's `THINKING_LEVELS`, verified against the installed plugin on the fleet
#: CT. The **outer** bound on `harness.effort`, because a level dsh does not know
#: does not fail validation anywhere useful: the provider block registers no
#: adapter and every pod dies with
#: `NO_ADAPTER: no adapter registered for provider "<route>"`.
THINKING_LEVELS = ("off", "minimal", "low", "medium", "high", "xhigh", "max")

ThinkingLevel = Literal["off", "minimal", "low", "medium", "high", "xhigh", "max"]

#: What the **endpoint** honours, which is a smaller set than dsh accepts and is
#: the one that actually decides. vLLM/Qwen3.8 answers a level outside it with
#: `400 {"message": "Unexpected reasoning effort high. Supported types are xhigh
#: (default), medium, and low."}` on the first call — so declaring all seven arms
#: a 400 for four of them. dsh validates the *declaration*; the server decides
#: what it honours, and only a live turn tells them apart.
DEFAULT_EFFORT_LEVELS = ("low", "medium", "xhigh")


class HarnessConfig(_Base):
    ic: str = "dsh"
    #: The independent critic's harness (spec §8b); falls back to `ic` when the
    #: review model or its harness is unavailable.
    review: str = "claude-code"
    #: The reasoning effort a pod runs at. Two jobs, one value: it is recorded
    #: on every attempt as a merit-ledger key (spec 13b), **and** it is what the
    #: generated `settings.yaml` both *offers* dsh (per-model
    #: `reasoningEfforts`) and *selects* (provider-level `reasoning`).
    #:
    #: Defaulting to `None` left both keys out, which leaves the surface offering
    #: only the provider's default — `xhigh`. On CT 100 that bought attempts
    #: with 0-2 tool calls and 260k-1.16M input tokens: the pods thought the
    #: budget away without doing anything. `None` still means "emit neither key
    #: and take dsh's default", which is the escape hatch and not a setting
    #: anybody should want.
    effort: ThinkingLevel | None = "medium"
    #: The levels declared to dsh in the model entry's `reasoningEfforts` map.
    #: Not cosmetic: `harness.effort` must be one of them or dsh refuses to boot
    #: (`UNSUPPORTED_REASONING_EFFORT`), and a level the *endpoint* does not
    #: honour 400s on the first call. Keep this to what the served model answers
    #: to — for vLLM/Qwen3.8 that is exactly `low`, `medium`, `xhigh`.
    effort_levels: list[ThinkingLevel] = Field(default_factory=lambda: list(DEFAULT_EFFORT_LEVELS))
    dsh: DshConfig = Field(default_factory=DshConfig)
    claude_code: ClaudeCodeConfig = Field(default_factory=ClaudeCodeConfig)
    runner: RunnerConfig = Field(default_factory=RunnerConfig)

    @model_validator(mode="after")
    def _effort_is_declared(self) -> HarnessConfig:
        """`effort` must be one of `effort_levels`, or no pod boots.

        This is the check that matters. The `Literal` above only keeps the value
        inside dsh's vocabulary; it is membership in the declared map that dsh
        enforces at boot, in under a second, with a message that names neither
        the setting nor the file. Fail the config load instead.
        """
        if self.effort is None:
            return self
        if not self.effort_levels:
            raise ValueError("harness.effort_levels is empty: set harness.effort to null or declare a level")
        if self.effort not in self.effort_levels:
            raise ValueError(
                f"harness.effort {self.effort!r} is not in harness.effort_levels "
                f"{list(self.effort_levels)!r}: dsh refuses to boot with "
                f"UNSUPPORTED_REASONING_EFFORT. Add it to effort_levels only if the served "
                f"endpoint honours it — vLLM/Qwen3.8 answers anything but low/medium/xhigh "
                f'with 400 "Unexpected reasoning effort".'
            )
        return self


class FencesConfig(_Base):
    """Paths no pod may write to, globally and per repo (spec §4.5, §8).

    Two shapes load. The flat list every config before cornerstone/fleet#102
    used is still accepted and means `default`::

        fences: [".env*", "onto/migrations/", ".gitea/workflows/", "fleet/"]

    The mapping adds per-repo fences, keyed by `owner/repo` exactly as `repos:`
    names them::

        fences:
          default: [".env*", "onto/migrations/", ".gitea/workflows/"]
          by_repo:
            cornerstone/fleet: ["deploy/", "config*.yaml"]

    A repo's effective list is `default` **plus** its own entries, never
    instead of them: a per-repo list that could drop `.env*` would be a way to
    unfence a secret by editing one line, and the fence is the one guard §4.5
    is built on. Patterns are matched by `fleet.fences` — root-anchored unless
    they are a bare basename glob; see that module for the rule.
    """

    default: list[str] = Field(default_factory=list)
    by_repo: dict[str, list[str]] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _accept_flat_list(cls, value: Any) -> Any:
        """`fences: [...]` (the pre-#102 shape) is read as `fences.default`."""
        if isinstance(value, list):
            return {"default": list(value)}
        return value

    def for_repo(self, repo: str) -> list[str]:
        """The fences an attempt on `repo` runs under: default + that repo's own."""
        merged = list(self.default)
        for pattern in self.by_repo.get(repo or "", []):
            if pattern not in merged:
                merged.append(pattern)
        return merged


class RiskPathClass(_Base):
    """One named path class that forces an adversarial re-review (#199).

    Two shapes load, the same way `fences` takes a flat list or a mapping::

        risk_paths:
          by_repo:
            cornerstone/corner:
              id-rewriting: ["ingest/ingest/lib/resolution.py"]      # bare list
              deploy:
                paths: ["scripts/deploy*"]
                requires_data: false

    `paths` are matched by `fleet.fences.fence_hit`, so they read exactly like
    fence patterns: a pattern containing a `/` is root-anchored, a bare
    basename glob matches at any depth.

    `requires_data` is the rule from #199.4: for a class that rewrites
    production identifiers the adversary has to *count the cohort on real
    data*. A pod that cannot reach data has not done that review, so its
    verdict is capped at advisory and the merge stays a human's.
    """

    paths: list[str] = Field(default_factory=list)
    requires_data: bool = False

    @model_validator(mode="before")
    @classmethod
    def _accept_bare_path_list(cls, value: Any) -> Any:
        if isinstance(value, list):
            return {"paths": list(value)}
        return value


#: The corner path classes #199 names, shipped as the default so the stage is
#: live on the repo it was filed for without a hand edit to the deployed
#: `/opt/fleet/config.yaml`. Declaring `risk_paths:` in a config replaces this.
DEFAULT_RISK_PATHS: dict[str, dict[str, dict[str, Any]]] = {
    "cornerstone/corner": {
        "id-rewriting": {
            "paths": [
                "ingest/ingest/assets/golden_resolver.py",
                "ingest/ingest/lib/resolution.py",
            ],
            # corner#1519: owner-name extraction shipped past a critic and a
            # fixer, and only a hand-run prod count found that <4% of ids
            # churned. Nobody had counted. Now nobody merges without counting.
            "requires_data": True,
        },
        "migration": {"paths": ["onto/migrations/"]},
        "deploy": {"paths": ["scripts/deploy*", ".gitea/workflows/"]},
    }
}


class RiskPathsConfig(_Base):
    """Which changed paths put a route through `adversarial-review` (#199).

    `default` applies to every repo; `by_repo` ADDS to it for one repo, the
    same rule `fences` uses — a per-repo entry can widen the adversarial net
    but never shrink it, because the whole point of the stage is that the
    author of a risky change is not the one who decides it is safe.
    """

    default: dict[str, RiskPathClass] = Field(default_factory=dict)
    by_repo: dict[str, dict[str, RiskPathClass]] = Field(
        default_factory=lambda: {
            repo: {name: RiskPathClass.model_validate(spec) for name, spec in classes.items()}
            for repo, classes in DEFAULT_RISK_PATHS.items()
        }
    )

    def for_repo(self, repo: str) -> dict[str, RiskPathClass]:
        """The path classes a run on `repo` is judged against (default + its own)."""
        merged = dict(self.default)
        merged.update(self.by_repo.get(repo or "", {}))
        return merged


class LabelsConfig(_Base):
    trigger: list[str] = Field(default_factory=lambda: ["bug"])
    skip: list[str] = Field(default_factory=list)
    risk: list[str] = Field(default_factory=list)


#: Evidence classes fleet enforces **itself**, used when config does not name
#: them. `required_evidence` returns [] for an unknown class, which for a class
#: the *loop* gates on means the gate silently passes everything — and the
#: deployed config is a file nobody edits when a new class ships. `data-shaped`
#: (#222) is gated by `_stage_deliver`, so it gets a floor in code.
#:
#: `facts.json` **and** `pages/`. `facts.json` alone makes the check a tautology
#: — the runner harness already refuses to succeed without it — and `pages/` is
#: the one requirement that carries weight: `evidence-in-text` is the
#: hallucination gate, it needs the text layer, and without one it passes *with
#: a warning*. A run whose render stage produced no pages would otherwise
#: deliver green with the only gate that can catch an invented value skipped.
#: The `render` stage always writes the layer, so requiring it costs a correct
#: run nothing and turns a silent skip into a park.
#:
#: `scoreboard.json` stays optional: it exists only for a subject that has
#: labels (corner #1741), and requiring it would fail every unlabelled document.
BUILTIN_EVIDENCE: dict[str, tuple[str, ...]] = {"data-shaped": ("facts.json", "pages/")}


class ChangeClassConfig(_Base):
    evidence: list[str] = Field(default_factory=list)
    owner: str | None = None
    risk: list[str] = Field(default_factory=list)


class DayBudget(_Base):
    ic_tokens: int = 40_000_000
    review_tokens: int = 6_000_000


class PerRunBudget(_Base):
    tokens: int = 2_000_000
    wall_s: int = 1800
    attempts: int = 3


class CIConfig(_Base):
    """How an attempt in `ci_wait` reads its commit's combined status (cornerstone/fleet#111).

    `required_contexts` is per repo, keyed by `owner/repo` exactly as `repos:`
    names them. It is the **closed** set of contexts that must be green for the
    attempt to advance; a repo not listed falls back to the Actions run: every
    context whose job did not come back `skipped`. The fallback exists because
    a job Gitea skipped by `if:` (the `deploy` job on `pull_request`) never
    runs, but Gitea leaves its commit status at `pending` forever — and a
    pending context holds the combined state, so the attempt never leaves
    `ci_wait` and no PR ever reaches the critic.
    """

    required_contexts: dict[str, list[str]] = Field(default_factory=dict)
    #: Bound historical reconciliation so parked PRs cannot monopolize a tick.
    parked_poll_batch: int = Field(default=20, ge=1)
    #: How long an attempt may sit in `ci_wait` before it is parked with "CI
    #: never reported". A runner that never reports, a workflow that never
    #: starts and a repo with no CI at all all read `pending`/`unknown`
    #: forever, and no other sweep looks at `ci_wait` (its lease was released
    #: at push). Non-positive disables the park.
    wait_deadline_s: int = 3600

    def required_for(self, repo: str) -> list[str] | None:
        """The contexts `repo` must be green on; None = derive from the Actions run."""
        return list(self.required_contexts[repo]) if repo in self.required_contexts else None


class StalePRsConfig(_Base):
    """The periodic sweep for approved-and-green fleet PRs that fall behind base (#408).

    corner's master moves every ~30 min, `block_on_outdated_branch` refuses a
    merge of a head that lags it, and once the merge stage has left a PR
    nothing on the fleet side re-updates it: the 2026-09-16 incident sat 17
    hours until a human updated the branch by hand. The sweep runs every tick
    (same cadence as the review feeder) and merges the base into the head with
    `style=merge` — merge, never rebase, because a rebase invalidates the
    approval riding on the head on this Gitea.
    """

    #: At most this many branch updates per tick, across all repos. 0 disables
    #: the sweep entirely.
    max_updates_per_tick: int = Field(default=3, ge=0)
    #: A PR updated this many times without merging is parked with a comment
    #: naming the treadmill — a head that keeps falling behind a moving base
    #: is a human's decision (land it now or close it), not a retry loop.
    park_after_updates: int = Field(default=3, ge=1)


class ParkChurnConfig(_Base):
    """The periodic sweep for budget-parked branches that churn without converging.

    A budget kill (wall clock, tokens) parks the attempt's tree as a WIP commit
    so the next attempt resumes it — the chain is the design, and multi-hour
    work lands through it. But a chain whose parks rewrite each other, whose
    attempts die in setup, or that re-presents the same blockers is not
    progressing; it is a retry loop wearing a savepoint costume. The sweep runs
    every tick and judges each branch's trailing window of `wip.carried` parks:

    * displacement vs path: the net tree change over the window, restricted to
      files the agent touched (master merges between parks excluded), divided
      by the attempted change. The net is diffed locally from both ends of
      each touched path. Near 1 every line stuck; near 0 the attempts
      oscillated — wrote then rewrote.
    * empty attempts: parks carrying almost no code, where the hour went to
      setup and retries rather than the fix.
    * review trajectory: the newest two verdicts carrying the same located
      `[BLOCKING]` signature.
    * CI trajectory: the same failing contexts on every park in the window.

    Any one trigger parks the branch's latest attempt under `needs-human` with
    a comment carrying the evidence. A branch the sweep cannot read (a Gitea
    lookup fails, a park lacks its SHA) is skipped, never judged — a lookup
    error must not park live work.
    """

    #: At most this many churn parks per tick, across all repos. 0 disables
    #: the sweep entirely.
    max_parks_per_tick: int = Field(default=3, ge=0)
    #: Trailing parks judged per branch. 2 is the minimum that can show
    #: motion; the CI trigger needs the window full.
    window: int = Field(default=3, ge=2)
    #: Displacement / path below this, with a path above `min_path_lines`,
    #: reads as oscillation.
    min_efficiency: float = Field(default=0.15, ge=0.0, le=1.0)
    #: Path floor (added + deleted lines) for the oscillation trigger, so a
    #: two-line fix touched twice does not read as churn.
    min_path_lines: int = Field(default=50, ge=1)
    #: A park carrying fewer added + deleted lines than this is an empty
    #: attempt; two in a row trigger.
    empty_attempt_lines: int = Field(default=15, ge=1)
    #: A window touching more files than this is skipped, not half-diffed —
    #: the displacement read is two blob fetches per file.
    max_displacement_files: int = Field(default=50, ge=1)


class BudgetsConfig(_Base):
    day: DayBudget = Field(default_factory=DayBudget)
    per_run: PerRunBudget = Field(default_factory=PerRunBudget)
    #: Multiplier on the reported input tokens when billing the daily budget
    #: (`charged_tokens`). 1.0 is the honest bill — `in - cache + out` — and
    #: the right value once dsh reports `cached_tokens`. Until it does, `cache`
    #: is always 0 on the wire and the gate bills the whole re-sent prompt, so
    #: a local fleet (tokens are capacity there, not money) sets this below 1.0
    #: to approximate the new-token fraction (cornerstone/fleet#105).
    input_weight: float = Field(default=1.0, ge=0.0, le=1.0)

    def day_tokens(self, tier: str) -> int:
        """Daily token ceiling for a tier name (`ic` / `review`); 0 = no ceiling."""
        return {"ic": self.day.ic_tokens, "review": self.day.review_tokens}.get(tier, 0)


def charged_tokens(tokens_in: int, tokens_out: int, tokens_cache: int = 0, input_weight: float = 1.0) -> int:
    """The daily-budget charge for one usage report: new input plus output (#105).

    `tokens_in` is the whole prompt re-sent on the turn — the prefix cache
    re-serves almost all of it, and `tokens_cache` is the cached *part* of
    `tokens_in`, not an addition to it. Billing `in + out + cache` charged the
    cached prefill twice, and with dsh's `cached_tokens` still off the wire
    (cache always 0) it charged full price for work the KV reservation already
    gates — the 63.1M that tripped a 40M ceiling on 2026-09-04.

    The charge is therefore `max(tokens_in * input_weight - tokens_cache, 0)
    + tokens_out`: at the default weight 1.0, exactly `in - cache + out`; with
    a weight below 1.0, the stopgap a local deployment uses until the cached
    tokens reach the wire (reset it to 1.0 once they do).
    """
    new_in = int(tokens_in) * float(input_weight) - int(tokens_cache)
    return int(max(new_in, 0)) + int(tokens_out)


def resolve_question_ttl(requested: int | None, *, default_s: int, min_s: int) -> tuple[int, int]:
    """`(requested, effective)` seconds for one question (cornerstone/fleet#75).

    A pod may lengthen its own wait but never shorten it past the floor. One
    passed `ttl_s: 1`; the question expired a second later, nobody could
    possibly have answered it, and the attempt parked itself ("question
    q5c0170 unanswered after 1s") while `questions.human_ttl_s` said 4 hours.

    When the pod asks for nothing the operator's configured TTL stands exactly
    as written: the floor is a guard against the *pod*, not a second opinion on
    the config file (and tests that set `human_ttl_s: 0` to exercise the
    fallback path mean it).
    """
    if not requested:
        return int(default_s), int(default_s)
    asked = int(requested)
    return asked, max(asked, int(min_s))


class QuestionsConfig(_Base):
    human_ttl_s: int = 14_400
    #: Floor under a pod-supplied `ttl_s`, in seconds. Ten minutes is the least
    #: time in which a human could plausibly see a question and answer it.
    min_ttl_s: int = 600
    fallback: str = "park"

    def ttl_for(self, requested: int | None) -> tuple[int, int]:
        """`(requested, effective)` for a pod-supplied `ttl_s` (may be `None`)."""
        return resolve_question_ttl(requested, default_s=self.human_ttl_s, min_s=self.min_ttl_s)


class LeaseConfig(_Base):
    ttl_s: int = 90


class ApiConfig(_Base):
    """`fleetd`'s HTTP surface (spec §6b). Read endpoints are open on the tailnet;
    writes need `Authorization: Bearer $<token_env>`."""

    port: int = 8300
    host: str = "0.0.0.0"  # noqa: S104 - tailnet-only container, fronted by traefik
    token_env: str = "FLEET_ADMIN_TOKEN"

    def token(self) -> str | None:
        return os.environ.get(self.token_env) or None


class EgressConfig(_Base):
    """What a sandboxed pod is allowed to talk to (spec #51 "Network").

    The policy is stated as three rules rather than one list, because "allowlist"
    is not achievable for package mirrors: `deb.debian.org`, `registry.npmjs.org`
    and `pypi.org` are CDN names behind rotating addresses, and pinning them to
    IPs breaks on the mirror's next deploy, not on ours.

    So the rule that actually carries the security is the second one:

    1. `allow` — exact `host:port` endpoints the pod needs (the Gitea relay, both
       vLLM endpoints, DNS). Permitted.
    2. `private_cidrs` — the lab. Dropped, except for what rule 1 named. This is
       the whole point: a pod cannot reach prod, Postgres, MinIO, Neo4j, the
       Proxmox host or any other CT.
    3. `public_ports` — the open internet, on these ports only, for the mirrors.

    A pod that wants something not covered asks a human; it does not get a hole.
    """

    allow: list[str] = Field(
        default_factory=lambda: [
            "10.0.1.10:3080",  # Gitea relay — the only way to git.example.internal from app VLAN
            "10.0.3.31:8001",  # vLLM Qwen3.8-27B-FP8 @a
            "10.0.3.32:8002",  # vLLM Qwen3.8-27B-FP8 @b
            "10.0.1.53:53",  # DNS
        ]
    )
    private_cidrs: list[str] = Field(
        default_factory=lambda: [
            "10.0.0.0/8",
            "172.16.0.0/12",
            "192.168.0.0/16",
            "100.64.0.0/10",  # tailnet
            "169.254.0.0/16",  # link-local, incl. cloud metadata
        ]
    )
    public_ports: list[int] = Field(default_factory=lambda: [80, 443])
    #: The nameserver every pod is pinned to (`docker run --dns`), and the one
    #: a `pod.egress` grant is resolved through — by asking the pod itself.
    #:
    #: fleet#402: the node's own resolver (10.0.3.1, with a tailnet search
    #: domain) answers `app.staging.example.internal` inconsistently — sometimes
    #: the AdGuard rewrite 10.0.3.23, sometimes the public 100.64.0.10. A
    #: grant rendered from one answer and a pod connecting on the other is a
    #: pod that never loads the login page. Pinning the pod here and resolving
    #: the grant from inside it means the chain and the pod cannot disagree.
    #: Empty leaves docker's default (the node's resolv.conf) and resolves
    #: grants on the node instead.
    resolver: str = "10.0.1.53"


class SandboxConfig(_Base):
    """Per-attempt isolation (spec #51).

    `mode: none` is the pre-#51 behaviour — the harness runs directly on the node,
    sharing its filesystem, network and uid with every other pod. It stays the
    default so this lands dark and a node without a built image keeps working;
    `mode: docker` is the one that actually isolates.

    The limits are per *pod*, and the node has to hold `max_pods x memory_mb`
    alongside fleetd and Postgres — admission does not know about these, so they
    are sized against `node`, not against a single attempt's appetite.
    """

    mode: str = "none"
    #: Refuse `tests.run` / `build.run` when the attempt has no pod, instead of
    #: running the agent's command on the node. With fleet-mcp host-side those
    #: tools execute wherever the *server* is, so on an unsandboxed attempt they
    #: are an unrestricted shell as the daemon's uid. This is the single key
    #: that closes that edge without Docker being on everywhere.
    require: bool = False
    #: Image tag built by `deploy/pod/build-pod-image.sh`.
    #:
    #: Empty means **derive it from `deploy/pod/VERSION` in the deployed tree**,
    #: which is the point: the repo is the deployment mechanism, so a Dockerfile
    #: change should reach the box by being merged and nothing else. Naming the
    #: tag here instead makes a VERSION bump a two-place change, one of which is
    #: an untracked file on the CT that no PR can touch — the same shape as the
    #: unit file that merged green and did nothing for hours, and as the image
    #: the deploy never rebuilt. Set it explicitly only to pin a pod to an older
    #: image deliberately.
    image: str = ""
    #: Docker CLI to shell out to (a path, or something else CLI-compatible).
    docker_bin: str = "docker"
    #: Hard resource ceilings. `cpus` is fractional (docker --cpus).
    cpus: float = 2.0
    memory_mb: int = 4096
    #: `--pids-limit`: a fork bomb in a pod must not take the node down with it.
    pids: int = 512
    #: tmpfs mounted at /tmp. dsh's spill plugin mkdtemps there on every boot,
    #: and a pod's scratch has no business surviving the pod.
    tmpfs_mb: int = 1024
    #: Docker bridge network the pods share; also the interface name the egress
    #: rules match on, so it is fixed rather than docker's generated `br-<id>`.
    network: str = "fleet-pods"
    #: Subnet for that bridge. Explicit so the egress rules can name it.
    subnet: str = "172.31.240.0/24"
    #: Seconds to wait for `docker stop` before `docker kill`.
    stop_timeout_s: int = 10
    #: How many *failed* pods to leave on the node for `docker logs` /
    #: `docker inspect`, newest first. 0 removes them like any other.
    #:
    #: A pod that dies during plugin boot prints its reason to the container and
    #: nothing reaches the harness pipe. Removing it on teardown destroyed the
    #: only copy — that is how a `421 Invalid Host header` stayed invisible
    #: through 284 failures, and a `127` through another 57. The stdout tail is
    #: captured into the failure event either way; this keeps the container
    #: itself, which is the only thing that answers "what did its environment
    #: actually look like".
    keep_failed: int = 3
    egress: EgressConfig = Field(default_factory=EgressConfig)

    @property
    def enabled(self) -> bool:
        return self.mode == "docker"

    @field_validator("mode")
    @classmethod
    def _known_mode(cls, v: str) -> str:
        if v not in ("none", "docker"):
            raise ValueError(f"sandbox.mode must be 'none' or 'docker', not {v!r}")
        return v

    def image_tag(self, root: Path | None = None) -> str:
        """The image a pod runs in: `image` if set, else `fleet-pod:<VERSION>`.

        `VERSION` is read from the deployed source tree, so the tag the daemon
        asks Docker for and the tag the deploy just built are the same string by
        construction rather than by somebody remembering.
        """
        if self.image:
            return self.image
        base = root or Path(__file__).resolve().parents[2]
        try:
            version = (base / "deploy" / "pod" / "VERSION").read_text().strip()
        except OSError:
            version = ""
        return f"fleet-pod:{version}" if version else "fleet-pod:1"

    def evidence_image(self, root: Path | None = None) -> str:
        """The image string evidence provenance records, or "" when pods run on the host.

        Configuration, not `docker inspect`: the container an attempt ran in is
        already stopped by the time the verifier recomputes provenance, and the
        two sides then disagree about an id that was never the point (#258).
        """
        return self.image_tag(root) if self.mode == "docker" else ""


class TelemetryConfig(_Base):
    """Where the fleet reads *corner's* production logs from (§5.2, `loki.query`).

    The default is the hypervisor host's relay address, not Loki itself: the fleet CT
    is on app VLAN and Loki on services VLAN, so `10.0.2.12:3100` is unreachable from
    where this code runs. Pointing the default at the relay means a node with
    `deploy/fleet-loki-relay.service` installed works with no config edit, and a
    node without it fails in one obvious place instead of timing out per query.
    """

    loki_url: str | None = "http://10.0.1.10:3101"
    max_lines: int = 1000
    #: Wall clock for one Loki query, host-side.
    timeout_s: float = 30.0


class NtfyConfig(_Base):
    url: str = "https://ntfy.sh"
    topic_alerts: str = "example-alerts"
    topic_questions: str = "example-questions"
    enabled: bool = False


class AutomationConfig(_Base):
    """One `automations:` entry (docs/AUTOMATIONS.md §2.1).

    An automation is operator config, so it is the authority on its own trigger
    label: naming `workflow: recap` makes `fleet:recap` a trigger for that
    workflow without it being listed in `labels.trigger`, exactly as
    `labels.trigger` is the authority for `bug`. An originator that files
    *ordinary* work (`bug`, `type:feature`) still needs those in
    `labels.trigger` — config stays the authority for the ordinary path.
    """

    name: str
    #: `fleet.originators.<originator>` — the module that registers it.
    originator: str
    #: 5-field crontab, evaluated in `Config.timezone`. Exactly one of
    #: `cron` / `poll_s`.
    cron: str | None = None
    #: Event-shaped automations run every `poll_s` seconds instead.
    poll_s: int | None = None
    #: Fire on the first tick after a restart rather than waiting for the next
    #: cron occurrence. Off by default: a daemon restarted six times in an hour
    #: must not file six recaps.
    fire_on_start: bool = False
    repo: str | None = None
    repos: list[str] = Field(default_factory=list)
    #: The workflow the filed issues route to; also the `fleet:<workflow>`
    #: trigger label the originator puts on them.
    workflow: str | None = None
    #: Passed to the originator verbatim.
    params: dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True

    @model_validator(mode="after")
    def _exactly_one_schedule(self) -> AutomationConfig:
        if bool(self.cron) == bool(self.poll_s):
            raise ValueError(
                f"automation {self.name!r}: set exactly one of cron / poll_s "
                f"(cron={self.cron!r}, poll_s={self.poll_s!r})"
            )
        if self.poll_s is not None and self.poll_s <= 0:
            raise ValueError(f"automation {self.name!r}: poll_s must be > 0")
        if not self.repo and not self.repos:
            raise ValueError(f"automation {self.name!r}: set repo or repos")
        return self

    @property
    def kind(self) -> str:
        """`cron` or `poll` — how this automation is scheduled."""
        return "cron" if self.cron else "poll"

    @property
    def schedule(self) -> str:
        """The schedule as one printable string, for the CLI/API table."""
        return self.cron if self.cron else f"every {self.poll_s}s"

    @property
    def repo_names(self) -> list[str]:
        """`repo` first, then `repos`, de-duplicated and order-preserving."""
        names = ([self.repo] if self.repo else []) + list(self.repos)
        return list(dict.fromkeys(n for n in names if n))

    @property
    def trigger_label(self) -> str | None:
        """`fleet:<workflow>` — the label this automation's issues carry, if any."""
        return f"fleet:{self.workflow}" if self.workflow else None


class OriginateConfig(_Base):
    """Bounds on one firing of one originator (docs/AUTOMATIONS.md §2.5)."""

    #: An originator that wants to file 200 issues is a bug; the excess is
    #: logged, not filed.
    max_proposals: int = 20


class EscalationRule(_Base):
    """What a `REJECT` escalates to (docs/AUTOMATIONS.md §4). Consumed by WP-B2."""

    model: str | None = None
    harness: str | None = None
    #: Escalation runs on the review tier — real money — so it is capped.
    max_per_day: int = 5


class EscalationConfig(_Base):
    rejected: EscalationRule = Field(default_factory=EscalationRule)


class RepoConfig(_Base):
    """One entry in `repos:` (spec §8).

    Two shapes load into the same model. A bare string (the pre-#15 shape)
    declares the repo with **no** smoke command, so the `smoke` stage stays a
    no-op; a mapping may name one::

        repos:
          - cornerstone/corner
          - name: cornerstone/bugfix-testbed
            smoke_cmd: make check
            image: fleet-pod-bugfix:1

    `smoke_cmd` is the command the `smoke` stage runs in the attempt's
    workspace after the merge; its exit code is the verdict (0 = pass,
    anything else parks the run with `review:held`).

    `image` is the pod image an attempt on this repo runs in (#90): the base
    `fleet-pod` image is the default, and a repo whose own test/build
    toolchain needs more than its baseline declares its own image here
    instead of widening the base for every repo.
    """

    name: str
    smoke_cmd: str | None = None
    image: str | None = None


class GpuConfig(_Base):
    """Where the vLLM instances live, for `fleet gpu up|down`.

    PR #50 hardcoded `hypervisor-host` — a Mac-only ssh alias that resolves neither
    in the CI runner nor on the fleet CT, which is why its review was advisory
    (cornerstone/fleet#98). Which box, which units and which ports are facts
    about a deployment, so they belong here; `$FLEET_GPU_HOST` still overrides
    the host for a one-off.
    """

    host: str = "root@10.0.1.10"
    #: GPU number → systemd unit on `host`.
    units: dict[int, str] = Field(default_factory=lambda: {0: "vllm-qwen@0", 1: "vllm-qwen@1"})
    #: GPU number → the port its instance serves `/v1/models` on.
    ports: dict[int, int] = Field(default_factory=lambda: {0: 8001, 1: 8002})
    #: GPUs whose instance the fleet depends on. Stopping one takes the
    #: dispatcher's model out from under every running pod, so `gpu down`
    #: refuses these without `--force`.
    resident: list[int] = Field(default_factory=lambda: [0])
    #: How long `gpu up|down` polls `/v1/models` before giving up.
    ready_timeout_s: float = 90.0
    #: Readiness poll interval.
    poll_s: float = 2.0

    def unit(self, gpu: int) -> str:
        """The systemd unit for `gpu`. Raises `KeyError` for a GPU this fleet has no entry for."""
        return self.units[gpu]

    def port(self, gpu: int) -> int:
        return self.ports[gpu]

    @property
    def gpus(self) -> list[int]:
        """The GPUs this fleet knows about, in order."""
        return sorted(self.units)


class MeetingsConfig(_Base):
    enabled: bool = False
    token_env: str = Field(default="FLEET_MEETINGS_TOKEN", pattern=r"^FLEET_MEETINGS_[A-Z_]+$")
    nc_url: str = "https://cloud.example.internal"
    nc_user: str = "secretary"
    nc_password_env: str = Field(default="MEETINGS_NC_PASS", pattern=r"^MEETINGS_[A-Z_]+$")
    stt_url: str = "http://10.0.3.33:9000"
    llm_url: str = "http://10.0.3.30:4000"
    llm_key_env: str = Field(default="MEETINGS_LLM_KEY", pattern=r"^MEETINGS_[A-Z_]+$")
    fallback_models: list[str] = Field(default_factory=list)
    retry_s: int = Field(default=30, ge=1)
    max_attempts: int = Field(default=12, ge=1)
    ntfy_url: str = ""
    followups_repo: str = ""
    gitea_url: str = "https://git.example.internal"
    gitea_token_env: str = Field(default="MEETINGS_GITEA_TOKEN", pattern=r"^MEETINGS_[A-Z_]+$")


class CreditsConfig(_Base):
    """Credit accounting always runs; resource enforcement is an operator opt-in."""

    enabled: bool = False


class OpenDesignConfig(_Base):
    """Authenticated studio transport; execution still belongs to admission."""

    enabled: bool = False
    #: Operator opt-in: admit studio turns during the daemon's background pause.
    #: Draining, per-attempt pauses and all resource gates still apply.
    admit_while_paused: bool = False
    token_env: str = "FLEET_OPEN_DESIGN_TOKEN"
    repo: str = "cornerstone/fleet"
    home: str = "/var/lib/fleet/open-design"
    template_home: str = "/opt/fleet/open-design-dsh-home"
    runtime: str = "/opt/fleet/open-design-dsh-runtime"
    #: The served model's image-per-prompt limit (vLLM `--limit-mm-per-prompt
    #: image=N`). With N > 0, Fleet's per-pod copy of a studio session replays
    #: only the newest N image blocks, replacing each older one with a named
    #: text placeholder and logging the drops; the studio keeps its own
    #: uncapped conversation. 0 (default) leaves the session untouched (#401).
    max_request_images: int = Field(default=0, ge=0)


class ApplicationsConfig(_Base):
    """Scoped, bounded inference; no code harness or caller-selected tools."""

    enabled: bool = False
    token_env: str = "FLEET_APPLICATION_TOKEN"
    repo: str = "cornerstone/corner"
    model: Literal["Qwen3.8-27B-FP8"] = "Qwen3.8-27B-FP8"
    max_pending: int = Field(default=100, ge=1, le=1000)
    max_attempts: int = Field(default=3, ge=1, le=10)
    wall_s: int = Field(default=120, ge=1, le=300)
    queue_s: int = Field(default=120, ge=1, le=600)
    tools: list[Literal["model.structured_completion"]] = Field(
        default_factory=lambda: ["model.structured_completion"]
    )


class Config(_Base):
    applications: ApplicationsConfig = Field(default_factory=ApplicationsConfig)
    open_design: OpenDesignConfig = Field(default_factory=OpenDesignConfig)
    pg_url: str = "postgresql://fleet@localhost:5432/fleet"
    tick_s: int = 10
    #: Backoff before retrying the same `n` after an infra/harness failure;
    #: `FLEET_RETRY_BACKOFF_S` still overrides when set.
    retry_backoff_s: int = 30
    #: How long after a run parks before the label scan
    #: re-opens a run for the same issue (cornerstone/fleet#235). The scan is
    #: edge-triggered, so without this a finished run leaves an unchanged issue
    #: with no open run at all — 55 open `bug` issues idled on CT 100.
    #: Intentional declines require an explicit human requeue or relabel.
    #: Non-positive switches the re-open off; the unworked count stays visible.
    requeue_after_s: int = 86_400
    ci_wait_timeout_s: int = Field(default=3600, ge=1)
    ci_infra_retries: int = Field(default=3, ge=0)
    ci_webhook_secret_env: str = "FLEET_CI_WEBHOOK_SECRET"
    #: Base for local clone URLs in dev/tests (`<base>/<repo>.git`);
    #: `FLEET_ORIGIN_BASE` still overrides when set.
    origin_base: str | None = None
    #: On SIGTERM `fleetd` stops admitting and lets running attempts finish for
    #: this long before it exits (SIGKILL remains the hard path).
    drain_timeout_s: int = Field(default=600, ge=0)
    #: The zone `automations[].cron` expressions are evaluated in. An IANA
    #: name; anything `zoneinfo` does not know fails the config load, because a
    #: cron that silently fell back to UTC fires seven hours early.
    timezone: str = "America/Denver"
    node: NodeConfig = Field(default_factory=NodeConfig)
    gitea: GiteaConfig = Field(default_factory=GiteaConfig)
    repos: list[RepoConfig] = Field(default_factory=list)
    ci: CIConfig = Field(default_factory=CIConfig)
    stale_prs: StalePRsConfig = Field(default_factory=StalePRsConfig)
    park_churn: ParkChurnConfig = Field(default_factory=ParkChurnConfig)
    credits: CreditsConfig = Field(default_factory=CreditsConfig)
    model_plane: ModelPlaneConfig = Field(default_factory=ModelPlaneConfig)
    scheduling: SchedulingConfig = Field(default_factory=SchedulingConfig)
    models: ModelsConfig = Field(default_factory=ModelsConfig)
    review_routing: ReviewRoutingConfig = Field(default_factory=ReviewRoutingConfig)
    advice: AdviceConfig = Field(default_factory=AdviceConfig)
    harness: HarnessConfig = Field(default_factory=HarnessConfig)
    fences: FencesConfig = Field(default_factory=FencesConfig)
    risk_paths: RiskPathsConfig = Field(default_factory=RiskPathsConfig)
    labels: LabelsConfig = Field(default_factory=LabelsConfig)
    change_classes: dict[str, ChangeClassConfig] = Field(default_factory=dict)
    budgets: BudgetsConfig = Field(default_factory=BudgetsConfig)
    questions: QuestionsConfig = Field(default_factory=QuestionsConfig)
    lease: LeaseConfig = Field(default_factory=LeaseConfig)
    api: ApiConfig = Field(default_factory=ApiConfig)
    sandbox: SandboxConfig = Field(default_factory=SandboxConfig)
    gpu: GpuConfig = Field(default_factory=GpuConfig)
    ntfy: NtfyConfig = Field(default_factory=NtfyConfig)
    meetings: MeetingsConfig = Field(default_factory=MeetingsConfig)

    telemetry: TelemetryConfig = Field(default_factory=TelemetryConfig)
    automations: list[AutomationConfig] = Field(default_factory=list)
    originate: OriginateConfig = Field(default_factory=OriginateConfig)
    escalation: EscalationConfig = Field(default_factory=EscalationConfig)

    @field_validator("timezone")
    @classmethod
    def _known_timezone(cls, v: str) -> str:
        try:
            ZoneInfo(v)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(f"timezone {v!r} is not a zone this host knows: {exc}") from exc
        return v

    @model_validator(mode="after")
    def _automation_names_unique(self) -> Config:
        seen: set[str] = set()
        for a in self.automations:
            if a.name in seen:
                raise ValueError(f"duplicate automation name {a.name!r}: names key fleet.schedules")
            seen.add(a.name)
        return self

    @property
    def tzinfo(self) -> ZoneInfo:
        """`timezone` as a `ZoneInfo` — validated at load, so this cannot raise."""
        return ZoneInfo(self.timezone)

    def automation(self, name: str) -> AutomationConfig | None:
        for a in self.automations:
            if a.name == name:
                return a
        return None

    @field_validator("repos", mode="before")
    @classmethod
    def _accept_bare_repo_strings(cls, value: Any) -> Any:
        """A bare string entry is a `RepoConfig` without a `smoke_cmd`.

        The pre-#15 shape (`repos: [cornerstone/corner]`) must keep loading
        unchanged; the mapping shape is opt-in.
        """
        if isinstance(value, list):
            return [entry if isinstance(entry, dict) else {"name": entry} for entry in value]
        return value

    def risk_paths_for(self, repo: str) -> dict[str, RiskPathClass]:
        """The `adversarial-review` path classes an attempt on `repo` is matched against."""
        return self.risk_paths.for_repo(repo)

    def fences_for(self, repo: str) -> list[str]:
        """The fence list an attempt on `repo` is guarded by (`fences.default` + `fences.by_repo`)."""
        return self.fences.for_repo(repo)

    @property
    def repo_names(self) -> list[str]:
        """`repos:` as plain `owner/repo` names — the shape the loops iterate."""
        return [r.name for r in self.repos]

    def smoke_cmd_for(self, repo: str) -> str | None:
        """The `smoke_cmd` a run on `repo` executes, or `None` for the no-op smoke."""
        for r in self.repos:
            if r.name == repo:
                return r.smoke_cmd
        return None

    def pod_image(self, repo: str, root: Path | None = None) -> str:
        """The image an attempt on `repo` runs in (#90): its declared override,
        else the base image tag.

        The base tag is `sandbox.image` when pinned, else `fleet-pod:<VERSION>`
        from the deployed tree — so the default is whatever `sandbox` already
        resolves, and a repo with no `image` is byte-for-byte unchanged.
        """
        for r in self.repos:
            if r.name == repo and r.image:
                return r.image
        return self.sandbox.image_tag(root=root)

    def required_evidence(self, change_class: str) -> list[str]:
        """What a change class must show. Config wins; `BUILTIN_EVIDENCE` is the floor."""
        cc = self.change_classes.get(change_class)
        if cc is not None:
            return list(cc.evidence)
        return list(BUILTIN_EVIDENCE.get(change_class, ()))

    def owner_for(self, change_class: str) -> str:
        cc = self.change_classes.get(change_class)
        return cc.owner if cc and cc.owner else "agent"


def config_path(path: str | Path | None = None) -> Path:
    """Resolve which config file to read.

    Argument, then `FLEET_CONFIG`, then `./config.yaml`, then — only when that
    does not exist — the deploy location `/opt/fleet/config.yaml`.
    """
    if path is not None:
        return Path(path)
    env = os.environ.get(CONFIG_ENV)
    if env:
        return Path(env)
    local = Path.cwd() / DEFAULT_CONFIG_NAME
    if not local.exists() and DEPLOY_CONFIG_PATH.exists():
        return DEPLOY_CONFIG_PATH
    return local


def load(path: str | Path | None = None) -> Config:
    """Load and validate a config file. `FLEET_PG_URL` overrides `pg_url`."""
    p = config_path(path)
    if not p.exists():
        raise FileNotFoundError(f"fleet config not found: {p} (set {CONFIG_ENV} or pass a path)")
    raw: Any = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"fleet config must be a mapping: {p}")
    cfg = Config.model_validate(raw)
    pg_env = os.environ.get(PG_URL_ENV)
    if pg_env:
        cfg = cfg.model_copy(update={"pg_url": pg_env})
    return cfg


def pg_url(cfg: Config | None = None) -> str:
    """The database URL the CLI and daemon should use, env first."""
    env = os.environ.get(PG_URL_ENV)
    if env:
        return env
    if cfg is not None:
        return cfg.pg_url
    return Config().pg_url


__all__ = [
    "CONFIG_ENV",
    "DEFAULT_RISK_PATHS",
    "PG_URL_ENV",
    "ApiConfig",
    "AutomationConfig",
    "BudgetsConfig",
    "CIConfig",
    "ChangeClassConfig",
    "ClaudeCodeConfig",
    "Config",
    "DayBudget",
    "DshConfig",
    "EgressConfig",
    "EscalationConfig",
    "EscalationRule",
    "FencesConfig",
    "GiteaConfig",
    "HarnessConfig",
    "LabelsConfig",
    "LeaseConfig",
    "ModelPlaneConfig",
    "ModelsConfig",
    "NodeConfig",
    "NtfyConfig",
    "OriginateConfig",
    "PerRunBudget",
    "QuestionsConfig",
    "RepoConfig",
    "RiskPathClass",
    "RiskPathsConfig",
    "GpuConfig",
    "SandboxConfig",
    "TelemetryConfig",
    "config_path",
    "load",
    "pg_url",
]
