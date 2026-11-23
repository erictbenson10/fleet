# Automations — originators, triggers, and the workflows they feed

Status: **design of record for the automation layer, 2026-09-05.** Written to
The operator's list: "the GPUs sitting idle is unacceptable — there is plenty of work
the fleet should be working on." The list, verbatim, with where each item lands:

| The operator's item | Trigger | Built as |
|---|---|---|
| prod release → validation → rollback (nightly) | cron | §5.5 `release` |
| nightly UI test suite run in the actual app by Qwen | cron | §5.4 `uitest` |
| morning recap of work done | cron | §5.3 `recap` |
| CI failures → bug/feature flow | event | §5.1 `ci-failure` |
| standup transcript → minutes → task/bug/feature creation | cron | §5.6 `triage` (transcripts → issues already exists on CT 106; triage is the missing half) |
| grep prod logs/telemetry, create prioritised bugs, auto-correlate | cron | §5.2 `logsweep` |
| code consolidation, no technical debt bloat | cron | §5.7 `consolidate` (fleet#142) |
| agents reject a task that is out of their league | outcome | §4 `REJECT` + escalation |
| **the biggest thing: feature work in corner, bug fixing, finding bugs** | label | `type:feature` trigger on (§6), §5.1/§5.2/§5.4 are the bug *finders* |

Everything is built on one idea, stated in §1. Read §1–§4 before touching any
code; §5 is per-automation; §7 is the work-package split for parallel
implementers.

## 1. One idea: originators create issues, workflows consume them

The loop today is purely reactive: `reconcile.label_diff` opens a run for an
open issue that carries a trigger label. It has no originator. Every item on
the list is either

- an **originator** — something that decides *there is work* and files a Gitea
  issue for it (with the trigger label that routes it), or
- a **workflow** — the declared stage list that consumes such an issue
  (`workflows/*.yaml`, spec §8b), or both.

So an automation = originator (+ schedule) → issue → existing label scan →
workflow → run. Nothing bypasses the ledger, the labels, the fences, the
budgets or the review gate. A cron job that files an issue is visible in Gitea
like any human's, dedups like any issue, and restarts cleanly because the
issue *is* the durable state. This is deliberately not a second scheduler
with its own run type.

Triggers therefore come in four kinds:

| kind | who fires it | how |
|---|---|---|
| `label` | a human or an originator labels an issue | exists today (`labels.trigger`) |
| `cron` | fleetd's clock | `automations[].cron` (§2) |
| `event` | something observed by polling | an originator with `poll_s` instead of `cron` (§2) |
| `mention` | `@fleet` in an issue comment | originator `mention` (§5.8) — opens a run on *that* issue, no new issue |

Webhooks are not used in v1: Gitea (services VLAN) → fleet CT (app VLAN) needs a
pinhole that does not exist, and the loop already polls Gitea every tick. A
webhook receiver can be added behind the same originator interface later.

## 2. Config and data model

### 2.1 `config.yaml`

```yaml
timezone: America/Denver          # cron expressions are evaluated in this zone
automations:
  - name: ci-failure
    originator: ci_failure         # fleet.originators.<module>
    poll_s: 120                    # event-shaped: run every poll_s
    repos: [cornerstone/corner, cornerstone/fleet]
    enabled: true
  - name: logsweep
    originator: logsweep
    cron: "15 */2 * * *"
    repo: cornerstone/corner
    params: { window: 2h, loki_url: http://10.0.1.10:3101 }
  - name: recap
    originator: recap
    cron: "0 7 * * *"
    repo: cornerstone/corner
    workflow: recap
  - name: uitest
    originator: uitest
    cron: "0 1 * * *"
    repo: cornerstone/corner
    workflow: uitest
    params: { target: https://app.staging.example.internal, suite: automations/ui-tests.yaml }
  - name: release
    originator: release
    cron: "30 2 * * *"
    repo: cornerstone/corner
    workflow: release
    params: { mode: validate }     # validate | validate-rollback | train (§5.5)
  - name: triage
    originator: triage
    cron: "*/30 * * * *"
    repo: cornerstone/corner
    workflow: triage
  - name: consolidate
    originator: consolidate
    cron: "0 3 * * 0"
    repo: cornerstone/corner
    workflow: consolidate
escalation:
  rejected: { model: ${models.review}, harness: ${harness.review}, max_per_day: 5 }
```

Rules:

- Exactly one of `cron` / `poll_s` per automation. `cron` uses 5-field
  crontab syntax evaluated with `croniter` in `timezone`.
- `repo` (one) or `repos` (many); an originator that files issues files them
  in that repo.
- `workflow` names the workflow the filed issues route to. The originator
  labels the issue `fleet:<workflow>` and the loop treats
  `fleet:<workflow>` as a trigger label for that workflow **without** it
  being listed in `labels.trigger` — an `automations[]` entry is operator
  config, so it is the authority for its own label, exactly as
  `labels.trigger` is for `bug`. `trigger_labels()` gains this mapping.
  Originators that file *ordinary* work (`ci-failure`, `logsweep`, `triage`)
  set the ordinary labels (`bug`, `type:feature`) and those still need to be
  in `labels.trigger` — config stays the authority.
- `enabled: false` keeps the row on the panel but never fires.
- `params` is passed to the originator verbatim.

### 2.2 Tables

```sql
CREATE TABLE IF NOT EXISTS fleet.schedules (
  name          text PRIMARY KEY,           -- automations[].name
  last_fired_at timestamptz,
  next_fire_at  timestamptz,
  last_status   text,                       -- ok | error | skipped
  last_detail   text,                       -- <= 500 chars
  fired_count   integer NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS fleet.origins (
  originator    text NOT NULL,
  key           text NOT NULL,              -- originator-chosen dedup key
  repo          text NOT NULL,
  issue         integer NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  last_seen_at  timestamptz NOT NULL DEFAULT now(),
  seen_count    integer NOT NULL DEFAULT 1,
  PRIMARY KEY (originator, key)
);
```

`fleet.origins` is the dedup ledger: an originator proposing an already-known
key does not file a second issue; the loop bumps `seen_count`/`last_seen_at`
and, if the originator asked for it, comments "seen again" on the existing
issue (rate-limited to once per `poll`/`cron` firing). The issue body also
carries `<!-- fleet:origin <originator> <key> -->` so the table can be rebuilt
from Gitea and so a human reading the issue sees where it came from.

### 2.3 Events

New `EventKind` values: `ORIGINATE = "originate"` (payload: automation,
proposals, filed, deduped, errors) and `SCHEDULE = "schedule"` (fired /
skipped / error). `attempt_id` is NULL for both — they are fleet-level events
(the column already allows it for `run.start`).

### 2.4 The `Originator` interface (code against this)

```python
# src/fleet/originators/base.py
@dataclass(frozen=True)
class Proposal:
    title: str
    body: str                      # markdown; the loop appends the origin marker
    labels: list[str]              # e.g. ["bug", "ci-failure", "priority:high"]
    key: str                       # dedup key, stable across firings
    repo: str | None = None        # default: the automation's repo
    on_duplicate: str = "bump"     # bump | comment | ignore
    comment: str | None = None     # posted when on_duplicate == "comment"

@dataclass
class OriginateContext:
    automation: AutomationConfig   # name, repo(s), params, workflow
    cfg: Config
    store: Store
    gitea: Gitea
    now: datetime                  # tz-aware, in cfg.timezone
    since: datetime | None         # last_fired_at, None on first run
    log: logging.Logger

class Originator(Protocol):
    name: str
    async def produce(self, ctx: OriginateContext) -> list[Proposal]: ...
```

`fleet.originators.REGISTRY: dict[str, type[Originator]]`; a module registers
itself with `@register("ci_failure")`. `produce` is pure with respect to
Gitea *writes* — it only proposes; the loop files, dedups, labels, records.
That is what makes every originator testable with a `FakeGitea` and no
network. An originator that needs the model (recap, triage) does **not**
call it: it files an issue whose *workflow* has a pod stage. Host-side code
never spends tokens.

### 2.5 The loop

`Reconcile.tick()` gains one step, first: `await self.originate(report)`.
For each enabled automation: if `cron` and `now >= next_fire_at` (or
`next_fire_at` is NULL → compute from `cron`, don't fire on boot unless
`fire_on_start: true`), or if `poll_s` and `now - last_fired_at >= poll_s`:
call `produce`, file proposals, write `fleet.schedules`, emit events. One
automation raising must not stop the others or the tick (same rule as repos).
A firing is bounded by `originate.max_proposals` (default 20) — an originator
that wants to file 200 issues is a bug, and the excess is logged, not filed.

### 2.6 CLI / API

- `fleet automations` — table: name, kind (cron/poll), schedule, next fire,
  last fired, last status, filed total, enabled.
- `fleet automations run <name>` — fire now (writes `by: human` in the event).
- `fleet automations enable|disable <name>` — kv override (`automation:<name>:enabled`), survives restarts, shown on the table.
- API: `GET /api/automations`, `POST /api/automations/{name}/run`, `POST /api/automations/{name}/enabled {"enabled": bool}`.
- `fleet watch` gets a one-line "automations" strip (next fire per name); no new pane.

## 3. Report-shaped workflows

`recap`, `uitest`, `triage` and `release` produce **no code**. Their
deliverable is a comment, labels on other issues, filed issues, or an
operator action. The stage list is declarative, so they are workflows with
different stages:

```yaml
name: recap
trigger: { labels: [fleet:recap] }
change_class: report            # NEW: a workflow may pin its change class
stages:
  - id: triage
    pod: { harness: rules }
  - id: fix                     # keep the id: the loop looks the pod stage up by it
    attempts: 2
    prompt: prompts/recap.md
    deliverable: report         # NEW: success = report posted, not commits
    pod:
      harness: ${harness.ic}
      model: ${models.ic}
      tools: [gitea.comment, gitea.issue.create, gitea.label, ledger.query, loki.query, ask, eject, announce]
  - id: close
    by: author
```

What the loop must do for `deliverable: report`:

- The sentinel's "no changes produced" failure does not apply. Success is the
  evidence `report-posted`: a `tool.call` event for `gitea.comment` on the
  run's own issue (or `gitea.issue.create`) during this attempt.
- `change_class: report` → `change_classes.report: { evidence: [report-posted] }`
  (add to `config.example.yaml`); `verify` is satisfied by it; there is no
  `push`/`ci`/`review`/`merge` stage in the file, so none runs.
- `close` (`by: author`) closes the automation's issue with the outcome comment
  as today. For `triage`, the "issue" is the batch issue the originator filed
  (it lists the issue numbers to triage); the pod labels *those* issues and
  comments on the batch issue.
- New read-only tools for report pods: `ledger.query` (the fleet's own
  runs/attempts/events summary for a window — host-side SQL, fixed set of
  named queries, never raw SQL from the pod), `loki.query` (LogQL against
  `telemetry.loki_url`, capped lines/bytes), `gitea.search` (issues/PRs by
  label/state/since). All host-side in `mcp_tools/`, all allowlisted per
  workflow like every other tool.

## 4. `REJECT`: a pod may say the task is out of its league

Today a pod can `DECLINED:` (the issue is wrong) or `ask`. Neither says "this
is real, I am not the right model for it." Add it as a first-class outcome:

- Final message begins with `**REJECT:** <why>` — the sentinel maps it to
  `Outcome.REJECTED`, `failure_class` NULL (it is not a failure), no
  fingerprint park, no attempt consumed against the pod's *merit* (the ledger
  records it as `rejected`, which is a *good* outcome for a config that
  correctly knew its limits — see FLEET_ALGORITHM merit section).
- The loop then escalates per `escalation.rejected`: if `max_per_day` is not
  exhausted, re-queue attempt `n+1` with `overrides: {model, harness, by:
  "fleet:escalation"}` on the review-tier configuration (Opus via
  claude-code — real money, hence the cap); the issue gets a comment
  `<!-- fleet:reject -->` quoting the reason. Otherwise park with
  `needs-human` and the reason. An escalated attempt that *also* rejects
  parks (no infinite ladder).
- `prompts/fix.md` and `prompts/feature.md` gain the rule: *"If the task is
  real but beyond what you can do well — a design decision, a large refactor,
  a domain you cannot verify — reject with `**REJECT:** <why>` and say what
  tier or human it needs. Rejecting correctly is a good outcome; a wrong merge
  is not."*
- `fleet status` / TUI count rejections separately from parks; `fleet merit`
  shows reject rate per configuration.

## 5. The automations

Each is one work package (§7). Each ships: originator module + tests,
workflow YAML (when there is a pod), prompt, `config.example.yaml` entry,
RUNBOOK section, FLEET_ALGORITHM section (thresholds, formulas, defaults).

### 5.1 `ci-failure` (event, every 2 min)

Originator polls `GET /repos/{repo}/actions/runs?status=failure` (and
`workflow_job` events if the API exposes them) for runs on `master` newer
than `since`. For each failed job: fetch the log tail (last 200 lines),
fingerprint = sha1(workflow, job, normalised first error line — digits, hex
ids, timestamps, paths under /tmp replaced), propose:

- title `CI: <workflow>/<job> failed on master — <first error line, 80 chars>`
- labels `bug, ci-failure, priority:high` (+ `area:ci`)
- body: run URL, commit, author, the error excerpt in a code block, "first
  seen / last seen / count".
- `key = fingerprint`, `on_duplicate: comment` with "failed again: <run url>".

A failure on a PR branch is *not* filed (the PR's author sees it); only the
default branch. Corner's existing `rollback-and-notify` job keeps posting to
corner#49 — this replaces nothing, it makes the failure a tracked, fixable
bug that the `bugfix` workflow picks up on the next tick. Threshold: an issue
auto-closes? No — humans/agents close it via the fix; the originator only
bumps.

### 5.2 `logsweep` (cron, every 2 h)

Deterministic, host-side, no model:

1. Query Loki (`params.loki_url`; app VLAN → 41 needs the same socat relay
   pattern as Gitea — `deploy/fleet-loki-relay.service` for hypervisor host
   `10.0.1.10:3101 → 10.0.2.12:3100`, installed by the operator; until then the
   originator logs `unreachable` and files nothing) for the window:
   `{host="corn3r-ingest", unit=~"corner-client.service|corner-mcp.service|dagster.*"} |~ "(?i)error|traceback|exception|status=5\\d\\d"`, capped at 5000 lines.
2. Normalise each line (strip timestamps, request ids, uuids, numbers >3
   digits, user ids, apns), cluster by normalised text; for tracebacks the
   cluster key is the last frame + exception type.
3. Priority: `critical` if any 5xx on a non-health route or a traceback
   with ≥ 10 occurrences; `high` if a traceback or ≥ 5 occurrences; else
   `medium`. Rate-only lines below 3 occurrences are ignored (noise floor).
4. **Correlate**: a cluster whose key matches an open issue's origin marker →
   bump/comment ("+N in the last 2h"); a cluster that shares a stack frame
   (file:function) with another open `source:telemetry` issue gets a
   "related: #N" line in its body; a cluster that first appeared within 2 h
   of a prod deploy (Gitea deploy job success time) names the deploy sha.
5. Propose with labels `bug, source:telemetry, priority:<p>` (+ `area:*` by
   unit → client/mcp/pipeline). Body: representative raw lines (≤ 5,
   secrets/tokens masked), count, first/last seen, route/user_id
   distribution, the LogQL to reproduce.

Cap: 10 proposals per firing, highest count first. Every threshold above is a
`params` key with the default written into FLEET_ALGORITHM.

### 5.3 `recap` (cron, 07:00 America/Denver)

Originator gathers facts host-side into the issue body (so the pod's job is
prose, not data): runs opened/done/merged/parked/declined/rejected in the
last 24 h with links; PRs merged in corner+fleet (title, author); issues
opened by originators (`ci-failure`, `logsweep`, `uitest`) and by humans;
questions waiting on the operator with TTL; budget spend (tokens by tier, review $);
prod health from Loki (5xx count, error count, top route); GPU utilisation
summary if `fleet gpu` data exists. Files `fleet:recap` issue "Fleet recap
<date>" on `cornerstone/fleet` (`params.repo` may point elsewhere).

Workflow `recap.yaml` (§3): the pod writes a ≤ 25-line brief: what shipped,
what is stuck and why, what needs the operator (questions, held PRs, merges), what
the fleet found (new bugs), one line of numbers. Posts it as a comment on the
recap issue and on the rolling pinned issue "Daily recaps" (`params.rollup_issue`),
then the loop closes the day's issue. `notify.alert(title="fleet recap")` with
the first 10 lines → ntfy `topic_alerts` (ntfy `enabled: true` on the CT).

### 5.4 `uitest` (cron, 01:00)

A checked-in suite `automations/ui-tests.yaml` in this repo:

```yaml
- id: login
  steps: ["open {target}", "sign in with the test user", "expect the map to render and the user menu to show the username"]
- id: search-parcel
  steps: ["type '1234 N Nevada' in the search box", "pick the first result", "expect the parcel card to open with an owner and an APN"]
- id: chat-basic
  steps: ["open chat", "ask 'who owns 1234 N Nevada'", "expect a grounded answer with a citation chip within 60s"]
# … ~15 scenarios covering: map, search, parcel card, chat, campaigns list, reports (open a generated report), mail inbox, settings, theme toggle, listings map chips
```

The originator files one `fleet:uitest` issue "UI test run <date> against
<target>" whose body embeds the suite. Workflow `uitest.yaml`: a pod
(Qwen, `harness: ${harness.ic}`, sandbox image with Chromium — #114 put it
there; tools add `browser.open/click/type/expect/screenshot` — a thin
Playwright driver in `mcp_tools/browser_ops.py`, host-side, one persistent
context per attempt, screenshots saved as attempt artifacts and uploaded as
Gitea attachments) walks every scenario. For each failure it files an issue
via `gitea.issue.create` with labels `bug, ui, source:uitest, priority:high`
and the screenshot attached (the `ui` change class requires screenshot
evidence, which is why the tool exists), dedup key `uitest:<scenario id>`
(the originator seeds the key; the pod supplies the body). It then comments
the pass/fail table on the run issue → `report-posted` → close.

Auth: the suite signs in as a dedicated Authentik user; credentials come
from the CT `.env` (`UITEST_USERNAME`, `UITEST_PASSWORD`) and are injected
**only** into `uitest` pods (policy env allowlist per workflow — the same
mechanism that keeps `GITEA_TOKEN` out of pods). The operator creates the user; until
the env is set the run parks with `needs-human: set UITEST_* in /opt/fleet/.env`.
Target defaults to staging; `params.target` may be prod for a read-only
subset (`read_only: true` scenarios only — no campaign sends, no mail).

### 5.5 `release` (cron, 02:30)

Corner already deploys every merge (staging gate → prod). What is missing is
a **nightly validation of prod with a rollback that fires without a human**.
Three modes, `params.mode`:

- `validate` (default, ships first): host-side stage actions, no pod. Stages:
  `validate.http` (client `/health`, MCP `/health`, one authenticated MCP
  tool call with a client_credentials token exactly as `scripts/deploy-test.sh`
  does), `validate.ui` (queue a `uitest` run against prod's read-only subset
  and wait for its report), `validate.telemetry` (Loki: 5xx on prod in the
  last 30 min = 0). Result → comment on the release issue, `fleet:release`
  issue closes; failure → issue stays open with `priority:critical` and ntfy.
- `validate-rollback`: as above, and on failure trigger corner's rollback via
  Gitea Actions `POST /repos/cornerstone/corner/actions/workflows/rollback.yml/dispatches`
  with `{ref: master, inputs: {sha: <.last-good-sha>}}` — this reuses the
  deploy key CI already holds, so the fleet CT needs no SSH to prod. Corner
  needs `.gitea/workflows/rollback.yml` with `workflow_dispatch` (the WP adds
  it: it calls `scripts/rollback.sh <sha>` on prod via the existing deploy
  transport, then posts to corner#49 and ntfy). Re-validate after rollback;
  if still red, escalate to a human (`needs-human`, ntfy).
- `train` (recorded, not built now): batch the day's merges — prod deploys
  once nightly from the release run instead of per merge (13 deploys/day
  caused the 2026-09-04 disk outage). Needs a corner CI change (deploy-prod
  only on `[release]` or dispatch). Design it in the PR's RUNBOOK section;
  do not implement.

Stage actions are registered like `SMOKE_RUNNERS` (`reconcile.staging_smoke`)
— a `run: <name>` stage resolves through `ACTIONS` registry
(`src/fleet/actions/*.py`), each `async (reconcile, run, attempt, params) -> (ok, detail)`,
each writing an `evidence` event. Anything that touches prod is `P4` in the
governance table: `release.rollback` requires `params.mode` to say so in
config (the operator armed it), and every firing posts to ntfy.

### 5.6 `triage` (cron, every 30 min)

The transcript → issues half already runs on CT 106 (`meeting-tasks`,
label `meeting`, 50 open). Those issues, and every human-filed issue, sit
unlabelled and therefore never run. Originator: open issues in `repo` that
carry **no** `priority:*` **and** no trigger label **and** none of
`labels.skip`, created or updated since `since` (first run: all, capped at
`max_batch: 15` oldest first), batched into one `fleet:triage` issue "Triage
batch <date> (N issues)" listing them.

Workflow `triage.yaml` (§3): the pod reads each listed issue (`gitea.search`
/ existing `gitea.*` read), decides: `bug` | `type:feature` | `question` |
`needs-human`, plus `priority:*` (critical/high/medium/low — rubric in
`prompts/triage.md`: user-facing breakage → high+, customer-mentioned → +1,
data corruption → critical), `area:*` from the path/feature named, and
`ui` when the deliverable is visual. It applies labels with `gitea.label`,
comments a one-line rationale on each issue (`<!-- fleet:triage -->`), and
posts the table on the batch issue → close. Confidence below the rubric's
bar → `needs-human` only. The labelled issues then enter `bugfix`/`feature`
on the next tick. This is what turns a standup into fleet work by lunch.

### 5.7 `consolidate` (cron, weekly Sunday 03:00) — fleet#142

Originator: fresh shallow clone of `repo` (host-side, in `node.workdir`),
run the AST duplicate detector (`fleet.originators.consolidate.detect`:
`ast.NodeTransformer` mapping Name/arg→`V`, Constant→`C`, Attribute.attr→`A`;
md5 of `ast.dump` per function body with ≥ 4 statements; group across files;
for TypeScript use a token-normalised sliding hash over function bodies
≥ 12 lines) on `ingest/`, `mcp/`, `client/src/` — production code only, never
tests. Rank groups by (files × lines); propose the top 5 as
`type:consolidation` issues (key = sorted symbol set hash) with the exact
duplicate pairs, line counts, and callers. Also file one issue per **helper
that exists but is not in the module table** of CLAUDE.md (prevention
outranks cleanup).

Workflow `consolidate.yaml`: like `feature` with `prompts/consolidate.md`
(inverts fix.md: *remove* code, update callers, do not touch tests) and
`change_class: consolidation` → `evidence: [tests-green-unmodified, build-log]`.
New verify gate `tests-green-unmodified`: the diff touches no path under a
`tests/` or `__tests__/` directory and the suite is green — the safety
property that stops a pod editing the test to match the refactor. Merges
through the normal review gate; `low_risk` applies (it is behaviour-preserving
and mechanically verified — the merit track cheap models can earn).

### 5.8 `mention` (poll, every 60 s)

Comments containing `@fleet` (bot login is `claude-bot`; also match
`@claude-bot`) on open issues/PRs in `repos`, newer than `since`, not by the
bot: open a run on that issue with the comment text as an extra
`CONTEXT.md` section "Operator instruction" (`queue_run(..., by="mention:<user>")`),
workflow from the issue's labels or `bugfix` by default; on a PR, the run
is on the PR's linked issue. If a run is already open, deliver the comment
to the pod as a `message` event (`fleet say` path). Reply on the comment
with `<!-- fleet:ack -->` + run id. This is the "mention" trigger on the operator's
list; it needs no new issue.

## 6. Enabling feature work in corner (config, not code)

`workflows/feature.yaml` shipped dark (#100). Enabling it is an operator
edit of `/opt/fleet/config.yaml` on CT 100: `labels.trigger: [bug, type:feature]`
(+ `ntfy.enabled: true`). 66 open `type:feature` issues become fleet work on
the next tick. The rest of the corner backlog reaches the fleet through
§5.6 triage. Parked corner runs whose parks were caused by the OOM cycle
(fleet#152) are re-queued after that fix deploys.

## 7. Work packages (parallel Opus implementers)

| WP | scope | files | depends on |
|---|---|---|---|
| A | fleet#152 OOM leak + drain spin | daemon/sentinel/reconcile | — (in flight) |
| B1 | core: §2 config+tables+loop+events, `originators/base.py`, registry, cron/poll firing, dedup via `fleet.origins`, `fleet automations` CLI/API, §3 report-shaped workflows (`deliverable`, `change_class` on workflow, `report-posted` evidence), tools `ledger.query`/`gitea.search`, `ACTIONS` registry for `run:` stages | config.py, store.py, schema.sql, reconcile.py, workflow.py, model.py, cli/, api.py, mcp_tools/ | — ; **push the interface first** (base.py, config model, schema) as commit 1 on `feat/automations-core` so C-packages can branch from it |
| B2 | §4 REJECT + escalation, §5.8 mention, prompt rule in fix.md/feature.md, TUI/merit counts | sentinel.py, failure.py, reconcile.py (escalation only), prompts/, cli/ | B1 interface (mention is an originator) |
| C1 | §5.1 ci-failure | originators/ci_failure.py, gitea.py (actions API), tests | B1 interface |
| C2 | §5.2 logsweep + `loki.query` tool + relay unit | originators/logsweep.py, mcp_tools/loki_ops.py, deploy/ | B1 interface |
| C3 | §5.3 recap | originators/recap.py, workflows/recap.yaml, prompts/recap.md | B1 |
| C4 | §5.4 uitest + browser tools + suite | originators/uitest.py, mcp_tools/browser_ops.py, automations/ui-tests.yaml, workflows/uitest.yaml, prompts/uitest.md, sandbox env allowlist | B1 |
| C5 | §5.5 release (validate + validate-rollback) + corner `rollback.yml` | actions/release.py, originators/release.py, workflows/release.yaml, corner/.gitea/workflows/rollback.yml | B1 |
| C6 | §5.6 triage | originators/triage.py, workflows/triage.yaml, prompts/triage.md | B1 |
| C7 | §5.7 consolidate | originators/consolidate.py, workflows/consolidate.yaml, prompts/consolidate.md, verify gate | B1 |

Merge order: A → B1 → (B2, C1–C7 in any order, each rebased on master). C
packages that land before B1 would not load; they must not be merged first.
Every PR: failing-first tests, ruff clean, RUNBOOK + FLEET_ALGORITHM
sections, `config.example.yaml` entry, no drive-by refactors, and an honest
"not verified" list. Nobody restarts fleetd on the CT; deploy = merge to
master.

## 8. Not built now (recorded so it is not re-derived)

- Webhook receiver for Gitea events (needs a services VLAN → 42 pinhole; polling suffices).
- `release.mode: train` (nightly release train) — corner CI change, §5.5.
- A visual automation editor; `automations:` in YAML is the editor.
- Cross-repo consolidation (ingest ↔ mcp fork in corner#1530 needs a shared-package decision first).
