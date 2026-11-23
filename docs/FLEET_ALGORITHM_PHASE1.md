# Historical Fleet algorithm snapshot

This document preserves the pre-crew account for debugging older runs. Its
line references and operational claims are historical. Use
[Fleet algorithm](FLEET_ALGORITHM.md) for the current implementation.

# Fleet algorithm (as-built)

For accepted terminology and planned extensions, see
[Crews and workflow graphs](design/2026-09-09-crews-workflow-graphs.md).
Its dated inspection records CI continuation and coordination gaps against
deployed `fb97ae3`; its requirements are not claims of implemented behavior.

What the code does, not the design intent (`docs/IMPLEMENTATION.md`). Every
rule cites `path:line`. `docs/DECISIONS.md` (134 lines) is the project's own
running list of implementer calls not covered by the spec — cited, not
reproduced. §11 lists confirmed spec/code mismatches found by diffing both.

## 1. One tick

`Reconcile.tick()` (`reconcile.py:280-293`) runs, in order: `label_diff` →
`expire_leases` → `admit_queued` → `expire_questions` → `poll_ci` → `review`
→ `check_budgets`, then stamps a `tick` KV row. Every step is idempotent and
touches only Postgres; a tick that dies mid-way changes nothing a later tick
can't re-derive (`reconcile.py:1-11`). Attempts run as `asyncio.Task`s; if
the daemon is killed, an in-flight attempt just stops being leased and the
next `fleetd`'s `expire_leases` re-queues it at the **same** attempt number
on the same branch — restart costs wall time, never an attempt (`lease.py:87
-107`). `run_forever` sleeps `max(0, tick_s - elapsed)` between ticks;
`tick_s` default `10` (`config.py:146`, absent from `config.example.yaml`,
§11).

## 2. Trigger + triage

**Trigger.** Per `cfg.repos`, `label_diff` fetches open issues carrying any
trigger label = each loaded workflow's `trigger.labels` mapped to its name,
plus `cfg.labels.trigger` (default `["bug"]`) → `"bugfix"` fallback
(`reconcile.py:320-368`).

**Label-diff rule.** `labels_now = human_labels(issue.labels)`
(`reconcile.py:75-81`) strips fleet's own labels first:
`FLEET_LABELS = {"review:advisory","review:held"}`,
`FLEET_LABEL_PREFIXES = ("fleet:","review:")` (`reconcile.py:65-72`) — else
parking a run would re-label the issue and the loop would re-trigger itself
forever (`DECISIONS.md:89-91`). If a stored route exists and
`sorted(route.labels_seen) == labels_now`, skip (`reconcile.py:343-346`).
`decided_by`: `"triage:rules"` first time, `"human:relabel"` on any later
diff.

**Route derivation** (`triage()`, `reconcile.py:160-202`):

| Step | Rule |
|---|---|
| `risk` | `labels ∩ cfg.labels.risk` |
| `human_risk` | `risk ∩ HUMAN_ONLY_RISK` — **hardcoded** `("migration","security","money","pii")` (`reconcile.py:62`), not config |
| `change_class` | `human_risk` → `human-only`; else `"ui" in risk` → `ui`; else `risk` → `risky-diff`; else → `code-shaped` |
| `owner` | `cfg.owner_for(change_class)` (`change_classes.<cc>.owner`, default `agent`); forced to `human` for `ui`/`human-only` (`reconcile.py:189-190`) |
| `required_evidence` | `cfg.required_evidence(change_class)` (default `[]`) |

Defaults (`config.example.yaml:24-28`): `code-shaped` → `[tests-red-green,
build-log]`; `risky-diff` → `[tests-red-green, build-log,
review-rationale]`; `ui` → `[screenshot]`, owner human; `human-only` → owner
human (its `risk:` list is unused — the real gate is the hardcoded tuple
above). A run opens only when `owner == agent`, no skip label, no existing
open run (`reconcile.py:370-394`); a human-owned route is a decision, not a
queue entry.

## 3. Admission (`admit.py`)

Rule (`admit.py:5-7`): **withhold on uncertainty** — a "no" and a check that
couldn't run both yield `ok=False`; the whole sequence is wrapped in
`try/except`, only reaching the end grants (`admit.py:104,165`).

| # | Check | Threshold / default |
|---|---|---|
| 1 | `kv.paused` | daemon pause flag |
| 2 | run exists | — |
| 3 | `route.owner == agent` | — |
| 4 | no skip label | `labels.skip` default `[]` (example: `[ui, status:icebox, blocked, needs-human, wontfix]`) |
| 5 | no other open run for issue | — |
| 6 | no open agent PR unless continuing | wired: `_lookups(run)` supplies `open_pr` as `get_pr_for_branch(run's branch)` (`reconcile.py:854-871`) |
| 7 | model probe | cached if `age < probe_interval_s` (`120`, `config.py:54`); a probe that cannot run is *recorded* as a failed probe, one per interval (#359) |
| 8 | disk | `used > node.disk_max` (`0.8`) on `node.workdir` (`/var/lib/fleet/work`) |
| 9 | KV pool | `reserved + reserve > pool_for(model)`; `0` = unlimited |
| 10 | daily budget | `spent >= day_tokens(tier)`; `ic`=`40,000,000`, `review`=`6,000,000`; `0`=no ceiling |

`reserve = ctx_reserve.get(stage, ctx_reserve["fix"])`, default
`{triage:131072, fix:262144, review:262144}` (`config.py:49`). **Subagent
headroom** is applied in the *loop*, not `admit.py` (`DECISIONS.md:75-78`):
`reservation(stage) = reserve_for(stage) * (1 + subagent_headroom)`,
`seats() = 1 + subagent_headroom`. Default `subagent_headroom = 4`
(`config.py:53`) → `fix` reservation `1,310,720` KV tokens, `seats()=5`
(a real dsh run fanned out 7 subagents at once). `Reconcile._seats_available`
(`reconcile.py:519-532`) pre-checks `(leased+1)*seats() > max_seqs`
(default `256`) and the KV pool before `admit()` runs at all.

## 4. Lease + deployment pin (`lease.py`)

TTL default `90s`; heartbeat every `max(1, ttl/3)` = `30s`
(`lease.py:25,40-43`). Acquire conflict → `BranchConflict` (partial unique
index on `attempts.branch` for `{running, needs_answer, verifying}`) →
`LeaseConflict` (`lease.py:45-76`; `model.py:44-46`). Expiry
(`expire_stale`, `lease.py:87-107`): terminal attempt → clear, no requeue;
else clear + `QUEUED` with reason `"...re-queued at attempt {n}"` — **`n`
unchanged**.

`select_model` (`reconcile.py:466-483`): a retry with a pinned
`model_name` keeps that deployment if it still probes ok (moving loses a
warm KV prefix for nothing); else `_pick_deployment(group)`
(`reconcile.py:485-497`) filters `fleet.models` to `name == group or
name.startswith(f"{group}@")`, sorts by `(reserved, name)` ascending,
returns the first that probes. `models.ic` default `Qwen3.8-27B-FP8`,
`models.review` default `claude-opus-5`.

## 5. State machine as coded

States (`model.py:20-46`): `QUEUED, ADMITTED, RUNNING, NEEDS_ANSWER,
VERIFYING, PUSHED, CI_WAIT, REVIEW, MERGED, DONE, PARKED, DECLINED,
ESCALATED`. `TERMINAL = {DONE, PARKED, DECLINED, ESCALATED}`.
`ACTIVE_BRANCH = {RUNNING, NEEDS_ANSWER, VERIFYING}`. `EventKind` (16):
`run.start/end, attempt.start/end, tool.call, evidence, question, answer,
verdict, push, ci, merge, budget, lease, route, policy, failure`.

| From | Trigger | To | `n` effect | Event | Cite |
|---|---|---|---|---|---|
| — | agent route, no skip, no open run | `QUEUED` n=1 | new | — | `reconcile.py:370-394` |
| `QUEUED` | `admit()` ok | `ADMITTED` | same | — | `:445` |
| `ADMITTED` | `lease.acquire` | `RUNNING` | same | — | `:447-449` |
| any active | lease TTL expiry | `QUEUED` | **same** | — | `lease.py:97-104` |
| post-fix | 2nd identical fingerprint | `PARKED` | consumed | `failure` | `:1260-1268,629-634` |
| post-fix | `outcome=DECLINED` | `DECLINED` | — | — | `:636-641` |
| post-fix | `result.interrupted` (drain/shutdown/pause/SIGTERM) | `QUEUED` | **same**, no cap, no fingerprint | `failure` | `reconcile.py:post_harness` |
| post-fix | `failure_class∈{infra,harness}` | `QUEUED` | **same**, backoff 30s | `failure` | `:644-654` |
| post-fix | `failure_class∈{model,task}` | `PARKED`(+`n+1`) | via `_consume_attempt` | `failure` | `:656-659,1177-1203` |
| post-fix | `outcome∈{DONE,PARTIAL}` | `VERIFYING` | same | — | `:661-663` |
| `VERIFYING` | gates ok / fail | →push / `PARKED`(+`n+1`) | — | — | `:715-724,722` |
| push | PR opened | `PUSHED` | same | `push` | `:745-748` |
| push | exception | `QUEUED` | same, `INFRA`, backoff | — | `:736-744` |
| `PUSHED` | enter CI | `CI_WAIT` | same | — | `:751-755` |
| `CI_WAIT` | success / fail | →review / `PARKED`(+`n+1`) | — | `ci` | `:894-897` |
| — | enter review | `REVIEW` | same | — | `:757-761` |
| `REVIEW` | `approved`+independent | →merge | same | `verdict` | `:1056-1058` |
| `REVIEW` | `held`, `holds<=max_holds`(2) | `n+1 QUEUED` | consumed | `verdict` | `:1059-1080` |
| `REVIEW` | `held`, `holds>max_holds` | `PARKED` `review:held` | consumed | `verdict` | `:1075-1080` |
| `REVIEW` | `advisory` | `PARKED` `review:advisory` | consumed | `verdict` | `:1061-1063` |
| merge | unmet req / Gitea refuses | `PARKED` `review:advisory` | consumed | — | `:766-774` |
| merge | squash-merged | `MERGED` | same | — | `:775-777` |
| smoke | fails | `PARKED` `review:held` | consumed | `evidence` | `:786-793` |
| smoke | ok (v1: always) | →close | same | `evidence` | `:790-791` |
| close | comment+close | `DONE` | same | — | `:795-815` |
| any | `eject` | `DECLINED` | — | `tool.call` | `:1270-1297` |
| `NEEDS_ANSWER` | question TTL | `DECLINED`/`PARKED` | — | — | `:544-566` |

`_consume_attempt` (`:1177-1203`): `ceiling = stage.attempts or
budgets.per_run.attempts` (default `3`); at ceiling → park; else park this
attempt (`superseded by attempt n+1`) and create `n+1` on the **same
branch**, reopening the run in the same transaction.

**Failure classification** (`failure.py:129-174`, order fixed): (1)
`exit_code<0` or `∈{143,137}` → `infra`; (2) exception → HTTP≥500 or
connection/timeout/DNS/OSError family or infra-pattern match → `infra`;
HTTP 400-499 or model-pattern match (context-length, bad-request, ...) →
`model`; **unrecognized exception → `harness`**, never `task`
(`failure.py:123-125`); (3) nonzero exit → `harness`; (4) `tokens<=0` **and
nothing was produced** (`not (produced_output or produced_commits)`) and
`duration_s > 20` (`ZERO_TOKEN_STALL_S`) → `harness`; (5) declined → none;
(6) no commits → `task`; (7) else none. `NON_CONSUMING = {infra, harness}`.

Rule (4)'s second half is load-bearing: token accounting is optional
telemetry (dsh ships no usage envelope, so `read_tokens` returns zero for a
session that ran perfectly), and without it every finished dsh turn read as a
crashed runner. `produced_output` is computed in `_finish`
(`sentinel.py:1093`) as *final message ∨ commits ∨ pushed ∨ PR opened ∨
evidence*, the last three read from the **ledger** (`_work_seen`,
`sentinel.py:1404`) because a real pod does them through `fleet-mcp` in
another process. `_count_commits` (`sentinel.py:1353`) counts from
`Workspace.start_sha` — the head the attempt began on — not from
`origin/<branch>`, which `git push` moves.

**Options in prose → declined** (`looks_like_options_in_prose`, checked in
`_finish` before `classify`): a turn with **no commits, no push, no PR and no
question event** whose final message is an options list — two or more items
naming themselves options, or an `Options:`/`## Options` header followed by two
or more items (as a list, or numbered inline in one paragraph) — is recorded
`declined` with reason `asked in prose — see issue comment`, and the prose is
posted on the issue under the run marker. It is never retried: 13 of 14 parked
attempts on 2026-09-04 were a model listing its options instead of calling
`ask`, and a re-run produces the same paragraph (cornerstone/fleet#76). The
Gitea comment is best-effort; the verdict does not depend on it.

**Reasoning only → `model`** (`_did_anything_but_think`, in `_finish`): a
`task` verdict is re-read as `model` when the turn produced no commits, called
no tool, and left nothing but its own thinking — `strip_reasoning` removes
`<think>…</think>` blocks (terminated or not) and dsh's `dsh: reasoning:` lines,
and what remains is empty. `reason` is the short, stable
`model produced reasoning only, no result`. On 2026-09-04, 24 of 28 parked
attempts were this shape recorded as `task` with the tail of a think stream as
the verdict, which blamed the task for an attempt that never reached it.

**Failure reason** (`failure_reason`, `sentinel.py:258`) is a classifier
verdict (`dsh rc=1`) for `infra`/`harness` and, for `task`/`model`, the verdict
followed by the **head** of the model's message (`REASON_HEAD_CHARS`, 200,
after `strip_reasoning`) — never its tail, which is whatever the model happened
to be thinking when the stream ended. The split is by who pays for the retry: a non-consuming class
retries the same `n`, and `reason` is what the fingerprint guard hashes, so
prose there means every sighting of one bug is a new fingerprint and the
guard never fires. The prose is kept on `SentinelResult.summary` and in the
failure event's `final_message`. A `dsh rc=1` whose pod output died on the
model-plane transport names that cause (`DSH_RC1_TRANSPORT_REASON`) instead of
the boot/effort verdict, so a stopped deployment does not read as a
`harness.effort`/adapter misconfiguration (#359).

**Never an empty reason** (`stage_reason`): the workspace / dsh-home / sandbox
stages and any exception that carried no message record
`<stage> <class> rc=<n>` — "workspace infra: RuntimeError" — with whatever text
was captured after it, and the stage `failure` events carry that `reason` in
their payload. An empty reason is an unreadable panel row *and* a fingerprint
shared with every other empty failure: one storm of 278 text-less failures
hashed to a single fingerprint. Workspace-stage failures are `infra` by
construction — the workspace is ground the sentinel lays, not work the attempt
did.

**Same-`n` retry cap** (`post_harness`, `reconcile.py:905`): each
re-admission of one attempt writes a `retry` event; at
`max_same_n_retries` (default 3, `FLEET_MAX_SAME_N_RETRIES`) the run is
parked with `<class> retries exhausted` instead. A class that never consumes
an attempt is an unbounded loop the moment it is handed out by mistake.

**Fingerprint** (`failure.py:164-182`): strip ANSI, replace tmp paths with
`<tmp>`, collapse whitespace, lowercase, 7+ hex chars→`<hex>`, **every**
digit run→`<n>` (so `30s`/`31s` alike) → first 200 chars →
`sha1(f"{class}\n{norm}")[:16]`. `_seen_fingerprint_before` counts prior
`failure` events on the *run* with the same fingerprint; a 2nd occurrence
forces `_park` — but **only for `model`/`task`**, the classes that consume an
attempt. `infra`/`harness` are bounded by `max_same_n_retries` alone: parking
them on a repeat punished the attempt for a directory race or a dsh that would
not boot, and once did so 100 times in one storm.

**Interruption is not a failure class, it is a flag** (`sentinel.py`
`_interrupt_reason` / `_interrupted`, `SentinelResult.interrupted`). A pod
*fleet* stopped — a drain, a `systemctl restart`, `policy.paused`, or a
harness the control group's SIGTERM killed (`rc∈{-15,143}`; `-9`/137 stays a
real `infra` failure) — reports `outcome=interrupted`, class `infra`, reason
`interrupted: …`, **no fingerprint**, and is re-queued at the same `n` without
counting against `max_same_n_retries`. The drain flag alone never converts a
pod that genuinely landed: `_finish` applies it only to endings that were about
to be written down as a failure. Without this, `Stopping fleetd` on CT 100
scored ten running pods as `task: no changes produced` / `model: reasoning
only` in two seconds, 150k–1.16M tokens each, and parked several of them on the
one fingerprint they all shared.

## 6. Workflow engine

`advance(after=...)` (`reconcile.py:685-713`) walks `wf.stages_after(after)`,
dispatching stage id `X` to `_stage_X`; unhandled ids are skipped, never
fatal. A handler returning falsy stops the walk for this tick (stage
"waits" — `ci`/`review` always return `False`); truthy continues in the
same call. `prompt_version(path) = "{stem}@{sha1(content)[:8]}"`, `"none"`
if absent.

`workflows/bugfix.yaml` (`trigger.labels: [bug]`):

| Stage | Key fields |
|---|---|
| `triage` | `pod.harness: rules` — label rules, no model call |
| `fix` | `attempts:3`, `prompt: prompts/fix.md`, `pod:{harness:${harness.ic}, model:${models.ic}}`, 17-tool allowlist |
| `verify` | `gates:[tests-red-green]` |
| `push` | — |
| `ci` | `wait: combined_status` |
| `review` | `independent_of: fix`, `max_holds:2`, `verdicts:{approved:merge, held:fix, advisory:park}`, read-only pod |
| `merge` | `requires:[approved, ci_green, no_overlap, evidence_complete]` |
| `smoke` | `run: staging_smoke` |
| `close` | `by: author` |

### 6a. The `extract` kind (#222, 2026-09-09)

`WorkflowSpec.executor` selects the engine: `code` (an agent pod on a checkout,
working toward a PR), `meeting` (the native service loop), `extract` (a
`runner` pod producing an artifact). `Reconcile` loads `code` and `extract`;
`meeting` is filtered out and never reaches a pod.

**Trigger.** `trigger: {submit: true}` means no label ever starts the workflow.
`trigger_labels()` skips it (and warns if it also declares labels), so
`labels.trigger` — the authority on what a *label* may start — has nothing to
say about it. Runs come from `POST /api/runs` with `{workflow, subject}` or
`{workflow, subjects: [...]}` (one run each, sharing a `batch_id`), or from
`fleet run --workflow <w> --subject <ref>`.

**Subject.** `fleet.runs.subject jsonb` + `fleet.runs.batch_id text`, and
`issue` is nullable. `run_ref(issue, subject)` is what every surface prints:
`#1420`, or `document:sha256:abcd1234…`. The partial unique index
`runs_open_per_issue` still holds one open run per issue; NULLs are distinct in
Postgres, which is what lets a 200-document batch exist. There is deliberately
**no** "one open run per subject": re-extracting a document is legitimate work.

**Admission.** The four Gitea-shaped checks (route owner, skip labels, another
open run, an open PR) are skipped for a run with no issue — a client posting it
*is* that decision. Probe, disk, KV, seats and budgets apply unchanged.

**Reservation.** `ctx_reserve.extract` (default 16384) is per **concurrent page
call**, not per document: an extract entrypoint's unit of model work is a page
or page region (2–10k tokens), because a 248-page plan set fits in no window
(the operator, corner #1702). The lease reserves `ctx_reserve.extract × (1 +
subagent_headroom)` — the same formula as a fix pod's subagents — and the
entrypoint is told both numbers as `FLEET_PAGE_CONCURRENCY` and
`FLEET_PAGE_CTX`. Fan-out *inside* a stage (fleet leasing each page as
its own unit) is not implemented; the entrypoint loops its own pages.

**The `runner` harness** (`harness/runner.py`). Executes each stage with a
`pod.entry`, in declared order, in one attempt against one lease and one
checkout:

    <harness.runner.bin or harness.runner.python> -m <entry> --subject <ref> --out <artifact dir>

cwd is the workspace, so `-m` resolves out of the checked-out repo and nothing
is installed on the node. `box.wrap` puts it in the pod when `sandbox.mode:
docker`. stdout and stderr are merged into `<artifact>/runner.log`, which
becomes the attempt's `session_log`. Environment: `MODEL_ENDPOINT`,
`MODEL_NAME` (the *served* name), `EFFORT` (the stage's, else
`harness.effort`), `FLEET_RUN_ID`, `FLEET_STAGE`, plus `FLEET_SUBJECT_REF`,
`FLEET_SUBJECT_URI`, `FLEET_SUBJECT_SOURCE`, `FLEET_ATTEMPT_ID` and the two
page-budget keys — all eleven declared as `RunnerHarness.env_allow`, which
`start_sandbox` unions onto the sandbox's global `ENV_ALLOW` for this pod only
(a pod's environment is deny-by-default, and these names are too generic to
hand to every other pod). `ENV_DENY_SUBSTRINGS` still applies afterwards, which
is why the context budget is `FLEET_PAGE_CTX` and not `..._CTX_TOKENS`. Success = every stage exited 0 **and** `facts.json` exists;
a stage's `attempts:` (default 1) retries that entrypoint in place;
`HEARTBEAT_S` = 5 s keeps the stall watchdog off a slow render.

`_classify_extract_result` then re-reads a `harness` failure as `task`: for a
runner pod the process *is* the task, and `harness` never consumes an attempt,
so a deterministic traceback would otherwise be retried three times at the same
`n`. The attempt ceiling is `budgets.per_run.attempts` (an extract workflow has
no `fix` stage for `_consume_attempt` to read one off).

**Artifacts.** `<workspace>/.fleet-artifacts/` — inside the checkout because a
sandboxed pod sees only the workspace and the dsh home as bind mounts, and so
that `prune_workspaces` retention already covers it. Never committed (an
extract attempt runs `read_only=True`, so `_finish` does not read 0 commits as
`task: no changes produced`). Recorded on the run as an `artifact` event;
`GET /api/runs/{id}` surfaces the newest one as `artifact` (path, uri, subject,
batch, gate results, `delivered`), and `GET /api/runs/{id}/artifact/{name}`
serves its members (`facts.json`, `scoreboard.json`, `meta.json`,
`cover_form.json`, `runner.log`, `pages/<n>.txt|png`) — the submitter is on
another container and `path` means nothing to it (corner #1745). Members only:
the directory sits inside a pod workspace, and a traversal or an unlisted name
is a 404. Served for held runs too, so a person can read why a gate said no.

**Gates** (`src/fleet/gates.py`). A `validate` stage's `gates:` are named checks
run by fleet over the *bytes the pod produced*, not over evidence the pod
asserted — an extraction has no CI and no critic reading a diff, and the
submitter writes what fleet hands it straight into golden tables. `schema`
failing short-circuits the rest. A failure parks the attempt with
`review:held` and the gate's name, and nothing is delivered.

| Gate | Checks | Passes with a warning when |
|---|---|---|
| `schema` | `facts.json` parses; every fact has `field` and `value` | — |
| `citations-complete` | every fact has `page_ref` and `evidence` | — |
| `evidence-in-text` | each `evidence` span appears in `pages/<page_ref>.txt` (whitespace/case-folded, so a wrapped line still matches) | the artifact has no `pages/` text layer |
| `plausible-ranges` | numeric values inside `gates.PLAUSIBLE_RANGES` (`service_amps` 1–6000, `service_volts` 100–1000, `stories` 1–200, `year_built` 1800–2100, `building_sqft` 1–10⁷, `unit_count` 1–10⁴); unlisted fields pass | no fact used a listed field |
| `no-derived-numbers` | every number in a value appears verbatim in its own `evidence` (extraction reads numbers, it does not compute them) | no numeric facts |

An unknown gate name **fails**: a check that silently does not run is worse
than no check.

**Evidence class `data-shaped`**: paths that must exist in the artifact before
`deliver` hands it over — `facts.json` **and** `pages/`.
`config.BUILTIN_EVIDENCE` is the floor in code (an unnamed class answers `[]`,
which for a class a *stage* gates on is a check that silently passes
everything); `change_classes` in config still wins where it names the class.
`facts.json` alone would make the check a tautology — the runner harness
already refuses to succeed without it — so `pages/` is the requirement that
carries the weight: `evidence-in-text` is the hallucination gate, it needs the
text layer, and without one it passes *with a warning*, so a run with no pages
would deliver green with the only gate that catches an invented value skipped.
The `render` stage always writes the layer. `scoreboard.json` is not required:
it exists only for a subject that has labels.

**Stages of `workflows/extract.yaml`** (`name: plan-extract`):

| Stage | Key fields |
|---|---|
| `render` | `pod:{harness: runner, entry: ingest.lib.plan_extract.render}` — no model |
| `extract` | `attempts:2`, `pod:{harness: runner, entry: ingest.lib.plan_extract.extract, model:${models.extract}, effort: low}` |
| `validate` | `gates:[schema, evidence-in-text, plausible-ranges, no-derived-numbers, citations-complete]` |
| `deliver` | `by: submitter` — artifact recorded, attempt `done`; the submitter collects |

Not implemented (slice 2): the `score` stage and merit-ledger wiring for
extraction configurations. `_ledger_keys` already records the configuration —
`prompt_version` = the entrypoint module, `effort` = the stage's, `area` = NULL
— so the history is there when the scoring lands.

## 7. Sentinel (`sentinel.py`)

**Context pack** (`:359-437`) → `CONTEXT.md`: header → optional extra
prompt → issue title/body/labels (best-effort) → comments oldest-first →
route (workflow/change_class/risk/evidence/decided_by) → lessons (§13b:
up to 5 `kind=lesson` events for this attempt's `area` in this repo, most
recent first; omitted when the attempt has no area) → prior attempts in
this run (outcome/failure/head SHA) → evidence so far across the run →
reviewer hold text → fixed footer (branch/base, fence list, closes-strip
warning, "decline rather than guess").

**Workspace** (`:324-357`): `git clone --depth 50 --no-single-branch`.
Continue-branch: `origin/<branch>` exists → checkout onto it
(`continued=True`); else fresh off `origin/<base>`. Branch =
`fix/issue-{N}-{slug}`. **Retention** (`prune_workspaces`, `:923-942`):
`keep_workspaces` default `3`; `WORKSPACE_MAX_AGE_S=7200` (2h); newest
`keep` by mtime survive unless past the age cap; the live attempt's own
workspace is always protected.

**DSH_HOME** (`:439-468`): fresh dir per attempt (old one removed first).
`settings.yaml`: model/endpoint from the **lease's `ModelRef`**, never
`cfg.models` directly; `permission_mode: danger-full-access` (fences +
fleet-mcp allowlist are the real guard); `mcpServers.fleet` wired with
`FLEET_ATTEMPT_ID`/`FLEET_WORKDIR`/`FLEET_PG_URL`. **Unverified against a
real `dsh`** (§11).

**Watchdogs** (`_watchdog`, `:545-562`, polled `0.2s`). `Limits` defaults
`wall_s=1800, tokens=2_000_000, stall_s=900` (`model.py:124-126`), overlaid
by `cfg.budgets.per_run` (`wall_s`,`tokens` only) then a per-attempt DB
`Policy` override.

| Check | Trip → |
|---|---|
| wall clock `> wall_s` | `BudgetExceeded` → `failure_class=task` |
| tokens `> limit` | `BudgetExceeded` → `task` |
| stall `> stall_s` since last activity | `Stalled` → `failure_class=harness` |
| `policy.paused` (re-read every tick) | kill → `harness` |

`dsh`'s own harness-level watchdog (`dsh.py:214-238`) separately polls the
newest session-log file size every `1.0s`; no growth for `stall_s` kills the
subprocess and raises `HarnessStalled` — a wedged model call keeps the OS
process alive, only log growth proves activity.

**Fences — second trip declines.** Two paths, same rule: 1st trip refuses
(`FenceViolation`/`FenceError`), 2nd trip in the same attempt declines it.
The fleet-mcp path counts `tool.call` events with
`error.startswith("forbidden_path")` from the DB (not memory), so a
restarted server still declines on trip 2. Default fences:
`[".env*", "onto/migrations/", ".gitea/workflows/", "fleet/"]`. Trailing
`/` = directory prefix; else fnmatch against the whole path and any suffix
(`.env*` matches `client/.env.local`).

**Closes-strip.** `` \b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s+#(\d+) ``
→ `refs #N` (`sentinel.py:58`). Applied once at `git.commit` time via the
real MCP tool (`git_ops.py:20-23`, richer regex also matching `org/repo#N`);
`git.push` only **verifies** and refuses (listing SHAs) rather than
rewriting history. The sentinel's own `_push` additionally runs a `git
filter-branch --msg-filter` rewrite as a safety net for non-MCP git use.
Purpose: Gitea auto-closes issues on merge of a `fixes #N` commit; fleet,
not the agent, decides when an issue closes.

**Evidence — `tests-red-green`.** True only when, within one attempt, the
most recent `tests.run(against=base)` (throwaway `git worktree` at the
merge-base) recorded `passed=False`, **and** the current
`tests.run(against=branch)` returns `passed=True`. A failing test command is
a *successful* tool call (`ok=true, passed=false`) — only a timeout is a
tool error. `build.run` records `build-log` unconditionally; screenshots
record on success only.

## 8. fleet-mcp

Every call funnels through `ToolContext.call` (`context.py:227-268`):
re-reads `policy`, denies (no side effect) if `policy.tools` is non-empty
and the tool isn't listed, writes `tool.call`, runs the handler, **then**
checks `policy.paused` and raises `ToolError("paused")` — the call that
observed the pause still completes.

| Tool | Notes |
|---|---|
| `git.status`, `git.diff` | read-only |
| `git.commit` | fence-checked; closes-stripped before commit |
| `git.push` | refuses (no rewrite) if any unpushed commit still closes an issue |
| `gitea.comment`/`label`/`pr.open` | text closes-stripped |
| `gitea.issue.create` | cap `MAX_CHILD_ISSUES=5`/attempt, labelled `from:agent`; refuses likely duplicates unless overridden with `not_duplicate_of` + `reason` |
| `ci.status` | combined status for workspace HEAD |
| `tests.run` | `against=base\|branch`; drives `tests-red-green` |
| `build.run` | always records `build-log` |
| `browser.screenshot` | fence-checks output path; records `screenshot` |
| `ask` | `class` default `clarify`; blocks the call |
| `request_approval` | fixed `class=permission`, options `[approve,deny]` |
| `eject` | → `DECLINED`, releases all claims |
| `partial` | → `VERIFYING`/`PARTIAL`; up to 5 child issues (own cap) |
| `claim`/`release`/`claims`/`announce`/`inbox` | advisory coordination |

`gitea.*`/`ci.status` raise `unavailable` with no Gitea client configured.

**Claims overlap** (`coord_ops.py`): advisory only, never blocks. Two globs
overlap when either literal prefix (substring before first wildcard)
fnmatches the other's glob, or one prefix path-prefixes the other —
deliberately over-eager. An overlap stores the new claim `contested=True`
and returns conflicts; nothing is mechanically blocked.

**Ask/TTL.** Default `questions.human_ttl_s=14400` (4h). A pod-supplied `ttl_s`
is clamped up to `questions.min_ttl_s` (default 600) by
`config.resolve_question_ttl`, which both the MCP path and the sentinel hook
use; the question event records `ttl_requested` and `ttl_effective`. A pod
that asked for `ttl_s: 1` otherwise parks its own attempt one second later
(cornerstone/fleet#75). The real MCP path
polls every `2.0s` for an `answer` event; on answer, state → `RUNNING`,
returns `{"answered":true,...}`; on timeout returns
`{"answered":false,"fallback":questions.fallback}` (default `"park"`) as a
normal result, **leaving state at `needs_answer`** — parking/declining a
timed-out question is the reconcile loop's call, not the tool's (state-table
row "question TTL", §5). The `FakeHarness`/sentinel-hook path instead
restores the attempt's prior state on answer and raises `QuestionTimeout` on
expiry, classified `failure_class=None`.

## 9. Review / critic

**Independence.** The critic runs as a real pod under the **author's own
attempt id** (workspace suffix `.review`, own lease, stage's read-only tools
swapped into `policy`) — not a second attempt row, so attempt counting stays
the author's. `independent = model.name != attempt.model_name or
critic_prompt_version != author_prompt_version` (`reconcile.py:949`). A
critic verdict `approved` while not independent is downgraded to `advisory`
in code (`:953-958`), on top of the merge-time check below.

**Model/harness** (`select_critic_model`, `:1241-1258`): prefer
`harness.review`/`models.review`; if that deployment doesn't probe, fall
back to the IC model with the critic prompt (still independent by prompt
version). `harness.review` defaults `claude-code` in config, but
**`claude-code` is not implemented** — `_default_critic` always substitutes
`dsh` (`:1311-1318`, §11).

**Verdict parsing** (`parse_verdict`, `:85-99`): `` ^\s*(?:\*\*)?VERDICT:?(?:\*\*)?:?\s*(approved|held|advisory)\b ``,
case-insensitive/multiline; the **last** match wins; no match → `advisory`
with reason `"the critic returned no verdict line"`.

**Consequences** (`_record_verdict`, `:1016-1063`;
`DEFAULT_VERDICT_ACTIONS = {approved:merge, held:fix, advisory:park}`):
`approved` → advance into merge. `held` → count prior `held` verdicts on
the *run*; `> max_holds`(2) → park `review:held`; else consume (`n+1`).
`advisory` → park `review:advisory`. A comment with verdict/model/prompt/
reasons is always posted.

**Merge requirements** (`merge_requirements`, `:1082-1093`;
`DEFAULT_MERGE_REQUIRES = (approved, ci_green, no_overlap,
evidence_complete)`); an **unrecognized name is treated as unmet**:

| Requirement | Check |
|---|---|
| `approved` | latest `verdict` is `approved` **and** `independent=true` |
| `ci_green` | PR combined status `success`; Gitea error withholds |
| `no_overlap` | **v1 approximation**: no other open run on the repo with a `PUSHED`/`CI_WAIT`/`REVIEW` attempt — `fleet.claims` exists but isn't queried here (§11) |
| `evidence_complete` | `verify_gates` re-run against route evidence ∪ `verify` stage gates |

**Merge** (`_stage_merge`, `:763-777`): unmet req / Gitea refusal → park
`review:advisory`; else `gitea.merge_pr(style="squash")` (always squash) →
`MERGED`.

**Close** (`:779-815`): smoke runs `staging_smoke` (§11, always `True`),
records `evidence(type=smoke)`; fail → park `review:held`. Success →
`_stage_close` posts an outcome comment (marker `fleet:outcome run={id}`)
and calls `gitea.close_issue` (both best-effort), sets `DONE`. Fleet closes
the issue itself, unconditioned on any label add.

## 10. Budgets / telemetry

Token rows: `attempts.{tokens_in,out,cache}` (cumulative) and `events` rows
`kind='budget'` (per-delta, from `add_tokens`, `store.py:679-718`) — the
latter is what time-windowed queries read, attributing spend to a minute+
tier after the attempt closes.

```sql
-- budget_today(tier), store.py:720-728
SELECT COALESCE(sum((payload->>'total')::bigint),0) FROM fleet.events
WHERE kind='budget' AND payload->>'tier'=$1 AND ts >= date_trunc('day', now())
```

`check_budgets()` writes one `budget` event per tier at the 80%/100% daily
crossing (deduped via a `budget_crossing:{tier}:{date}` KV marker) and sends
an ntfy alert.

`stats_for_watch(minutes=120, events=10)` (`store.py:944-1118`, one round
trip): `counts`/`attempt_counts` (state→n), `funnel` (today's
queued/pr/approved/merged), `tokens_per_min` (fixed-length series),
`failures_today`, `heat_24h` (`{merged:[24],infra:[24]}`),
`kv_reserved`/`seqs` (model→live-lease totals), `budget_today` (tier→total),
`models`, `questions`, `held`, `parked` (last 50), `events` (last N),
`active` (every non-terminal attempt + run info + `activity` phrase, which
prefers the latest `tool.call`/`evidence`/`question` event, falling back to
any latest event).

## 11. Worked example (W1 run)

Issue `cornerstone/corner#900`, label `[bug]`. Rows written, per step:

1. **Route**: `label_diff` finds no prior route → `triage()`: `risk=[]` →
   `change_class="code-shaped"`, `owner="agent"`,
   `required_evidence=[tests-red-green, build-log]`. `upsert_route` writes
   the row + a `route` event. `_maybe_create_run` opens `run 7f3a`,
   `attempt 7f3a.1` `QUEUED` (`attempt.start` event, generic mapping,
   `DECISIONS.md:8`).
2. **Admit**: all 10 checks pass; `select_model` picks
   `Qwen3.8-27B-FP8@a`; `lease.acquire` → `RUNNING` (TTL 90s, heartbeat
   30s); `lease` event.
3. **Sentinel, attempt 1**: clones fresh (`fix/issue-900-...`), writes
   `CONTEXT.md`+`settings.yaml`, runs `dsh`. Commits, `tests.run(base)` →
   `passed=false`, `tests.run(branch)` → `passed=true` →
   `tests-red-green` evidence; `build.run` → `build-log` evidence.
   `tool.call`×N, `evidence`×2. `verify_gates` passes → push → `_open_pr`
   (closes-stripped title/body, `push` event) → `PUSHED` → `CI_WAIT`.
4. `poll_ci`: green → `ci` event → `REVIEW`.
5. **Review, attempt 1**: critic pod under `7f3a.1` (suffix `.review`),
   harness `dsh` (falls back from `claude-code`), independent (different
   model/prompt version). Returns `VERDICT: held` — "missing an edge
   case." `verdict` event + issue comment. `_hold`: `holds=1 <=
   max_holds(2)` → `_consume_attempt` parks `7f3a.1`
   (`superseded by attempt 2`), creates `7f3a.2` `QUEUED`; run stays open.
6. **Attempt 2**: admits, continues the pushed branch
   (`origin/fix/issue-900-...` exists → `continued=True`), addresses the
   hold, amends+pushes, CI green, `REVIEW` again.
7. **Review, attempt 2**: critic returns `VERDICT: approved`, independent
   → `verdict` event, advance into `merge`.
8. `merge_requirements`: `approved`+independent ✓, `ci_green` ✓,
   `no_overlap` ✓, `evidence_complete` ✓ → `gitea.merge_pr(style=squash)`
   → `MERGED`.
9. `smoke`: `staging_smoke` → `(True, "no smoke command configured...")`,
   `evidence(type=smoke)` recorded.
10. `close`: comment `<!-- fleet:outcome run=7f3a -->` posted, issue
    closed, `7f3a.2` → `DONE`; run `7f3a` mirrors `DONE`, `closed_at` set.

Event kinds across the run: `route`, `attempt.start`×2, `tool.call`×N,
`evidence`(tests-red-green, build-log, smoke), `push`, `ci`, `verdict`×2,
`budget`×N (per token delta), `lease`; zero `failure` events (the hold is a
review verdict, not a `FailureClass`).

## 12. Divergences from IMPLEMENTATION.md

| Divergence | Spec | Code |
|---|---|---|
| Critic harness | `harness.review` default `claude-code`, described as the v1 default critic (§8b) | Never runs it — `_default_critic` always logs and substitutes `DshHarness` (`reconcile.py:1311-1318`) |
| `fleet.models` DDL | One row per deployment with a `group_name` column (§2.2) | No `group_name` in `schema.sql:5-13`; grouping is inferred from a `name`/`name@suffix` convention at query time |
| `fleet.attempts` DDL | Carries `prompt_version`/`effort`/`area`, marked "phase 2" (§2.2) | Built: declared at `schema.sql:67-69` and backfilled by `ALTER TABLE … ADD COLUMN IF NOT EXISTS` (`schema.sql:81-83`); read by the `fleet.merit` view (§13) |
| `no_overlap` requirement | Points at the `claims` table (§6a) | `_require_no_overlap` still uses the v1 open-run-state approximation; `fleet.claims` exists (used by the MCP tools) but isn't queried by merge (`reconcile.py:1116-1138`) |
| `config.example.yaml` | `DECISIONS.md:18` claims `tick_s` was added alongside the `api:` block | `api:` block present; `tick_s` is **absent** from the checked-in file — `config.py`'s default (`10`) silently applies |
| `smoke` stage | A real staging check | `staging_smoke` always returns `(True, ...)` — no staging tier exists for repos fleet merges into |
| `ntfy` alerts | Real delivery | Stub while `ntfy.enabled=false` (default): logged at INFO, no HTTP call |
| `DSH_HOME/settings.yaml` | Assumed correct | **Unverified against a real `dsh`** — not installed on the build machine; check on the fleet CT before first live run |
| HTTP framework | Left open | `aiohttp`, 9 endpoints, no validation layer |

## 13. Merit ledger (`fleet.merit` view)

Spec §13b ("recorded now, built later") tracks trust per configuration —
`(model_name, prompt_version, effort, area)` — never per "agent". The view
`fleet.merit` (`db/schema.sql`, end of file) scores the signals already written
today, per **attempt**, and sums them per key. `fleet merit [--area A]
[--model M]` renders it; `Store.merit(area=, model_name=)` reads it
(`store.py`). No new tables: it is `fleet.attempts` joined to `fleet.events`.

**Columns.** `model_name`, `prompt_version`, `effort`, `area` (the key, exactly
as stamped on the attempt — `Reconcile._ledger_keys` from the issue's
`area:*` label; `stamp_attempt` COALESCEs, so the first known value wins),
`score` (sum of the per-attempt signal sum), `n_attempts` (attempts counted
into the key). NULL-handling rule: attempts with `model_name IS NULL` (never
leased a model) have no configuration to score and are left out of the view
entirely; a NULL `prompt_version`/`effort`/`area` groups with the other NULLs
of the same model, because the key is whatever the daemon knew. "Earlier than"
inside a run means `(events.ts, events.id)` order — `id` breaks timestamp ties,
so backdated fixtures stay deterministic.

**Weights** (every value the view's SQL uses):

| Signal | Weight | How the view sees it |
|---|---|---|
| Merged clean | **+1** | attempt `outcome = 'done'` **and** a `merge` event on the attempt **and** no `verdict` event with `payload.verdict = 'held'` earlier in the *run* |
| Evidence pass | **+1** | an `evidence` event on the attempt with `payload.ok = true` — capped at +1 per attempt however many pass (`CASE WHEN EXISTS (…) THEN 1 ELSE 0`) |
| First-push CI green | **+1** | a `ci` event on the attempt with `payload.status = 'success'` and no earlier `ci` event in the run with `status IN ('failure','error')` — a red-then-green push is the *second* push's green, which does not count |
| Review hold | **−2** | per `verdict` event on the attempt with `payload.verdict = 'held'` (repeated per hold) |
| Revert | **−3** | **not scored** — see below |
| Declined correctly | **0** | `outcome = 'declined'` matches no signal: a correct no-op neither earns nor loses |

**Reverts: future work.** `EventKind` has no `revert` (or `rollback`) kind yet,
so the −3 from spec §13b is *defined but not scored*: nothing in the view
refers to a revert event, and none can exist. When the schema grows that kind
(the sentinel would write it when Gitea reports a merged PR reverted), the view
gains one more `−3 * count(...)` term and this table becomes true again.
Autonomy tiers (the reconcile-loop consumer of the score) are separate work;
the credits system that spends and mints the score is built and documented in
§13b below.

**The view pins its columns.** Once `fleet.merit` exists, an `ALTER TABLE
fleet.attempts DROP COLUMN prompt_version|effort|area` fails until the view is
dropped first — Postgres refuses to drop a column a view depends on. That is
why `tests/test_store.py`'s old-database simulation does a
`DROP VIEW IF EXISTS fleet.merit` before dropping the columns, and any future
migration that touches those three columns has to do the same.

**Worked example against `fleet demo --seed`.** The seed stamps every seeded
attempt with `prompt_version 'p1'`; areas come from the scene (`client`,
`reports`, `listings`), `effort 'low'` for `Qwen3.8-27B-FP8` and `'high'` for
`claude-opus-5`. It also writes one closed run from yesterday (issue 1441,
merged clean, area `exports`). `fleet merit` then reads (view order: score
desc, then `n_attempts` desc, then the key):

| model_name | prompt_version | effort | area | score | n_attempts |
|---|---|---|---|---|---|
| `Qwen3.8-27B-FP8` | `p1` | `low` | `client` | **+1** | 2 |
| `Qwen3.8-27B-FP8` | `p1` | `low` | `exports` | **+1** | 1 |
| `Qwen3.8-27B-FP8` | `p1` | `low` | `reports` | **−1** | 2 |
| `Qwen3.8-27B-FP8` | `p1` | `low` | `listings` | **0** | 1 |
| `claude-opus-5` | `p1` | `high` | `reports` | **0** | 1 |

Row by row. `client` — the running attempt (1349) recorded a
`tests-red-green` `evidence` pass (+1); the queued attempt (1420) has no
signal yet, but it still counts in `n_attempts`. `exports` — the closed run
1441 is merged clean (outcome `done`, a `merge` event, no prior `held` verdict
in the run): +1. `reports` — two attempts in one key: the review attempt
(1446) saw CI `success` on its first push, no prior failure: +1; the parked
attempt (1402) took a `held` verdict ("test asserts nothing"): −2. The key is
−1 — one configuration's bad day outweighs its good one. `listings` — attempt
1209 is waiting on a human (`needs_answer`, open question): no signal, a 0
row. `reports` on the review model — attempt 1385 saw CI `pending` on its
first push: green-or-fail, and `pending` is neither, so 0.

## 13b. Credits (`fleet.credits` view)

One internal currency ties the merit score to the resource budgets (spec §13b).
The balance is **per `(model_name, prompt_version, area)`** — note the key
drops `effort`, so a configuration's credits are shared across its effort
levels — and is the running sum of four columns the view computes:

```
balance = mint + earned − spent − burned
```

- **`mint`** — the daily token budgets (§8) become the credit mint rate per
  namespace: `budgets.day.{ic,review}_tokens // 1_000_000` credits per day
  (1 credit = 1M tokens), by the model's tier. The reconcile loop publishes
  the rate to the `credits_mint_rate` kv key once a tick (`_publish_mint_rate`);
  the view falls back to `40`/`6` (the config defaults) when the daemon has
  not written it. A namespace mints once per day it has existed, counted from
  its first `attempt.start` event for the key — so a fresh area starts at one
  day's mint and a veteran's mint grows with its age.
- **`earned`** — the `fleet.merit` score for the key, summed over its efforts.
  The same signals that move the tier move the balance: clean merges and
  first-push greens add, holds subtract.
- **`spent`** — debit `budget` events the reconcile hooks write when a run
  takes the things that cost real resources (one credit each, debited at the
  moment the extra is granted, never before):
  - `kv_reserve_above_default` — each headroom seat the lease books above the
    default `ctx_reserve` (`Reconcile._seated_reserve` at admission, up to the
    configured `subagent_headroom` seats).
  - `subagent_headroom_above_config` — each seat *beyond* the config cap
    (same method, bounded at twice the cap).
  - `review_tier` — a cloud (review-tier) critic run, debited in
    `_run_critic_pod` once the paid allowance accepts the call.
  - `wall_s_above_ceiling` — a policy wall past `budgets.per_run.wall_s`
    (`Reconcile._credit_wall_ceiling` at admission, one credit per attempt
    that runs extended).
  - `attempt_n` — each attempt `n > 1`, debited in `_consume_attempt` as the
    re-attempt is queued (it rides the consumed attempt, the row that still
    carries the configuration key).
- **`burned`** — the debit `budget` events for the merit ledger's negative
  signals: `held_verdict` (written by `_record_verdict` the moment a `held`
  verdict lands, on top of the merit score's −2) and `revert`
  (`Reconcile.burn_for_revert` — `EventKind.REVERT` is the hook; #9 ships no
  revert writer yet, so the kind and the burn are wired and waiting).

**A zero balance falls back to defaults; it never blocks a run.** Credits
*shape* resources, they are not a second admission gate. Concretely:
`_seated_reserve` books the default `ctx_reserve` (no headroom seats) when the
balance is ≤ 0; `_credit_wall_ceiling` clamps an over-ceiling policy wall back
to the per-run default; `select_critic_model(paid_allowed=…)` degrades an
explicit paid-review reason to the local reviewer; and a re-attempt at a zero
balance still queues — it just debits into the red. The extract harness's
`page_concurrency` follows the seats the lease actually booked
(`Reconcile._booked_seats`), so subagent fan-out shrinks with the balance too.

**Every movement is a `budget` event with `{"credits": delta, "why", …}`** and
the configuration key in the payload, and — deliberately — no `total`/`tier`,
so `budget_today`, the tokens/min series and `stats_for_watch`'s `budgets`
keep reading the token-only budget events unchanged. `stats_for_watch` carries
the rows under `credits` (top 50 by balance), which is why `fleet status
--json` and the watch model plane (the `credits→` line, top four areas with
the balance and the merit score it was earned by) show it with no extra
round trip.

**The view pins its columns.** As with `fleet.merit`, `fleet.credits` depends
on the `attempts` key columns (through `fleet.merit`), so
`tests/test_store.py`'s old-database simulation drops **both** views before
dropping the columns.

## Known gaps

- `claude-code` harness: not implemented; every critic run is actually `dsh`.
- `staging_smoke`: no-op; no staging tier to smoke.
- `no_overlap`: approximated by open-run/state scan, not `fleet.claims`.
- `dsh`'s generated `settings.yaml` and subagent fan-out: unverified against a real `dsh` binary.
- `ntfy` alerts: narrated to logs only until `ntfy.enabled: true`.
- `extract`: the `score` stage and its merit outcome are not implemented, and
  per-page fan-out happens inside the entrypoint rather than as leased units of
  fleet work (#222 slice 2).
- `fleet graph <run>`'s flow view draws W1's stage list (`triage…close`) for
  every run, because `run_document` carries no workflow: an extract run is drawn
  against stages it does not have. Its header, tree view and `fleet watch` all
  name it correctly.


> Note (integration, 2026-09-03): `fleet.models.group_name` and `fleet.attempts.prompt_version/effort/area` were added after this document was drafted (branch feat/phase1-ledger); `select_model` prefers `group_name` when set.
