# Historical branch integration notes

These are the implementation notes collected from the original automation branches.
They preserve detailed examples and thresholds, but contain superseded behavior
and repeated section numbers. Use [the current algorithm](../FLEET_ALGORITHM.md)
and [automation operations](../AUTOMATIONS.md) for the integrated runtime.

## 14. Automations (`originate`, as built)

The automation layer as coded on `feat/automations-core` (WP-B1 of
`docs/AUTOMATIONS.md`). Every threshold and default is listed; the design
rationale is in that document, not repeated here.

**Where it runs.** `Reconcile.originate()` is the **first** step of `tick()`,
before `label_diff` (`reconcile.py`). It returns immediately when
`cfg.automations` is empty, so a fleet with no `automations:` block does
exactly what it did before.

**Due computation** (`schedule.due_now`). Per automation, in order:

| case | fires? | `next_fire_at` written |
|---|---|---|
| `cron`, `next_fire_at IS NULL`, `fire_on_start: false` (default) | **no** | next occurrence after `now` |
| `cron`, `next_fire_at IS NULL`, `fire_on_start: true` | yes | next occurrence after `now` |
| `cron`, `now >= next_fire_at` | yes | next occurrence after **`now`**, not after the missed slot |
| `cron`, `now < next_fire_at` | no | unchanged |
| `poll_s`, `last_fired_at IS NULL` | yes | `now + poll_s` |
| `poll_s`, `now - last_fired_at >= poll_s` | yes | `now + poll_s` |
| `poll_s`, otherwise | no | `last_fired_at + poll_s` |

Two consequences worth stating: a restart never fires a cron automation (six
deploys in an hour would otherwise file six recaps), and a daemon that was down
for a day files **one** catch-up, not one per missed occurrence.

**Zone.** `croniter` is driven with `now.astimezone(cfg.tzinfo)`, where
`cfg.timezone` defaults to `America/Denver` and is validated at config load
(an unknown zone fails the load rather than silently falling back to UTC).
`0 7 * * *` is therefore 07:00 Denver on both sides of a transition: 23 hours
of real time across the March boundary and 25 across November's.
`fleet.schedules.next_fire_at` is `timestamptz`, so the instant survives the
round trip; comparisons in `due_now` are between differently-zoned aware
datetimes, which Python compares as instants.

**Filing** (`Reconcile._file_proposals` / `_file_one`), per proposal:

1. `key` — the proposal's, or `title:<slug of the title, 80 chars>` when it
   gives none.
2. `fleet.origins` is consulted **before Gitea**: one indexed row read per
   known key, so a 120-second poll costs nothing per already-filed failure,
   and a key whose issue a human already closed is still not re-filed (the
   `seen_count` rises instead — that is the signal the fix did not hold).
3. Duplicate: `on_duplicate` is `bump` (default: `seen_count += 1`,
   `last_seen_at = now()`), `comment` (bump, plus `Proposal.comment` on the
   existing issue, marker `fleet:origin-again`, at most once per firing
   because `produce` is called once per firing), or `ignore` (nothing at all,
   not even the bump).
4. New: labels are `Proposal.labels` + `fleet:<workflow>` when the automation
   names one, de-duplicated in order. `gitea.ensure_labels` runs first and is
   best-effort; if `create_issue` still fails **with** labels, the issue is
   filed **without** them and a warning says the issue will not trigger a
   workflow until a human labels it. Losing the issue is worse than losing the
   labels.
5. Body gets `<!-- fleet:origin <originator> <key> -->` appended, so
   `fleet.origins` can be rebuilt from Gitea.
6. `fleet.origins` records `(originator, key) -> (repo, issue)`.

**Bounds and isolation.**

| knob | default | what it does |
|---|---|---|
| `originate.max_proposals` | 20 | proposals filed per firing; the excess is logged and dropped, and the cap notice goes into the firing's `errors`/`last_detail` |
| title cap | 200 chars | `create_issue(title=...[:200])` |
| `last_detail` | 500 chars | truncated by `store.record_firing` |
| per-automation failure | — | caught; the row records `last_status: error` with the exception, the clock still advances, and the other automations and the rest of the tick are untouched |
| per-proposal failure | — | caught; collected into `errors`, the remaining proposals are still filed |

**Enablement.** `automations[].enabled` is the config default;
`fleet.kv["automation:<name>:enabled"]` overrides it and survives restarts.
The overrides are re-read at the top of every `originate()` and cached on the
loop, which is also what makes the synchronous `trigger_labels()` honest.

**Trigger labels.** `trigger_labels()` adds `fleet:<workflow>` → workflow for
every **enabled** automation that names a workflow, **before** the workflow
scan, so a `recap.yaml` declaring `trigger.labels: [fleet:recap]` is claimed
rather than warned off. `labels.trigger` remains the authority for ordinary
labels (`bug`, `type:feature`), which is what originators filing ordinary work
still set.

**Events.** One `schedule` and one `originate` event per firing, both with
`attempt_id NULL`: `{automation, originator, by, status, detail, proposed,
filed, deduped, errors, issues}`. `by` is `clock` for the loop and whatever
the caller passed for `fleet automations run` / the API.

**Panel.** `originate()` writes the merged table (config + `fleet.schedules` +
overrides) to `fleet.kv["automations.panel"]` each tick;
`stats_for_watch()` returns it as `automations`, and `fleet watch` renders the
next four firings on the footer. Best effort — a strip one tick stale is not
worth failing a tick over.

## 15. Report-shaped workflows (`deliverable: report`)

A workflow may declare `change_class: report` and a stage may declare
`deliverable: report` (`workflow.py`). What changes, and nothing else does:

- **Triage** uses the workflow's pinned `change_class` instead of deriving one
  from the issue's labels, including the `human-only` risk rule — a report
  workflow writes no code, and the labels on an originator-filed issue describe
  its *subject*, not what the run will produce.
- **The sentinel** (`_finish_report`) scores the attempt on the evidence
  `report-posted`: a `tool.call` event with `ok: true` for `gitea.comment` (the
  tool layer scopes it to the attempt's own issue; the pod cannot aim it
  elsewhere) or `gitea.issue.create`. Present → `Outcome.DONE`, `pushed=True`
  (there is nothing to publish), an `evidence` event. Absent → `task` with the
  reason *"no report posted: the workflow's deliverable is a comment or a filed
  issue"*. `"no changes produced"` is never recorded for these runs, and the
  commits rule is not consulted.
- **`verify_gates`** drops exactly one check for them: `commits <= 0`. The
  required evidence still applies, and `change_classes.report.evidence:
  [report-posted]` is what actually gates the run.
- **`close`** posts *"Reported by the `<workflow>` workflow"* rather than
  claiming a merge, and releases the lease and workspace itself — that normally
  happens at `push`, and these workflows have no push stage.
- A workflow with no `push`/`ci`/`review`/`merge` stages simply ends at
  `close`: the stage engine walks the declared list and skips what is not
  there.

## 16. `run:` stage actions (`fleet.actions.ACTIONS`)

`SMOKE_RUNNERS` is generalised into a registry. A stage with `run: <name>` and
no `_stage_<id>` handler resolves through `ACTIONS` and executes

    async def action(reconcile, run, attempt, params: dict) -> tuple[bool, str]

on the node. The result is recorded as an `evidence` event `{type: <stage id>,
action: <run name>, ok, detail[:1000]}`; `ok: false` — or an exception, which
is caught and becomes `ok: false` — parks the run with `review:held` and stops
the stage walk. `staging_smoke` is registered under its own name and keeps its
`SMOKE_CMD_TIMEOUT_S` default of 900 s, overridable per stage with
`params: {timeout_s: N}`.

## 14. Originator: `ci_failure` (docs/AUTOMATIONS.md §5.1)

`src/fleet/originators/ci_failure.py`. Poll-shaped. Every firing turns the
repo's failed Actions runs on the default branch into `bug` proposals; the
loop (`Reconcile.originate`) does the filing, the `fleet.origins` dedup and
the repeat comment. The originator itself performs no Gitea writes and spends
no tokens.

### 14.1 Pipeline

1. `since` = `schedules.last_fired_at`, or `now - lookback_h` on the first
   firing.
2. For each repo in the automation: `GET /repos/{repo}/actions/runs?status=failure&limit=run_limit`.
   Gitea filters `status` server-side and **nothing else** — `?head_branch=`
   was verified inert on `git.example.internal` 2026-09-04 (`total_count` 484
   with and without it) — so branch and `since` are applied in
   `gitea.list_action_runs`.
   - The branch is read out of the run's `path` (`ci.yml@refs/heads/master`),
     not out of `head_branch`: Gitea omits `head_branch` entirely on
     pull-request runs. `refs/heads/x` → branch `x`; `refs/pull/N/head` →
     no branch → **not filed**.
   - `since` compares `completed_at`, falling back to `started_at`, so a run
     that started before the last poll and failed after it is still seen. A
     run with neither timestamp is kept rather than silently dropped.
3. For each job of the run with `conclusion == "failure"`:
   `GET /repos/{repo}/actions/runs/{run}/jobs`, then the last `log_lines`
   lines of `GET /repos/{repo}/actions/jobs/{job}/logs` (`text/plain`; the run
   id is *not* in that path, and there is no server-side tail parameter).
4. **First error line.** Each line is cleaned first — the RFC-3339 stamp
   `act_runner` prefixes to every line is removed, as is ANSI colour — then
   scanned top-down for `error|Error|FAILED|failed|Traceback|✖|npm ERR|assert`.
   `##[group]` / `##[endgroup]` fold markers are skipped outright (a group
   *named* "errors" is not an error); any other `##[...]` annotation has its
   marker stripped and its remainder judged. No match → the last non-empty
   line. Empty log → no error line, and the title says so.
5. **Normalise**, in this order — timestamps, then `/tmp` and `/home` paths,
   then hex ids, then digit runs, because each earlier class contains the
   later ones:

   | class | pattern | becomes |
   |---|---|---|
   | ISO-8601 timestamp | `\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z\|±hh:mm)?` | `T` |
   | scratch path | `(/tmp\|/home)/…` | `P` |
   | hex id ≥ 8 | `\b[0-9a-fA-F]{8,}\b` | `H` |
   | digit run ≥ 3 | `\d{3,}` | `N` |

   then whitespace is collapsed. Two-digit numbers survive on purpose: a
   two-digit count is usually part of the message, not run-to-run noise.
6. **Fingerprint** = `sha1(f"{workflow}|{job}|{normalised}").hexdigest()[:12]`,
   where `workflow` is the run's `path` file without its extension (`ci`).
   This is `Proposal.key`, hence the `fleet.origins` primary key: the same
   failing assertion on ten consecutive merges is **one** issue with a count.
   Proposals sharing a key within a single firing are collapsed to the first
   (newest run) before the cap is applied.
7. **Masking.** Every line that leaves the module — title and excerpt both —
   passes `mask()`: `ghp_…`, `oauth2:…@`, `Authorization: token|bearer …`,
   `api_key=` / `secret=` / `password=` / `token=`, and any bare 40-hex.
   The commit sha in the body is *metadata*, not excerpt, so it survives.
8. **Proposal**: title
   `CI: <workflow>/<job> failed on <branch> — <error, ≤ title_error_chars>`,
   labels `bug, ci-failure, priority:high, area:ci`, body with run URL, job
   URL, commit link + author + subject, fingerprint, first/last seen + count,
   and the masked excerpt in a fenced block. `on_duplicate: comment` with
   `Failed again: <run url> (commit <sha8>)`.

### 14.2 Thresholds (every one a `params:` key)

| param | default | why |
|---|---|---|
| `branch` | `master` | only the default branch; a red PR already has an owner |
| `lookback_h` | `24` | first-firing window when `last_fired_at` is NULL |
| `log_lines` | `200` | the log tail per failed job (§5.1); the error must be inside it |
| `run_limit` | `50` | failed runs pulled per repo per firing — one Gitea page |
| `max_proposals` | `10` | issues per firing across every repo; more than this is one broken runner, not ten bugs |
| `title_error_chars` | `80` | error-line budget in the title, then an ellipsis |
| `excerpt_before` | `5` | log lines kept before the error line |
| `excerpt_after` | `15` | and after it |
| `labels` | `[bug, ci-failure, priority:high, area:ci]` | `bug` is what routes it to the fix workflow, so it must stay in `labels.trigger` |

The daemon-wide `originate.max_proposals` (default 20, §2.5) still applies on
top; `max_proposals` here is the originator's own, tighter bound.

### 14.3 Failure isolation

Three nested `try`s, all logging and continuing: a repo whose run listing
raises loses that repo only; a run whose job listing raises loses that run
only; a job whose log fetch raises loses that job's proposal only. A 502 on
one log must not cost the other failed jobs of the same run — that is
`test_one_unreadable_log_does_not_lose_the_other_jobs`.

### 14.4 Worked example

Corner run 2410 (`ci.yml@refs/heads/master`, 12 jobs, two failed). Job
`deploy-staging` (id 19972) tail ends `exitcode '1': failure`. Suppose the
first matching line in the 200-line window is

```
2026-09-05T05:08:22.4639065Z   ❌  Failure - Main Deploy MCP + client (parallel)
```

Cleaned → `❌  Failure - Main Deploy MCP + client (parallel)`; normalised →
the same (no digits ≥ 3, no path, no hex). Fingerprint
`sha1("ci|deploy-staging|❌ Failure - Main Deploy MCP + client (parallel)")[:12]`.
Title: `CI: ci/deploy-staging failed on master — ❌  Failure - Main Deploy MCP + client (parallel)`.
The next merge that fails the same way produces the same key, so the loop
comments `Failed again: …/actions/runs/2411 (commit \`a1b2c3d4\`)` instead of
opening a second issue.

### 14.5 Known limits

- The first *matching* line wins, not the most *informative* one. When a job
  logs an incidental "error" 190 lines before the real failure, that
  incidental line becomes the title and the fingerprint. Widening
  `log_lines` makes this more likely, not less.
- One run with two failed jobs files two issues (different fingerprints), even
  when the second failed only because the first did.
- Nothing auto-closes: humans and agents close a `ci-failure` issue by fixing
  it. The originator only ever bumps.

## 14. `logsweep` (AUTOMATIONS.md §5.2)

Deterministic, host-side, no model. One firing = one Loki window = at most ten
proposals. `src/fleet/originators/logsweep.py` is the whole algorithm; this is
what it does and every number it does it with.

### 14.1 Stages

1. **Query** — `params.query` against `telemetry.loki_url` for
   `[now − window_h, now]`, `direction=backward`, capped at `line_limit` lines
   and `max_bytes` bytes (`fleet.loki` applies both; the shorter cap wins and
   the result says `truncated`). An unreachable Loki (app VLAN → 41 without
   `deploy/fleet-loki-relay.service`) logs `loki unreachable, filing nothing`
   and returns **zero** proposals. It never raises: one automation must not
   take the tick down.
2. **Parse** — each line becomes a `Sample`. corner-client and corner-mcp emit
   one JSON object per line, so parsing is on *fields* (`msg`, `route`,
   `status`, `exc`), not on text. Anything else (dagster) falls through to the
   text normaliser. Two kinds of line are swept out here and never counted:
   health routes (`params.health_routes`) and traceback scaffolding
   ("Traceback (most recent call last):" and the three "above exception"
   lines, which journald ships as standalone entries).
3. **Normalise** — ANSI escapes stripped; ISO timestamps → `<ts>`; UUIDs →
   `<uuid>`; dotted quads → `<ip>`; hex runs ≥ 8 chars → `<id>`; decimals →
   `<f>`; integers of 4+ digits → `<n>` ("numbers > 3 digits"). Three-digit
   numbers survive because they are usually status codes.
4. **Cluster key** — the one decision that decides everything downstream:
   - traceback (`exc` field holds one, or the line *is* an exception line):
     `<unit>|tb|<exception type>|<last frame file:function>`
   - 5xx: `<unit>|5xx|<status>|<route>|<normalised msg>`
   - JSON, neither: `<unit>|log|<route>|<normalised msg>`
   - not JSON: `<unit>|raw|<normalised text>`
   `origin_key` = `sha1(cluster key)[:16]` — stable across firings, which is
   what makes `fleet.origins` dedup work.
5. **Noise floor** — a cluster that is neither a traceback nor a 5xx is dropped
   below `noise_floor` hits. Tracebacks and 5xx are **exempt**: one 500 on a
   real route is a bug whether or not it repeated.
6. **Priority**
   | condition | priority |
   |---|---|
   | any 5xx on a non-health route | `critical` |
   | traceback with ≥ `critical_traceback_count` hits | `critical` |
   | any traceback | `high` |
   | ≥ `high_count` hits | `high` |
   | anything else that cleared the floor | `medium` |
7. **Correlate** — three lookups, all best-effort, none able to fail the sweep:
   - **same origin key** in an open `source:telemetry` issue (read from the
     loop's `<!-- fleet:origin logsweep <key> -->` marker) → the proposal is
     emitted with `on_duplicate: comment` and the comment
     `+N in the last <window> (last seen <ts>)`, so the loop bumps rather than
     files a second issue.
   - **shared stack frame** with a *different* open `source:telemetry` issue
     (read from this originator's own `<!-- logsweep:frames ... -->` marker) →
     a `related: #N` line in the body.
   - **deploy** — a cluster whose `first_seen` falls within `deploy_window_h`
     *after* a successful Gitea deploy run names that sha. Reached
     structurally (`gitea.list_action_runs`, WP-C1's method): a client without
     it simply produces no deploy line.
8. **Propose** — busiest cluster first, `max_proposals` of them. Labels
   `bug`, `source:telemetry`, `priority:<p>`, and `area:<client|mcp|pipeline>`
   by unit prefix (`corner-client` / `corner-mcp` / `dagster`). Body carries
   count, first/last seen, route and status distributions, the number of
   distinct users affected, up to `sample_lines` raw lines, and the LogQL to
   reproduce.

### 14.2 Masking

Applied to every sample line *before* it can reach an issue body: `Bearer`
tokens, JWTs, `key=`/`token=`/`secret=`/`password=`/`authorization=` values,
passwords in `scheme://user:pass@host` URLs, `username`/`user_id`/`email` JSON
values, and any hex run of 32+ characters (which is what corner's `user_id`
sha is). Issues are readable by everyone with repo access; "who hit it" is not
what makes a bug fixable, and the route/status distribution already carries
the shape of the blast radius.

### 14.3 Defaults

| `params` key | default | why |
|---|---|---|
| `query` | the §5.2 sweep query, verbatim | `error` is what catches the client's JSON `"status":500` lines in practice — those carry the word in `msg` |
| `window_h` | `2.0` | equal to the cron period; a longer window double-counts into the "+N" bumps |
| `line_limit` | `5000` | §5.2 step 1 |
| `max_bytes` | `4_000_000` | 5000 prod JSON lines average ~700 B |
| `noise_floor` | `3` | §5.2 step 3 |
| `high_count` | `5` | §5.2 step 3 |
| `critical_traceback_count` | `10` | §5.2 step 3 |
| `max_proposals` | `10` | §5.2 cap |
| `sample_lines` | `5` | §5.2 ("≤ 5") |
| `health_routes` | `/health`, `/ready`, `/api/mcp/health`, `/api/health` | corner's real probe routes; they are hit once a minute and their failures are monitoring noise |
| `deploy_window_h` | `2.0` | §5.2 step 4 |
| `timeout_s` | `30.0` | one Loki HTTP call |
| `source_label` | `source:telemetry` | §5.2 step 5; also how the originator finds its own prior issues |
| `loki_url` | `telemetry.loki_url` | overridable per automation |

### 14.4 Known limits

- **dagster tracebacks do not cluster as tracebacks.** journald ships each
  frame as its own entry and Loki returns them unordered, so those lines
  cluster individually; only the exception *line* is keyed by type. Reassembly
  would need a multi-line journald scrape, which is an infra change, not an
  originator change.
- **`FakeLoki` does not evaluate LogQL.** Tests assert on the query string and
  on what the parser/clusterer do with real seeded lines; whether the query
  selects what it claims is verified against prod Loki by hand, not in CI.
- **Deploy correlation is dark until WP-C1 lands** `list_action_runs`.

## 14. `triage` originator (`originators/triage.py`)

The automation that puts the untriaged backlog in front of the fleet
(docs/AUTOMATIONS.md §5.6). It is deliberately split: everything here is
deterministic and unit-tested, and every judgement lives in
`prompts/triage.md`, where changing it is an edit, not a deploy.

**Selection predicate** (`TriageOriginator.is_candidate`). An open issue in
`automation.repo` is a candidate when **all** of the following hold. Each is an
exclusion, and the order below is the order they are evaluated in:

| # | Excluded when | Why |
|---|---|---|
| 1 | `issue.is_pull` | Gitea answers `/repos/{repo}/issues` with pull requests too unless the caller filters them out; a PR is not work to be triaged |
| 2 | any label starts with `priority:` | carrying exactly one `priority:*` **is** corner's definition of triaged (CLAUDE.md label scheme) |
| 3 | any label ∈ `cfg.labels.trigger` | the loop can already route it; re-labelling would only churn the route |
| 4 | any label ∈ `cfg.labels.skip` | `status:icebox` / `blocked` / `needs-human` / `wontfix` is the operator saying "not now" |
| 5 | any label starts with `fleet:` | an automation's own artefact. Without this the originator batches **its own batch issues** — they carry no priority, no trigger label and no skip label, so they match the predicate exactly — and every `recap`/`uitest`/`release` issue with them |
| 6 | a live `triage:<repo>#<n>` marker exists | a batch already lists it |
| 7 | `since` is set and `max(created_at, updated_at) < since` | first firing takes the whole backlog; later firings take what moved |

**Ordering and cap.** Candidates sort by `created_at` ascending, ties by issue
number; the first `params.max_batch` (default **15**) form one batch. Oldest
first because an issue nobody has labelled in six weeks is the one the backlog
is actually losing. 15 is one pod's reading list — short issues it can read and
judge inside one attempt's context — and the cron fires again in 30 minutes, so
a 100-issue backlog drains in about three hours rather than in one unreadable
batch. An issue with an unparseable `created_at` sorts **oldest**, so a
changed API shape triages early rather than starving an issue forever.

**Dedup.** Two key namespaces, both under originator `triage`:

- `triage-batch:<date>:<hour>` — the batch issue's own key, one per hour
  (`on_duplicate: ignore`). The cron fires twice an hour; keying on the hour
  means the second firing does not file a near-empty second batch.
- `triage:<repo>#<n>` — one marker per issue put in a batch, written by
  `produce()` before it returns. This is what stops a 30-minute cron
  re-batching the same 15 issues while the pod is still reading them.

**Marker expiry** (`params.retriage_after_h`, default **168** = 7 days). A
marker only suppresses while it is younger than the cutoff. The failure it
guards against is real: a batch that is never filed (an `originate.max_proposals`
overflow) or whose pod never ran leaves markers behind that would otherwise
bury those issues permanently. Seven days is long enough that a slow queue is
not re-batched and short enough that nothing is lost for a sprint. `origin_keys`
takes the cutoff as `newer_than`, so expiry is one SQL predicate, not a sweep.

**Batch body.** An index table, then one blockquoted excerpt per issue
(`params.excerpt_chars`, default **700**, marked `_(truncated)_` when cut, with
fences neutered so they cannot escape the quote). The excerpts are load-bearing,
not decoration: there is no per-issue read tool — `gitea.search` filters a
*listing* — so without them the pod either judges fifteen issues by their titles
or pulls every open issue's body into a 65k context to reach fifteen of them.
The originator already holds those bodies from the listing it filtered.

**Zero candidates → zero proposals.** An empty backlog files no issue at all;
an empty batch issue would be a pod attempt spent on nothing.

**What the originator never does:** decide a kind, a priority or an area; read
an issue body; call a model; remove a label; write to Gitea. All five are the
pod's, or nobody's.

## 14. Consolidation: the duplicate detector (`originators/consolidate.py`)

Every other automation in the fleet adds code. This one exists to take it away:
over 30 days `cornerstone/corner` gained 3390 lines in `client/src` and lost
183 (fleet#142). `prompts/fix.md` is why — "smallest change that fixes the
reported problem" is correct for a fix and structurally forbids the refactor
the pod can see. So consolidation is its own originator, its own prompt, its
own change class and its own verify gate.

### 14a. Normalisation

Two front ends, both producing a hash of a *function body* with the things that
drift erased and the things that carry meaning kept.

**Python** (`ast`). The body's statement list is re-parsed and walked by
`_Anonymise`, an `ast.NodeTransformer` that rewrites

| node | becomes | why |
|---|---|---|
| `Name.id` (load or store) | `V` | a renamed local is the same code |
| `arg.arg`, and the annotation | `V` / dropped | a renamed parameter, and a type that was added to one copy only |
| `Constant.value` | `C` | `100.0` in one copy and `250.0` in the other is drift, not a different algorithm |
| `Attribute.attr` | `A` | `row.value` vs `record.amount` |

Control flow, call structure, comprehension shape, operators and comparison
chains all survive untouched. The fingerprint is
`md5(ast.dump(anonymised, annotate_fields=True, include_attributes=False))` —
`include_attributes=False` is what makes it position-independent, so moving a
copy down its file does not change its hash.

**TypeScript/TSX**. No parser is used and none is installed; a Node dependency
in the host-side daemon would be a deployment problem for a weekly cron. The
source is first *masked* (`mask_ts`): comments and the contents of `'`, `"` and
`` ` `` literals are replaced with spaces, preserving length, so every offset
found in the mask indexes straight back into the original. Function bodies are
then located on the mask (three header patterns: `function` declarations,
`= (...) =>` arrows, and class/object method shorthand) and brace-matched on the
mask, which is why a `{` inside a string or a comment can never open or close a
body. The body is tokenised: identifiers become `V` **unless they are in
`TS_KEYWORDS`**, numbers and masked literals become `C`, punctuation is kept
verbatim, whitespace is dropped. Keeping keywords is the whole difference
between a normaliser and a shredder — erase `if` and `return` and every function
has the same shape.

### 14b. Thresholds

| threshold | default | what it does |
|---|---|---|
| `paths` | `ingest/`, `mcp/`, `client/src/` | trees scanned. Production code only. |
| `min_statements` | 4 | Python floor, statements counted **recursively** (a wrapper whose only statement is a `for` holding eight is substantial code). Below it, shape collisions are the rule: `if x: return a` is written a thousand times. |
| `min_lines` | 12 | TypeScript floor, lines of function body. Lines rather than statements because there is no parser. |
| `max_groups` | 5 | groups filed per firing. |
| `max_callers` | 10 | call sites listed per copy in the issue body. |
| `MAX_FILE_BYTES` | 2,000,000 | files above it are generated, vendored or data. |
| `originate.max_proposals` | 20 | §2.5, applies to every originator. |

Excluded from scanning regardless of `paths`: any path segment in
`EXCLUDED_DIRS` (`tests`, `__tests__`, `test`, `node_modules`, `migrations`,
`__pycache__`, `.next`, `.venv`, `dist`, `build`, `coverage`, `fixtures`, `gen`,
`generated`) and any filename matching `EXCLUDED_FILE_GLOBS` (`*.test.*`,
`*.spec.*`, `conftest.py`, `test_*.py`, `*_test.py`, `*.d.ts`).

### 14c. Grouping and ranking

Fingerprints are bucketed; a bucket whose copies do not span **two distinct
files** is dropped (two similar helpers inside one module are a local decision).
Surviving buckets are then merged by their *file set*: every body duplicated
across exactly the same files is one fork and therefore one issue. That is the
difference between filing corner#1530 once (16 bodies, 212 duplicated lines) and
filing it four times, once per function, with four pods on one piece of work.

`lines` is the sum, over distinct bodies, of the **largest** copy of each — what
a consolidation removes is every copy but one, so summing all copies would
inflate a three-way duplication by 3x. `rank = len(files) x lines`. Ordering is
`(-rank, key)`, so two runs over the same tree produce the same order.

`key = "consolidate:" + sha1(sorted "file:symbol" set)`. Deliberately not the
fingerprint: a copy that gets a variable renamed changes its fingerprint every
week and would file a new issue each time, while the file and the symbol it
lives in stay put.

The canonical home is the `lib/` copy if there is one, else the copy whose file
was added to the repo first (`git log --diff-filter=A`, run by the originator,
which has a working tree — `detect` itself is pure and falls back to the
lexicographically first path).

A group whose copies span more than one top-level tree is `cross_project`. In
corner those are separate uv projects that do not import each other, so there is
no import edit that removes the duplication; those issues get `needs-human` and
the note "needs a shared-package decision first" (AUTOMATIONS §8).

### 14d. The safety property, and why tests are not scanned

The failure this whole change class is built around: a pod removes a duplicate,
a test fails because it imported the copy that went away, and the pod fixes the
*test*. The result is a green suite and a silently changed contract — worse than
the duplication it removed.

Two independent defences.

1. **The detector never looks at a test.** A duplicated test is never a
   candidate, so no issue ever asks a pod to touch one. (It is also the right
   call on the merits: five near-identical test cases are easier to read a
   failure out of than one parametrised one.)
2. **`tests-green-unmodified`**, a *computed* verify gate in
   `reconcile.verify_gates`. It is in `COMPUTED_GATES`, which means it is
   recomputed from the ledger every time it is asked for and is **never**
   satisfied by an `evidence` event — a pod cannot record it, and a stale row
   cannot carry it. It asks:
   - every path in every successful `git.commit` event of this attempt is
     outside `tests/`, `__tests__/`, `*.test.*`, `*.spec.*`, `conftest.py`
     (`is_test_path`, stated separately from the detector's exclusion list
     precisely because this one is a gate and must not follow a detector tweak);
   - a `tests.run against=branch` that passed was recorded **after** the last of
     those commits — a green run from before the final commit proves nothing
     about the tree that is about to merge.

   It **fails closed**: no commit event, or a commit event with no recorded
   paths, is not proof of innocence, it is no evidence at all. Treating "nothing
   recorded" as "nothing was touched" would make the gate a no-op for exactly
   the pod that bypassed `git.commit` to get around it.

`change_classes.consolidation: { evidence: [tests-green-unmodified, build-log] }`.
`tests-red-green` is deliberately absent: a correct consolidation changes no
behaviour, so no test goes from red to green, and demanding one would push the
pod to write a test for code it is deleting.

### 14e. Worked example (corner master, 2026-09-04, 9f437f92)

`detect` over `ingest/`, `mcp/`, `client/src/` reads 21 groups in ~2s. Top of
the ranking:

| # | rank | files x lines | what |
|---|---|---|---|
| 1 | 424 | 2 x 212 (16 bodies) | `ingest/ingest/lib/campaign_scoring.py` ↔ `mcp/tools/campaign_scoring.py` — corner#1530, cross-project, `needs-human` |
| 2 | 117 | 3 x 39 | `upsert_*_pg` in `acs_demographics.py`, `amlegal_udc.py`, `municode_ldc.py` |
| 3 | 64 | 2 x 32 | `is_public_http_url` in `crawl_policy.py` ↔ `mcp/jobs/url_guard.py` — cross-project |
| 4 | 60 | 2 x 30 (2 bodies) | token counting in `mcp/llm/agent.py` ↔ `mcp/llm/json_llm.py` |
| 5 | 48 | 4 x 12 | shadcn wrapper components under `client/src/components/ui/` |

Both of the oracles the detector was written against — the 550-line
`campaign_scoring` fork and the duplicated `is_public_http_url` — are in the top
three, and the fork is first by a factor of 3.6.

### 14f. Prevention

One extra proposal per firing, `on_duplicate: ignore`, keyed
`consolidate:doc-table:<date>`: public top-level functions under
`ingest/ingest/lib/` and `mcp/tools/` whose names appear nowhere in corner's
`CLAUDE.md`. Most duplication is not a pod choosing to copy code, it is a pod
that did not know `golden_validation.scrub_nonnegative` existed — and the module
table is what it reads instead of the tree. Prevention outranks cleanup, and it
is cheaper.

## 14. `uitest` — the nightly UI suite (docs/AUTOMATIONS.md §5.4)

A cron automation that files one issue a night; the issue is picked up by
`workflows/uitest.yaml`, whose pod drives a browser against a live deployment.
No code is produced: the deliverable is a pass/fail comment plus one filed bug
per failure, with the screenshot attached.

### 14.1 Where the browser runs, and why

**In the pod. The driver is host-side.** `mcp_tools/browser_ops.py` launches
Chromium *inside* the attempt's container with `docker exec` and attaches to it
from the tool server over the Chrome DevTools Protocol
(`chromium.connect_over_cdp("http://<pod ip>:9222")`).

- The pod is where the egress policy is (`sandbox.py`). A browser on the node
  is outside it entirely and can reach prod, Postgres, MinIO and the Proxmox
  host; `pod.egress` would then be decoration.
- The pod is where Chromium already is (`deploy/pod/Dockerfile`, #137), pinned
  to corner's own `@playwright/test` version.
- The pod is the reaper. A browser leaked on the node per failed attempt
  accumulates; a container does not.

There is exactly one implementation of the tools. `session_for()` obtains a
browser two ways — `connect_over_cdp` to the pod, or `chromium.launch()` here
when the attempt has no pod (a dev box, `tests/test_browser_ops.py`) — and
every handler below it talks to the same `page` object. With
`sandbox.require: true` the no-pod path is refused rather than run on the node.

| Constant (`browser_ops.py`) | Default | Why |
|---|---|---|
| `CDP_PORT` | 9222 | one browser per pod; the port is not published, so it is reachable from the host and from nothing else |
| `CDP_READY_TIMEOUT_S` | 45 s | a cold Chromium in a 2-cpu pod; below ~30 s this flakes |
| `DEFAULT_EXPECT_TIMEOUT_S` | 15 s | a `browser.expect` with no `timeout_s` |
| `DEFAULT_NAV_TIMEOUT_S` | 45 s | Corner's first paint pulls Mapbox tiles |
| `TEXT_CAP_CHARS` | 4096 | `browser.text`; a map page's full text is tens of KB of labels |
| `VIEWPORT` | 1440x900 | fixed, so two screenshots of one screen are comparable |
| `MAX_ATTACH_BYTES` (`gitea_ops.py`) | 8 MiB | a ceiling on a mistake, not a budget |

Chrome runs `--no-sandbox` (the pod drops every capability, so Chrome's own
sandbox cannot install itself), `--disable-dev-shm-usage` (/dev/shm is 64 MB in
a container and a map page exhausts it into a blank screenshot) and
`--remote-debugging-address=0.0.0.0` (the client is across the bridge).

### 14.2 The two grants

Both are declared per workflow on the stage's pod, and both default to empty —
a workflow that says nothing gets the pod it always got.

**`pod.env`** — environment variable *names*, never values. fleetd holds the
values (`/opt/fleet/.env`); `sandbox.filter_env(env, extra_allow=...)` lets the
granted names through, and a granted name skips `ENV_DENY_SUBSTRINGS` because a
password variable is supposed to be called `…PASSWORD`. What a grant may never
override is `sandbox.ENV_NEVER` — `GITEA_TOKEN`, `FLEET_PG_URL`,
`FLEET_ADMIN_TOKEN`, `FLEET_MCP_TOKEN` — because a workflow file is editable by
a pod working this repo's own backlog, and those four are what the sandbox
exists to withhold.

The pod also never needs to *read* the value: the names reach the tool server as
`FLEET_POD_ENV`, and `browser.type` substitutes `$UITEST_PASSWORD` host-side.
The `tool.call` event records the placeholder, so the secret is not in the
ledger, the transcript or the model's context.

**`pod.egress`** — extra `host:port` endpoints. `FLEET-EGRESS` is one node-wide
chain that every pod's start flushes and rebuilds, so a grant cannot simply be
appended: the next pod's rebuild would drop it mid-run. Live grants are held in
`sandbox._POD_EGRESS` (container → address, endpoints) and re-rendered on every
rebuild, **scoped to the granting pod's own source address**, ahead of the
`private_cidrs` DROP. Sequence: apply chain → `docker run` → read the pod's
address (`docker inspect`) → register → re-apply. `stop()` unregisters and
re-applies. A grant whose address could not be read is a `SandboxError`, not a
node-wide hole.

Caveat worth knowing before the first real run: iptables resolves a *hostname*
in a rule at insert time. `app.staging.example.internal` must resolve on the
fleet node to the address the pod will actually talk to; if the node resolves it
to a public edge address instead of the lab one, replace the name with an
`ip:port` in `workflows/uitest.yaml`.

### 14.3 The originator

`originators/uitest.py`, cron `0 1 * * *` in `Config.timezone`.

- Reads `automations/ui-tests.yaml` (`params.suite`), validating ids unique,
  steps non-empty, `0 < timeout_s <= 600`.
- **Prod filter.** `params.target`'s *host* is compared with `PROD_HOSTS`
  (`params.prod_hosts` overrides). On prod, `read_only: false` scenarios are
  dropped before the pod sees them — the model is never in a position to decide
  to be helpful with somebody's campaign.
- **Dedup key** `uitest:<date>:<host>` — one run per target per day, keyed on
  the host so `…com` and `…com/` are one run. `on_duplicate: bump`: a second
  firing is a restart, and the first issue is still open and still says what to
  do.
- **Pre-flight.** `UITEST_USERNAME` / `UITEST_PASSWORD` missing from fleetd's
  environment → the issue is still filed (an invisible automation is worse than
  a noisy one) but carries `needs-human`, which is in `labels.skip`, so no pod
  is spent on a run that cannot sign in.

### 14.4 Dedup of the bugs it files

Each filed bug carries `<!-- fleet:origin uitest uitest:<scenario id> -->` and
the labels `bug, ui, source:uitest, priority:high`. Tomorrow night's pod
searches open `source:uitest` issues for that marker and comments instead of
filing. This is why scenario ids are stable identity and renaming one loses its
bug's history.

A surface that is *absent* — a renamed panel, a route that 404s — is recorded
as `skipped`, never filed. The suite is a checked-in file and the app ships
several times a day; a moved feature is a stale line in `ui-tests.yaml`.

## 14. Release validation (`release`, docs/AUTOMATIONS.md §5.5)

### What "validated" means

Prod is validated for a night when **every** stage that ran returned ok and at
least `validate.http` actually ran. A `skipped` stage is neither a pass nor a
fail: it is recorded as `skipped: true` in its `evidence` event and printed as
`skipped` in the issue comment, so a night where the UI suite and Loki were
both unavailable reads as "one check passed, two skipped" and not as "all
clear". This distinction is the whole design: the failure mode of a nightly
check is not a false alarm, it is a green light nobody earned.

`validate.http` is the floor because it is the only stage that asks prod a
question it has to think about. `/health` reports that the process is up;
every outage this automation exists for (the LLM lane going quiet, an expired
credential, a dependency that rotted) lives past `/health` and is only visible
in an authenticated `/chat` round trip whose reply has to normalise to `OK`.
An HTTP 200 carrying one of the MCP server's generic fallback strings is a
failure, not a pass — corner#1181 is the incident where it was not.

### Stage-by-stage

| stage | passes when | fails when | skips when |
|---|---|---|---|
| `validate.http` | client `/api/health` 200, MCP `/health` status ok, MCP `/health/full` with every dependency check ok, and `/chat` (Bearer) normalising to `OK` | any of those, or a chat reply matching a known fallback string | never — an unconfigured OIDC pair is a **failure** with an `unconfigured:` prefix, which parks `needs-human` |
| `validate.ui` | the queued `uitest` run was accepted | the queue refused it | the `uitest` workflow is not loaded (WP-C4), or `uitest_queue: false` |
| `validate.telemetry` | 5xx count over the window `<= telemetry_max_5xx` | count above it | `loki_url` empty, or Loki unreachable / erroring |
| `release.rollback` | the dispatched run finished `success` **and** the re-run `validate.http` passed | not armed, dispatch failed, the run failed or timed out, or the re-validation failed | `when: previous_failed` — it does not run on a clean night |

### The 5xx window

The default query is

```
sum(count_over_time(({host="corn3r-ingest", unit=~"corner-client.service|corner-mcp.service"}
  |~ "status=5[0-9][0-9]" != "/health")[30m]))
```

- **30 minutes** (`telemetry_window`), not 24 hours: the check runs at 02:30
  and its job is "is prod healthy *now*", not "was prod ever unhealthy". A
  daily window would fire on an incident that was already fixed at 14:00, and
  the fleet would roll back a good commit to undo a problem that no longer
  exists.
- **`!= "/health"`**: every uptime probe in the lab hits the health routes, and
  a 5xx from a health endpoint is already `validate.http`'s subject. Counting
  it here would turn one outage into two failures.
- **`telemetry_max_5xx: 0`**: a single unhandled 500 on a real route is a bug
  worth waking up for. Raise it per-automation if a known-noisy route makes
  that untrue; do not widen the window to hide it.

### Timeouts and polling

| knob | default | why |
|---|---|---|
| `http_timeout_s` | 30 | health endpoints answer in milliseconds; 30s only catches a hung socket |
| `chat_timeout_s` | 120 | a cold vLLM first token can take tens of seconds; the same order as `deploy-test.sh`'s 120 |
| `token_attempts` / `token_retry_s` | 3 / 5 | Authentik answers a cold client_credentials request with a 5xx often enough that one attempt rolled prod back three times (corner#893) |
| `rollback_poll_s` | 15 | the dispatched Actions run takes minutes; polling faster only burns Gitea requests |
| `rollback_timeout_s` | 1800 | corner's own deploy-prod job budget with headroom. On expiry the stage fails with the last status seen — an unfinished rollback is never reported as a finished one |

A Gitea that answers the dispatch `204` (no `return_run_details` support)
leaves no run id to poll. That is recorded as exactly that, and the re-run of
`validate.http` afterwards becomes the only evidence — which is why the
re-validation is unconditional rather than an optimisation.

### Where the mode comes from

`armed_mode` reads `cfg.automations[].params.mode` for the enabled automation
feeding this run's workflow, and nothing else. An unknown value, a disabled
automation and no automation at all all resolve to `validate`. Every other
parameter merges `DEFAULTS < automation params < stage params`; `mode` is
excluded from that merge on purpose, so a workflow file cannot arm a rollback.

## 14. `recap` — what is counted (AUTOMATIONS.md §5.3)

The originator (`src/fleet/originators/recap.py`) is deterministic and
host-side; it spends no tokens and makes no judgements. It renders one issue
body and returns one `Proposal`.

**Window.** `[now - window_h, now)` where `now` is the firing time and
`window_h` defaults to **24**, both expressed in `Config.timezone`
(`America/Denver`). The window is pinned to `now`, *not* to
`schedules.last_fired_at`: a firing missed by an outage would otherwise widen
the window silently, and a three-day recap reads exactly like a one-day recap.
A `ctx.since` older than the window start is reported as a gap instead.
Comparisons are half-open on both ends (`since <= ts < until`), so a run cannot
land in two consecutive recaps.

**Rows and their sources.**

| fact | query | rule |
|---|---|---|
| runs | `store.list_runs_window(since, until)` | `created_at` **or** `closed_at` in the window; a run open across the whole window is included, a run opened *and* closed before it is not |
| opened | `runs.created_at` in the window | |
| final state | `runs.state` (denormalized from the latest attempt) | counted only when `closed_at` is in the window |
| merged | `merge` events, `payload.run` | counted per event, so a run merged but not yet closed still counts |
| rejected | `attempt.end` events with `payload.outcome == "rejected"` | read from the event, not from `Outcome`, so it works before and after WP-B2 lands the enum member |
| park/decline reason | the **newest** `attempt.end` for that run, `payload.reason` | flattened to one line, `|` replaced, 140 chars |
| PRs | `gitea.list_pulls(repo, state="closed", limit=pr_limit)` | `merged` and `merged_at` in the window; `pr_limit` defaults to 100 per repo |
| issues | `gitea.list_issues(repo, state="all", since=window start)` | `created_at` in the window; `since` is Gitea's *updated*-since filter, a superset, so the caller re-filters |
| the recap's own paperwork | yesterday's `Fleet recap <date>` and the rolling `Daily recaps` issue | skipped: the fleet did not *find* its own recap |
| filed by the fleet | `<!-- fleet:origin <name> … -->` in the body, else a label in `ORIGINATOR_LABELS` (`ci-failure`, `source:telemetry`, `source:uitest`, `source:triage`), else a `fleet:*` label | the marker wins: it is written by the loop and cannot be applied in passing |
| questions | `store.list_open_questions()` | **not** windowed. TTL left = `ts + ttl_s - until`; `<= 0` prints `overdue` |
| tokens | `store.budget_by_tier(since, until)` | from `budget` events; `cost_usd` is printed only when some writer records it, never as a fabricated `$0.00` |
| prod health | Loki, `telemetry.loki_url` | see below |

**Caps.** `max_events` (default **2000**) bounds the `attempt.end`/`merge`
read; `pr_limit` (**100**) bounds PRs per repo; `telemetry.max_lines` (**1000**)
bounds Loki lines. Every cap that is actually hit is printed under "Gaps in
this recap" — an incomplete recap says so rather than under-reporting quietly.

**Prod health.** Three bounded queries against `telemetry.loki_url` within
`telemetry.timeout_s` (**10 s**): `sum(count_over_time(<selector> |~
"status=5\d\d"[<window>]))`, the same for
`(?i)error|traceback|exception`, and one `query_range` of the 5xx lines from
which the top route is extracted host-side (`route=`, then `path=`, then the
quoted request line). Any failure — unset URL, relay down, timeout, malformed
JSON — degrades to `telemetry: unavailable — <reason>`, and `prompts/recap.md`
requires the brief to say prod health is unknown rather than that prod was
quiet.

**Dedup.** One proposal, `key = recap:<YYYY-MM-DD>` of the window's end date,
`on_duplicate: ignore`. Firing twice on one day files one issue; the second is
`deduped` in the `originate` event.

**The one write.** `produce` is otherwise read-only, but it *ensures* the
rolling "Daily recaps" issue exists (find by title among open issues, else
create) so the body can name its number. It cannot be a `Proposal`: the loop
adds `automations[].trigger_label` to every proposal, so a rollup issue filed
that way would carry `fleet:recap` and open a run on itself every day.

**After the pod.** `notify.recap` (`src/fleet/actions/notify.py`) reads the
newest non-`fleet:outcome` comment on the issue back from Gitea — not the
pod's final message, so the alert cannot disagree with the record — and sends
its first **10** meaningful lines to `ntfy.topic_alerts`. It always returns
`ok`, because `_stage_run` parks a run whose action fails and the phone is the
delivery, not the deliverable. Then `close` (`by: author`) closes the day's
issue.

## Known gaps

## 17. `ledger.query` and `gitea.search`

Two read-only tools for report pods.

`ledger.query {name, since_hours}` — the names are exactly `runs_window`,
`attempts_window`, `questions_open`, `budget_window`, `events_counts`, looked
up in a module-level dict. There is no way to pass SQL: the statement is a
constant, the window start is a bound parameter computed host-side, and the row
limit is a module constant. `since_hours` defaults to 24, must be positive, and
is clamped to 720 (30 days). Each query returns at most 500 rows and says
`truncated` when it hit the ceiling.

`gitea.search {repo, kind, state, labels, since, limit}` — `kind` is `issues`
or `pulls` (Gitea keeps them on different endpoints; `list_pulls` was added for
this), `state` is `open`/`closed`/`all`, `since` filters on `updated_at`,
`limit` defaults to 50 and is capped at 200. `repo` defaults to the attempt's
own. It is a label/state filter, not full-text search: a pod cannot use it to
pull arbitrary repository content into its context on the strength of a string
it composed.

