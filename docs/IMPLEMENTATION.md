# fleet — implementation spec (phase 1: spine + panel + fleet-mcp)

Companion to `design/2026-09-03-v1-spec.md` (the *why*). This document is the
*what*, precise enough that an implementer with no other context can build it.
Anything not specified here is the implementer's call; record such calls in
`docs/DECISIONS.md` as one line each.

This is the historical phase-1 build specification. Its scope exclusions and
fixed schema are not a description of today's deployment. The current
[algorithm](FLEET_ALGORITHM.md), [crews](crews.md), [CI recovery](CI_RECOVERY.md),
and [model routing](MODEL_ROUTING.md) guides cover changes deployed in `985cf15`.
The [crew design](design/2026-09-09-crews-workflow-graphs.md) records requirements
and remaining limits. [Learning and recursive planning](design/2026-09-09-learning-recursive-planners.md)
defines the next proposed extension.

## 0. Scope of this pass

In: a runnable `fleetd` with the five tables, the run state machine, leases,
admission, the sentinel, a fake harness and a `dsh` harness adapter, a Gitea
client and a fake, `fleet-mcp`, the `fleet` CLI with the btop-style `watch`
TUI, tests (including the kill/resume test), CI, docs, deploy files.

Out: deploying to any LXC (the operator does that from the runbook), W2/W3/W4 pods
(W1 bugfix only; W2–W4 are later workflow files), A1, Loki shipping,
ntfy (a stub logs what it would send), any change to `agent-dispatch`.

Stack: Python ≥ 3.12, `uv`, `asyncpg`, `httpx`, `pydantic` v2, `pyyaml`,
`mcp` (official Python SDK, stdio transport), `click`, stdlib `curses`.
Lint: `ruff` (line length 120). Tests: `pytest` + `pytest-asyncio`.

## 1. Repository layout

```
fleet/
  pyproject.toml            # package "fleet"; scripts: fleet, fleetd, fleet-mcp
  config.example.yaml
  src/fleet/
    __init__.py
    config.py               # load + validate config.yaml (pydantic models)
    model.py                # enums + dataclasses shared everywhere
    db/schema.sql           # DDL, idempotent (CREATE ... IF NOT EXISTS)
    db/migrate.py           # apply schema.sql; `fleet db migrate`
    store.py                # Store: all SQL lives here, nothing else touches asyncpg
    lease.py                # acquire / heartbeat / expire / release
    admit.py                # admission checks → Admission(ok, reason, reservation)
    failure.py              # classify(exc | result) → FailureClass
    fences.py               # the one fence matcher: root-anchored globs (sentinel + fleet-mcp)
    sentinel.py             # per-attempt guard: policy, fence, closes-strip, heartbeat, evidence
    reconcile.py            # the loop; one tick = one pass over the world
    gitea.py                # GiteaClient (httpx) + FakeGitea (in-memory)
    harness/base.py         # Harness protocol + HarnessResult
    harness/fake.py         # scripted harness for tests
    harness/dsh.py          # runs dsh --profile headless in a per-attempt DSH_HOME
    mcp_server.py           # fleet-mcp: tools, allowlist enforcement, evidence recording
    probe.py                # one-token model probe; disk probe
    notify.py               # ntfy stub (logs)
    daemon.py               # fleetd entrypoint: migrate, loop, signal handling
    cli/__init__.py         # click group `fleet`
    cli/status.py           # fleet status
    cli/tui.py              # fleet watch (curses)
    cli/actions.py          # answer eject pause caps route held digest
    cli/render.py           # bars, sparklines, block graphs, frames (pure functions, tested)
  tests/
    conftest.py             # ephemeral Postgres fixture (pg_ctl) unless FLEET_TEST_PG_URL
    test_store.py test_lease.py test_admit.py test_failure.py test_sentinel.py
    test_reconcile.py test_kill_resume.py test_mcp.py test_cli_render.py test_gitea_fake.py
  deploy/
    fleetd.service fleet-mcp.md pct-create.md
  docs/
    design/...  IMPLEMENTATION.md  FLEET_ALGORITHM.md  RUNBOOK.md  DECISIONS.md
  .gitea/workflows/ci.yml
```

## 2. Data model

### 2.1 Enums (`model.py`)

```
State        = queued | admitted | running | needs_answer | verifying | pushed
             | ci_wait | review | merged | done | parked | declined | escalated
FailureClass = infra | harness | model | task        # NULL when no failure
Outcome      = done | declined | partial | needs_answer | error | interrupted   # closed vocabulary
Verdict      = approved | held | advisory
Tier         = ic | review | human                   # cost column, not a hierarchy
EventKind    = run.start | run.end | attempt.start | attempt.end | tool.call | evidence
             | question | answer | verdict | push | ci | merge | budget | lease | route | policy | failure
```

### 2.2 DDL (`db/schema.sql`) — authoritative

```sql
CREATE SCHEMA IF NOT EXISTS fleet;

CREATE TABLE IF NOT EXISTS fleet.models (
  name          text PRIMARY KEY,           -- one row PER DEPLOYMENT, e.g. Qwen3.8-27B-FP8@a
  group_name    text,                       -- logical model, e.g. Qwen3.8-27B-FP8; admission spreads across rows of a group
  endpoint      text NOT NULL,              -- base URL the pod will call (pinned per attempt at lease)
  tier          text NOT NULL,              -- ic | review
  ctx_tokens    integer NOT NULL,           -- window
  caps          text[] NOT NULL DEFAULT '{}',   -- vision, tools, ...
  probe_ok      boolean,
  probed_at     timestamptz
);

CREATE TABLE IF NOT EXISTS fleet.routes (
  id            bigserial PRIMARY KEY,
  repo          text NOT NULL,
  issue         integer NOT NULL,
  labels_seen   jsonb NOT NULL,             -- the label set that produced this row
  workflow      text NOT NULL,              -- bugfix | bugbash | review | triage
  change_class  text NOT NULL,              -- code-shaped | risky-diff | ui | human-only
  risk          text[] NOT NULL DEFAULT '{}',
  owner         text NOT NULL,              -- agent | human
  required_evidence text[] NOT NULL,        -- tests-red-green, build-log, screenshot, review-rationale
  decided_by    text NOT NULL,              -- triage:<model> | human:<login>
  created_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (repo, issue)                      -- written once; a human correction UPDATEs it
);

CREATE TABLE IF NOT EXISTS fleet.runs (
  id            text PRIMARY KEY,           -- 4-hex short id, e.g. 7f3a (collision → regenerate)
  repo          text NOT NULL,
  issue         integer NOT NULL,
  workflow      text NOT NULL,
  name          text NOT NULL,              -- hyphen slug from the issue title, ≤ 40 chars, e.g. dead-package-report-button
  route_id      bigint REFERENCES fleet.routes(id),
  state         text NOT NULL,              -- mirrors the latest attempt's state; done/parked/declined/escalated terminal
  created_at    timestamptz NOT NULL DEFAULT now(),
  closed_at     timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS runs_open_per_issue
  ON fleet.runs (repo, issue) WHERE closed_at IS NULL;   -- one open run per issue

CREATE TABLE IF NOT EXISTS fleet.attempts (
  id            text PRIMARY KEY,           -- run_id + '.' + n, e.g. 7f3a.2
  run_id        text NOT NULL REFERENCES fleet.runs(id),
  n             integer NOT NULL,
  state         text NOT NULL,
  failure_class text,                       -- infra | harness | model | task | NULL
  outcome       text,                       -- closed vocabulary or NULL while running
  reason        text,                       -- ≤ 500 chars, human-readable
  node          text,
  branch        text,
  harness       text,                       -- fake | dsh | claude-code
  model_name    text,                       -- copied from fleet.models at lease time
  model_endpoint text,
  ctx_reserve   integer,                    -- KV tokens reserved for this attempt (incl. subagent headroom)
  prompt_version text,                      -- merit ledger key (phase 2)
  effort        text,                       -- merit ledger key (phase 2): reasoning effort / thinking budget label
  area          text,                       -- merit ledger key (phase 2): repo area, from labels or files touched
  lease_expires timestamptz,                -- NULL when not leased
  policy        jsonb NOT NULL DEFAULT '{}',-- {paused, tools[], egress[], tier_ceiling, stall_s, wall_s, tokens}
  tokens_in     bigint NOT NULL DEFAULT 0,
  tokens_out    bigint NOT NULL DEFAULT 0,
  tokens_cache  bigint NOT NULL DEFAULT 0,
  wall_s        integer NOT NULL DEFAULT 0,
  started_at    timestamptz,
  ended_at      timestamptz,
  UNIQUE (run_id, n)
);
-- two pods on one branch is impossible:
CREATE UNIQUE INDEX IF NOT EXISTS attempts_active_branch
  ON fleet.attempts (branch) WHERE state IN ('running','needs_answer','verifying') AND branch IS NOT NULL;

CREATE TABLE IF NOT EXISTS fleet.events (
  id            bigserial PRIMARY KEY,
  attempt_id    text REFERENCES fleet.attempts(id),   -- NULL for daemon-level events
  ts            timestamptz NOT NULL DEFAULT now(),
  kind          text NOT NULL,
  payload       jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS events_attempt_ts ON fleet.events (attempt_id, ts);
CREATE INDEX IF NOT EXISTS events_kind_ts ON fleet.events (kind, ts);

CREATE TABLE IF NOT EXISTS fleet.claims (
  id            bigserial PRIMARY KEY,
  attempt_id    text NOT NULL REFERENCES fleet.attempts(id),
  repo          text NOT NULL,
  path_glob     text NOT NULL,
  note          text,
  contested     boolean NOT NULL DEFAULT false,
  created_at    timestamptz NOT NULL DEFAULT now(),
  released_at   timestamptz
);
CREATE INDEX IF NOT EXISTS claims_active ON fleet.claims (repo) WHERE released_at IS NULL;

-- questions are events: kind='question' with payload {qid, class, summary, options[], ttl_s, answered:false}
-- answers are events: kind='answer' with payload {qid, answer, by}
-- the daemon-wide pause switch is a row in a tiny kv table:
CREATE TABLE IF NOT EXISTS fleet.kv (key text PRIMARY KEY, value jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());
```

Rules: `store.py` is the only module that writes SQL. Every state change writes
an event in the same transaction. `runs.state` is denormalized from the latest
attempt for cheap listing.

## 3. State machine (`reconcile.py` + `sentinel.py`)

```
queued ──admit ok──▶ admitted ──lease──▶ running
running ──ask()──▶ needs_answer ──answer──▶ running          (same attempt, lease held)
running ──harness done──▶ verifying ──gates ok──▶ pushed ──▶ ci_wait ──green──▶ review
review ──approved──▶ merged ──smoke ok──▶ done
review ──held (n<2)──▶ new attempt (n+1) queued with hold comment as input
review ──held (3rd) | advisory──▶ parked (label review:held / review:advisory)
verifying ──gates fail──▶ new attempt (n+1) queued (never pushes)          [counts as attempt]
ci_wait ──red──▶ new attempt (n+1) queued                                  [counts as attempt]
running ──outcome declined──▶ declined (terminal)
running ──outcome partial──▶ verifying (PR opened as refs #N, children filed)
any ──failure_class infra|harness──▶ retry SAME n after backoff              [never counts]
any ──failure_class model|task and n == max──▶ parked
any ──fingerprint seen twice──▶ parked
any ──lease expired──▶ re-queued at SAME n (attempt state reset to queued, branch kept)
any ──eject──▶ declined (reason recorded, workspace kept 24h)
any ──question ttl expired──▶ parked (fallback=park) | declined (fallback=decline)
```

Attempt counting: `n` increments only on `task`/`model` failures, verify
failures, CI red, and holds. `infra`/`harness` failures and lease expiry retry
the same `n`. Fingerprint = sha1 of (failure_class, first 200 chars of
normalized error). Seen twice for one run → parked with the fingerprint in
`reason`.

Admission (`admit.py`) returns `Admission(ok, reason, ctx_reserve)` after, in
order: daemon not paused (`kv.paused`), issue has a route row with
`owner=agent`, no skip label (`config.labels.skip`), no other open run for the
issue, no open PR by the agent for the issue unless continuing, model probe ok
(1-token completion against the leased model, cached `probe_interval_s`),
disk below `disk_max`, KV reservation fits (`sum(ctx_reserve of leased
attempts on that model) + reserve ≤ kv_pool_tokens`), daily budget not
exhausted. Any check whose *lookup* fails → `ok=False, reason="lookup failed: …"`
(withhold, never grant), and the attempt stays `queued`.

Lease (`lease.py`): `acquire(attempt, node, ttl_s)` sets `lease_expires`;
`heartbeat()` extends it; the sentinel heartbeats every `ttl_s/3` while the
harness runs. The reconcile tick re-queues any leased attempt whose
`lease_expires < now()`.

### 3b. Deployment pinning and drain

- **Attempt → deployment pin, spread on admission.** Each vLLM deployment is
  its own `fleet.models` row (`Qwen3.8-27B-FP8@a` → :8001 on 102, `@b` →
  :8002 on 103, same `group_name`). Admission picks the deployment with the
  least KV reserved (`store.kv_reserved`) for a NEW attempt and copies its
  endpoint into the lease; every turn of that attempt hits the same
  deployment, keeping its prefix cache warm. A retry at the same `n` keeps the
  pin while it probes ok. Never route a running attempt through a LiteLLM
  model group: proven 2026-09-03 that the group does not spread this workload
  (after every LiteLLM restart the whole dsh population lands on ONE
  deployment and stays there; simple-shuffle, least-busy and pre-call-check
  made no difference, while short synthetic probes do spread). LiteLLM is
  failover only.
- **Drain before restart.** `fleet pause --all --drain` sets `kv.draining`:
  admissions stop and running attempts continue until a lease boundary or
  `drain_timeout_s` (default 600), then `fleetd` exits; SIGTERM does the same.
  A config restart never kills a run mid-flight (a dispatcher restart killed
  #1337 mid-run on 2026-09-03). SIGKILL remains the hard path the kill/resume
  test covers.

## 4. Sentinel (`sentinel.py`)

Runs in the daemon process around each harness invocation (v1 has one node).
Responsibilities, each an event:

1. Build the **context pack**: issue title/body, all comments (chronological),
   the route row, prior attempts (n, outcome, reason, head SHA), evidence so
   far, the hold comment if any. Written to `<workdir>/CONTEXT.md`.
2. Provision the **workspace**: clone `repo` at depth 50; if
   `origin/<branch>` exists check it out (continue), else create the branch
   from default. Branch name `fix/issue-<N>-<slug>`.
3. Provision a **per-attempt DSH_HOME** with `settings.yaml` generated from the
   lease's `{endpoint, model}` (never a literal model name from config).
4. **Policy**: re-read `attempts.policy` before every tool call served by
   fleet-mcp (`paused` → stop after the current call; `tools` allowlist;
   `tier_ceiling`; `stall_s`, `wall_s`, `tokens`). Enforce wall/tokens/stall
   → outcome `error`, failure_class `harness` (stall) or `task` (budget).
5. **Fence**: any write under the attempt's fences → tool error to the harness
   and an event (carrying the matched pattern); the attempt continues (the agent
   may decline). A second fence trip in one attempt → `declined` with reason
   `forbidden_path`. The list is `fences.default` + `fences.by_repo[<repo>]`,
   resolved by `Config.fences_for(repo)` and matched by `fleet/fences.py`:
   a pattern containing a `/` (trailing included) is **root-anchored**, one
   without is a basename glob at any depth, `**/` un-anchors. It reaches the pod
   as `FLEET_FENCES` and is listed in `CONTEXT.md` before the pod writes
   anything, so it is never discovered by tripping it.
6. **Closes-strip**: on push, rewrite commit subject/body and the PR title/body
   replacing `(close|closes|closed|fix|fixes|fixed|resolve|resolves|resolved) #N`
   with `refs #N`.
7. **Evidence**: `tests.run` records `tests-red-green` only when a run against
   the base tree failed and the run against the branch passes; `build.run`
   records `build-log`; `browser.screenshot` records `screenshot`. Stored as
   events kind=`evidence` with `{type, ok, artifact_path}`.
8. **Failure classification** (`failure.py`): exit code < 0 or SIGTERM →
   `interrupted`/`infra`; clone/network/disk/HTTP 5xx from model plane →
   `infra`; harness crashed before first model call, or zero tokens with
   duration > 20s **and nothing produced** (no final message, no commits, no
   push, no PR, no evidence) → `harness`; model 4xx (context length, bad
   request) → `model`; harness ran, produced no commits, no DECLINED marker →
   `task` (no_changes). A harness that exited 0 with a final message or any
   work to show is never a harness failure, whatever its token count says.

## 5. Harness protocol (`harness/base.py`)

```python
class HarnessResult(BaseModel):
    outcome: Outcome
    summary: str = ""
    tokens_in: int = 0; tokens_out: int = 0; tokens_cache: int = 0
    exit_code: int | None = None
    session_log: str | None = None      # path

class Harness(Protocol):
    name: str
    async def run(self, *, workdir: Path, task_path: Path, dsh_home: Path | None,
                  model: ModelRef, mcp_cmd: list[str], limits: Limits,
                  on_heartbeat: Callable[[], Awaitable[None]]) -> HarnessResult: ...
```

`FakeHarness` is scripted: a list of steps such as `("tool", "git.commit", {...})`,
`("sleep", 2.0)`, `("ask", {...})`, `("exit", outcome)`; it drives fleet-mcp
over stdio exactly like a real harness would, so the sentinel path is tested
for real. `DshHarness` runs
`node <dsh> --profile headless "<task>"` with `DSH_HOME` and
`DSH_PERMISSION_MODE=danger-full-access` (the stream idle window is *not* an env
var — it is `streamIdleTimeoutMs` in the generated `settings.yaml` provider
block; see §4 and cornerstone/fleet#18), parses the final message for
`**DECLINED:**`/`DECLINED:` and `PARTIAL:` markers, and reads token usage from
the session log when present (else zeros).

## 6. fleet-mcp (`mcp_server.py`)

Stdio MCP server started per attempt with `FLEET_ATTEMPT_ID`, `FLEET_WORKDIR`,
`FLEET_PG_URL` in env. Tools (names are the allowlist keys in `policy.tools`):

| tool | args | effect |
|---|---|---|
| `git.status` | — | porcelain status |
| `git.diff` | `paths?` | diff vs base |
| `git.commit` | `message, paths?` | fence check → commit (closes-strip on message) |
| `git.push` | — | closes-strip on all unpushed commits; push branch; event `push` |
| `gitea.comment` | `body` | comment on the issue (marker `<!-- fleet:run=<id> -->`) |
| `gitea.label` | `add?, remove?` | labels on the issue |
| `gitea.pr.open` | `title, body` | open or update the PR for the branch (409 → PATCH body); closes-strip |
| `gitea.issue.create` | `title, body, labels?, not_duplicate_of?, reason?` | refuses likely duplicates among open issues and those closed within 7d (`fleet.issue_dedup`: error line, title Jaccard, 24h `ci-failure` incident); override needs every candidate in `not_duplicate_of` plus a `reason`, recorded in a body footer and on the event; adds `from:agent`; rate limit 5/attempt |
| `ci.status` | — | combined status for the branch head (skipped = ok) |
| `tests.run` | `cmd, against: base|branch` | runs, records evidence when red-then-green observed |
| `build.run` | `cmd` | runs, records `build-log` |
| `browser.screenshot` | `url, path` | Playwright if installed, else tool error `unavailable` |
| `ask` | `summary, options[], class` | writes question event; returns `{qid}`; sentinel moves attempt to needs_answer and blocks the tool until answered or TTL |
| `eject` | `reason` | outcome declined; returns and the harness is expected to exit |
| `partial` | `done, remaining[]` | marks outcome partial; files children (via issue.create) |
| `request_approval` | `class, draft` | question of kind permission; same blocking semantics as ask |
| `claim` | `paths[] (globs), note` | register intent to edit; returns conflicts = other ACTIVE claims overlapping any glob (same repo). Does not block — the agent reads and decides; a claim over an active foreign claim is recorded with `contested: true` |
| `release` | `paths[]?` | release own claims (all when omitted); automatic at attempt end |
| `claims` | `repo?` | all active claims with attempt id, run name, note, age — "read other pods' claims before editing" |
| `announce` | `text, kind: changing|done|blocked|outcome` | broadcast to the pod inbox; event `announce`; also mirrored as a short Gitea comment on the issue when kind is `outcome` |
| `inbox` | `since?` | announces + contested-claim notices addressed to this attempt's repo since the cursor |

Every call: check `policy.paused` and `tools` allowlist → on deny, return an
MCP tool error `denied: <tool> not in policy` (not an exception that kills the
server); write event `tool.call` with `{tool, ok, ms, error?}`.

### 6a. Pod-to-pod messaging (requirement, 2026-09-03)

Pods coordinate through the ledger, not sockets: `claim`/`release`/`claims`
give a pod a way to say "I am changing X" and to read what others are
changing before it edits; `announce`/`inbox` carry "done / blocked / outcome".
The merge step's overlapping-file hold and the reconcile loop both read the
same `claims` table, so a contested claim is visible in `fleet watch` (pods
pane shows `⚑ contested` and the detail view lists the other pod). Claims are
released automatically when the attempt ends. Two runs editing one config file
at once (the 2026-09-03 incident) becomes a contested claim both agents see.

## 6b. HTTP API and `fleet.example.internal`

`fleetd` serves HTTP on `:8300` (config `api.port`) from the same process
(`api.py`, FastAPI-free: `aiohttp` or stdlib `http.server` on a thread is
acceptable; pick the lighter one and record it). Traefik-il routes
`fleet.example.internal` → `<fleet CT>:8300`, tailnet-only, no SSO in phase 1;
DNS is an AdGuard rewrite like the other bare `example.internal` names (infra
repo; the operator applies). Read endpoints need no token; write endpoints require
`Authorization: Bearer <FLEET_ADMIN_TOKEN>` (from `.env`).

```
GET  /healthz                 → {"ok": true, "daemon": "up", "tick_age_s": n}
GET  /api/status              → exactly the dict `store.stats_for_watch()` returns (the TUI's data)
GET  /api/attempts?state=…    → list
GET  /api/attempts/{id}       → attempt + its events (last 200)
GET  /api/events?kind=&since=&limit=
GET  /api/questions           → open questions
POST /api/questions/{qid}/answer   {answer, by}
POST /api/attempts/{id}/eject      {reason, by}
POST /api/attempts/{id}/policy     {paused?, tools?, tier_ceiling?, ...}  (merge into policy jsonb)
POST /api/pause  /api/resume       {by}          (kv.paused)
POST /api/routes/{repo}/{issue}    {owner, workflow?, change_class?, by}
```

The `fleet` CLI is **HTTP-first**: `FLEET_URL` (default
`https://fleet.example.internal`) → the API; `--pg`/`FLEET_PG_URL` → direct
store, used on the CT itself and in tests. `fleet status --json` prints
`/api/status` plus `healthz`. One client module `cli/client.py` with the two
backends behind one interface so the TUI does not care.

## 7. CLI (`cli/`)

`fleet` (click group; reads `FLEET_PG_URL` or `--pg`):

- `status` — one screen, no curses: header + pods block + questions + held.
- `watch [--refresh 5]` — curses TUI. Panes and keys exactly as the canvas
  board "v1 · control panel (fleet watch)": header; **fleet** (counts,
  throughput funnel, tokens/min block graph over 105 min, pods/queue
  sparklines, failures by class, 24h heat strips merged/infra); **model plane**
  (per model: KV used / pool, seqs, room at 262K/128K; probe status; budgets
  with burn tick); **pods** tiles (one per non-terminal attempt: wall bar, tok
  bar, tool-call sparkline, last event); **events** (last 10); **questions**;
  **held · parked**. Keys: `j/k` select, `⏎` detail, `t` transcript (tail
  session log), `a` questions list (title + first sentence a question; `⏎`
  opens one whole, `1-9` answers by option, Esc back to the list), `e` eject,
  `x` pause attempt, `C` caps editor,
  `P` pause all, `r` refresh, `?` help, `q`. GPU util is *not* in v1 (no ssh);
  the pane shows KV/seqs computed from leases and `models`.
- **Row mode** (default for the pods pane when > 6 attempts, toggled with `v`):
  one line per attempt in the shape of a process list —
  `● dead-package-report-button   Running tests.run against branch…   12m 23s · ↓ 135.6k`
  i.e. status bullet (● running, ○ waiting/queued, ◌ needs_answer, ✕ parked), the run
  `name`, the current activity (latest `tool.call`/`evidence`/`question` event
  rendered as a short verb phrase, ellipsised to fit), elapsed, and tokens so far.
  Tiles remain the detail-rich mode. `fleet status` uses row mode.
- `questions`/`q` (the list; `q QID` one whole; `--all`) · `answer QID <option|text>`
  · `eject RUN "why"` · `pause RUN|--all` ·
  `resume RUN|--all` · `caps RUN [+tool] [-tool]` · `route ISSUE --to agent|human`
  · `held` · `digest` (prints what the 07:00 issue would say) · `db migrate`
- `graph [--repo R] [--all] [--dot] [--json] [--width N]` — the fleet as a tree
  (§12c): `node → model → pod → files · PR · question`, with child issues and
  contested files underneath. `--all` also draws attempts that ended in the
  last 24h; `--dot` emits DOT for `dot -Tsvg`. Renderer in `cli/graph.py`, pure
  like `cli/render.py`; data from one read endpoint, `GET /api/graph`.

Every action writes an event with `{by: $USER}`.

**One tool, one name (the operator, 2026-09-03).** The operator types `fleet` and
nothing else; `fleetd` is only the process name. `scripts/agentctl` in corner
is retired once `fleet` covers its surface: `status`, `watch`, `follow RUN`
(tail the harness session log), `jobs`/`job` (→ `fleet runs` / `fleet run ID`),
`logs` (→ `fleet logs`, journal of fleetd via the API), `fix ISSUE` (→ `fleet
run --issue N`, enqueue a run by hand), `cancel` (→ `eject`), `pause`/`resume`,
and `gpu up|down N` (start/stop the borrowable vLLM instance; Mac-side ssh in
v1). Until each verb exists in `fleet`, agentctl stays; then it is deleted. Rendering primitives in
`cli/render.py` are pure functions with tests (bar, spark, block graph, heat,
frame composition, width discipline: no line exceeds the frame).

## 8. Config (`config.example.yaml`)

```yaml
pg_url: postgresql://fleet@localhost:5432/fleet
node: { name: fleet-1, disk_max: 0.8, workdir: /var/lib/fleet/work, keep_workspaces: 3 }
# `token_env` names the variable holding the *author* bot's token; `reviewer_token_env`
# names the one holding the approver's. They must be two different Gitea accounts:
# protected branches require an approval from a whitelisted approver, and Gitea
# refuses to let a PR's author approve it. With no reviewer token the fleet still
# reviews, but Gitea answers the merge 405 "Does not have enough approvals" (#247).
# `merger_token_env` names a third account's: a protected branch may also carry a
# merge whitelist (`enable_merge_whitelist`), which the author bot is not on, and
# then the merge is answered 405 "User not allowed to merge PR". Unset means
# "merge as the author", which is right for any repo with no merge whitelist.
gitea:
  url: https://git.example.internal
  token_env: GITEA_TOKEN
  bot_login: claude-bot
  reviewer_token_env: FLEET_REVIEWER_TOKEN
  reviewer_login: pr-review-prep-agent
  merger_token_env: FLEET_MERGER_TOKEN
  merger_login: pr-merge-agent
repos: [cornerstone/corner, cornerstone/bugfix-testbed]
model_plane:
  kv_pool_tokens: { Qwen3.8-27B-FP8: 3160000 }     # 2 × 1.58M; per model group
  max_seqs: 256
  ctx_reserve: { triage: 131072, fix: 262144, review: 262144 }
  subagent_headroom: 4          # one job is not one sequence: reserve ctx_reserve × (1 + headroom) seqs/KV; cap harness subagents at this
  probe_interval_s: 120
models:
  ic: Qwen3.8-27B-FP8
  review: claude-opus-5
harness:
  ic: dsh
  review: claude-code                                # critic harness; falls back to dsh + critic prompt when unavailable (v1)
  # stream_idle_ms goes into the generated settings.yaml provider block (dsh reads no
  # DSH_STREAM_IDLE_MS env var); template_home is the shared DSH_HOME every per-attempt
  # home is copied from — deploy/bootstrap-ct.sh builds it, the sentinel only reads it.
  dsh:
    bin: /opt/fleet/dsh/node_modules/.bin/dsh
    node: /usr/local/node-22/bin/node
    stream_idle_ms: 1800000
    template_home: /opt/fleet/dsh-home-template
# Paths no pod may write to. A pattern that contains a `/` — the trailing one counts —
# is ROOT-ANCHORED: `fleet/` fences a top-level `fleet/` and never `src/fleet/**` (#102).
# A pattern with no `/` is a basename glob matched at any depth (`.env*` catches
# `client/.env.local`); prefix with `**/` to un-anchor a path (`**/node_modules/`).
# Matching is case-insensitive. `by_repo` ADDS to `default` for that repo — it never
# replaces it, so no per-repo line can unfence a secret. A flat `fences: [...]` list
# still loads and means `default`.
fences:
  default: [".env*", "onto/migrations/", ".gitea/workflows/", "fleet/"]
  by_repo:
    # The fleet's own repo: its deployed config and unit files stay fenced, its
    # sources do not — a pod working this backlog has to be able to edit src/fleet.
    cornerstone/fleet: ["deploy/", "config*.yaml"]
labels:
  trigger: [bug]
  skip: [ui, status:icebox, blocked, needs-human, wontfix]
  risk: [ui, external-api, geometry, invariant, precedence, migration, security, money, pii]
change_classes:
  code-shaped: { evidence: [tests-red-green, build-log] }
  risky-diff:  { evidence: [tests-red-green, build-log, review-rationale] }
  ui:          { evidence: [screenshot], owner: human }
  human-only:  { risk: [migration, security, money, pii], owner: human }
budgets:
  day: { ic_tokens: 40000000, review_tokens: 6000000 }
  per_run: { tokens: 2000000, wall_s: 1800, attempts: 3 }
questions: { human_ttl_s: 14400, min_ttl_s: 600, fallback: park }
lease: { ttl_s: 90 }
drain_timeout_s: 600                                # SIGTERM: stop admitting, wait this long for running attempts
tick_s: 10
ntfy: { topic_alerts: example-alerts, topic_questions: example-questions, enabled: false }
```

## 8b. Workflows are templates (`workflows/*.yaml`)

The loop executes a declared stage list; it does not hard-code W1. Each
workflow is a YAML file loaded at startup (JSON accepted too — same schema):

```yaml
# workflows/bugfix.yaml
name: bugfix
trigger: { labels: [bug] }         # selects this workflow; cannot widen labels.trigger
stages:
  - id: triage    ; pod: { harness: rules }                       # v1: label rules, no model
  - id: fix       ; pod: { harness: ${harness.ic}, model: ${models.ic}, tools: [git.*, gitea.comment, gitea.pr.open, tests.run, build.run, ask, eject, partial, claim, release, claims, announce, inbox] }
                    attempts: 3
                    prompt: prompts/fix.md
  - id: verify    ; gates: [lint, tests, build, tests-red-green]
  - id: push
  - id: ci        ; wait: combined_status
  - id: review    ; pod: { harness: ${harness.review}, model: ${models.review}, prompt: prompts/critic.md, tools: [git.diff, git.status, tests.run, gitea.comment] , read_only: true }
                    independent_of: fix                             # must differ in model OR prompt_version from the fix pod's configuration
                    verdicts: { approved: merge, held: fix, advisory: park }
                    max_holds: 2
  - id: merge     ; requires: [approved, ci_green, no_overlap, evidence_complete]
  - id: smoke     ; run: staging_smoke
  - id: close     ; by: author       # the fix run posts the outcome comment and closes the issue; the loop does it on its behalf if the pod is gone
```

`WorkflowSpec` (pydantic) validates the file; `${…}` resolve against config.
Adding W2–W4 later is adding files, not code. `fleet workflows` lists what is
loaded and validates it.

**Independent critic (the operator, 2026-09-03).** Every code-producing workflow has
a `review` stage that spawns a separate pod — the code critic — whose
configuration differs from the author's in model or prompt version (checked
mechanically; a same-configuration review is recorded as `advisory` and does
not gate). The critic runs read-only against the PR branch with the diff, the
issue, the route's required evidence, and the evidence events, and returns
`approved | held (with reasons) | advisory`. The author run "follows it to
close": a hold re-enqueues the author at n+1 with the critic's comment as
input, up to `max_holds`; approval → merge → smoke → the author posts the
outcome and the issue closes. Nothing closes without one independent review.
v1 default critic: `models.review` (Opus via OAuth, `claude-code` harness);
when its probe fails, fall back to the local model with `prompts/critic.md`
— independent by prompt version, so it still gates.

## 9. Reconcile loop (`reconcile.py`)

One tick every `tick_s` (default 10), all steps idempotent:

1. **Label diff** — for each repo, list open issues with any trigger label.
   `config.labels.trigger` is **authoritative**: only a label listed there may
   start a run. A workflow's own `trigger.labels` selects *which* workflow a
   triggered label routes to (and must be a subset of the config list, or the
   workflow is skipped with a startup warning) — the two lists are not unioned,
   because that made `labels.trigger: [fleet]` shadow mode pick up `bug` issues
   anyway.
   compare each issue's label set with `routes.labels_seen`/a `kv` cache;
   issues whose set changed and have no route → create `queued` run with a
   *triage* attempt (v1 triage = rule-based: risk labels → change class; no
   model call). Human relabel → update the route row (`decided_by=human:*`).
2. **Expire leases** — re-queue at same `n`.
3. **Admit** — for each `queued` attempt, `admit()`; ok → `admitted` → lease →
   start the harness task (asyncio task in-process; the DB is the truth, the
   task is disposable).
4. **Questions** — expire past TTL per `fallback`.
5. **Post-harness** — on `HarnessResult`: classify, write outcome/failure,
   run verify gates for `done|partial`, push, open PR, `ci_wait`.
6. **CI** — poll combined status for `ci_wait` attempts, gated to
   `ci.required_contexts` or (default) every context whose job the Actions run
   did not mark `skipped` (a Gitea-skipped job stays `pending` forever, #111);
   green → `review`:
   spawn the critic pod per the workflow's `review` stage (§8b); its verdict
   drives merge / re-enqueue / park and is written as label + marker comment;
   red → next attempt; still pending/unknown past `ci.wait_deadline_s` → park
   "CI never reported".
7. **Budgets** — compute today's tokens by tier; write `budget` event when
   crossing 80% and 100%.

`fleetd` = migrate → loop until SIGTERM; on SIGTERM cancel tasks (attempts
stay `running` with a lease that will expire → re-queued at same `n`).

## 10. Tests and acceptance

`tests/conftest.py`: if `FLEET_TEST_PG_URL` unset, `initdb` into a tmpdir,
`pg_ctl start` on a free port, create db `fleet`, yield URL, stop. Both
`/opt/homebrew/opt/postgresql@16/bin` and `/usr/lib/postgresql/*/bin` are
searched; skip with a clear message if neither exists.

Acceptance (all automated):
1. `fleet db migrate` twice is idempotent.
2. Label diff creates exactly one run per issue; a second tick creates none.
3. Admission withholds when the probe lookup raises (not when it returns false only).
4. Two attempts cannot be active on one branch (unique index; second insert fails and is handled).
5. FakeHarness W1 happy path: queued → … → ci_wait (FakeGitea reports green) → review(advisory) → parked with `review:advisory` label on the fake issue and a marker comment.
6. **Kill/resume**: start fleetd as a subprocess against the test DB with a FakeHarness that sleeps 30s; SIGKILL fleetd mid-run; restart; assert the same attempt `n` resumes after lease expiry, the branch is reused, and no second attempt row exists.
7. `infra` failure (FakeHarness raises ConnectionError) retries same `n` after backoff; `task` failure increments `n`; 3rd `task` failure parks; same fingerprint twice parks.
8. fleet-mcp denies a tool not in `policy.tools` and records the event; flipping `policy.paused` mid-run stops after the current call.
9. Closes-strip: a commit message `fixes #12` arrives on the fake remote as `refs #12`.
10. `ask` blocks the tool, attempt shows `needs_answer`, `fleet answer` resumes it.
11. `cli/render.py`: every composed frame line has width == frame width; no ANSI leak.
12. `ruff check` clean; `pytest` green locally and in CI.

## 11. CI (`.gitea/workflows/ci.yml`)

One job `fleet-ci` on `runs-on: linux`, container `ghcr.io/astral-sh/uv:python3.12-bookworm`:
apt-get install `postgresql` (any 15+), `uv sync --extra dev`, `uv run ruff check`, `uv run pytest -q`.
The conftest starts its own cluster, so no service container is needed.

## 11b. Deployment pipeline

Simple, gated, reversible. `.gitea/workflows/deploy.yml`, triggered on push to
`master` after `fleet-ci` succeeds (`needs: fleet-ci`):

1. `ssh hypervisor-host "pct exec <FLEET_CTID> -- bash -lc 'cd /opt/fleet && git fetch -q && git checkout -q <sha> && uv sync -q && uv run fleet db migrate && systemctl restart fleetd'"`
2. Smoke: `pct exec … -- uv run fleet status --json` must return `{"ok": true, "daemon": "up", ...}` within 60 s, and `fleet-mcp --selftest` must exit 0.
3. On failure: `git checkout -q <last-good>` + restart, post the failure to ntfy `example-alerts` (when enabled) and to a pinned Gitea issue `deploy log`; exit non-zero.
4. On success: write `<sha>` to `/opt/fleet/.last-good-sha`.

Secrets: `FLEET_CTID`, `FLEET_SSH_KEY` (runner → hypervisor-host), stored as Gitea
Actions secrets on the repo. No staging tier: fleet has one node, and the
kill/resume test plus the smoke are the gate. `fleet status --json` and
`fleet-mcp --selftest` are therefore part of WP4/WP3 scope.

## 12. Deployment target (decision)

**New LXC on `hypervisor-host`, app VLAN, hostname `fleet`.** Not 101. Reasons: 101
(services VLAN, hostname still `openhands`) reaches the model plane only through the
single router pinhole to LiteLLM :4000, which is where the concurrency ceiling
of 2 came from; a app VLAN container reaches vLLM :8001/:8002 and LiteLLM
directly and reaches Gitea/traefik like the prod LXC does. `agent-dispatch`
stays on 101 untouched until cutover, then 101 is retired (or renamed
`dispatch-legacy`). `deploy/pct-create.md` carries the recipe (unprivileged,
`onboot=1`, 4 vCPU, 8 GB, 60 GB rootfs, Postgres 16 local, Node 22 for dsh,
uid `agent`), with CTID/IP as placeholders the operator fills after `pct list`.

The operator performs the deploy from `docs/RUNBOOK.md`; this pass produces the files,
not the container.

## 13. Work packages (for parallel implementers)

Owned paths must not overlap. Interfaces in §2, §5, §6 are frozen before WP2–4 start.

| WP | owns | depends on |
|---|---|---|
| WP1 spine | `pyproject.toml`, `config*.py/yaml`, `model.py`, `db/`, `store.py`, `lease.py`, `admit.py`, `failure.py`, `probe.py`, `notify.py`, `tests/conftest.py`, `test_store/lease/admit/failure` | — |
| WP2 sentinel+harness+loop | `sentinel.py`, `harness/`, `reconcile.py`, `daemon.py`, `api.py`, `test_sentinel/reconcile/kill_resume/api` | WP1, WP2g |
| WP2g gitea client (local Qwen draft, Opus review) | `gitea.py`, `test_gitea_fake.py` | — |
| WP3 fleet-mcp | `mcp_server.py`, `test_mcp` | WP1 (store), reads sentinel policy via store only |
| WP4 CLI/TUI | `cli/` (incl. `client.py`), `test_cli_render` | WP1, WP2 api |
| WP5 docs/CI/deploy | `docs/FLEET_ALGORITHM.md`, `docs/RUNBOOK.md`, `deploy/`, `.gitea/workflows/ci.yml`, README | all |

`FLEET_ALGORITHM.md` is the as-built description (stages, every threshold with
its default, the state machine as actually coded, a worked W1 example) — it is
required before the PR opens, per repo rule.

## 12b. Telemetry: what v1 captures and what is wired

Captured now, all in `fleet.events` + `fleet.attempts`: per attempt the model,
endpoint, harness, ctx reservation, tokens in/out/cache (per-minute `budget`
events so tokens/min is exact), wall, outcome, failure class + fingerprint,
prompt_version/effort/area; per event every tool call (tool, ok, ms, error),
evidence artifacts, questions/answers with TTLs, verdicts, push/CI/merge,
lease heartbeats, policy edits, claims/announces. `fleet watch` and
`/api/status` read only these tables.

Not wired in v1: OTel from dsh (`dsh-session-telemetry-otel` — not enabled in
the headless profile as far as known) and LiteLLM's OTel/spend logs. Phase 2:
ship `fleet.events` to Loki via promtail (`app=fleet`, node must be in the
infra-repo allowlist), point dsh's OTel plugin and LiteLLM's exporter at the
same collector, and tag LiteLLM calls with the attempt id (`user` field /
metadata) so spend joins to attempts. Fleet has its own Grafana dashboard
(Fleet folder, provisioned from the
infra repo `ansible/roles/grafana-infra-dashboards/files/fleet/`, infra PR
#48); add panels there, never a new dashboard. Loki streams that exist today:
`{app="agent-dispatch", unit="agent-dispatch.service"}` (101 journal, `issue`
label on progress lines), `{job="agent-metrics"}` (metrics.jsonl rows; labels
kind/outcome/model/executor; JSON turns/tool_calls/tool_errors/duration_s/
usage_*), `{job="vllm-metrics"}` (one JSON line per GPU every 15 s: running,
waiting, kv_pct, prompt/gen tokens, spec_accepted/draft, util, mem, temp —
sampled from the Proxmox host because **app VLAN cannot reach Loki**).
That constraint applies to the fleet CT: fleetd's event shipping must go via a
relay on the Proxmox host or a pinhole; plan for it in the CT recipe.
`agent-dispatch`'s `metrics.jsonl` is
superseded by `attempts`; a one-off import script backfills it into the ledger
so the merit view has history. A Grafana "Fleet" row would show: runs in
flight and the funnel, KV pool use per model/card (leases + vLLM /metrics),
tokens and tool errors per run, failure classes over time, held-PR age,
question TTLs, and (phase 2) merit tiers per area.

## 12c. Graph view (v1 shipped: one job's flow in Cosmo)

`fleet graph <job>` (a run id, `#issue`, or `owner/repo#issue`) opens
**Cosmo** (`cosmo-flow`, terminal graph viewer — the operator's pick) on that job's
flow: the stage spine both workflows share — triage → fix → verify → push →
ci → review → merge → smoke → close — with the attempts (and retries) standing
in for `fix`, and the questions and child issues each attempt raised hanging
off it. Every node's value is its status in ≤14 columns (`✓ code-shaped`,
`✗ parked infra`, `● blocked 3h24`, `✓ PR #1568`, `● pending 2/5`,
`✓ approved`, `○`). The data is `GET /api/runs/{ref}` (`store.run_document`:
run, route, attempts, the non-budget events, PRs, open questions, child
issues); the renderer (`cli/graph.py: flow_document`, `render_flow`) is a
pure function of it. "The operator, 2026-09-06: the point is PER JOB — it's the flow."

With no job the command lists the open runs to pick from. `--fleet` is the
whole-fleet picture (node → model deployment → pod → PR · question ·
contested file), also in Cosmo; `--tree` prints text for a pipe; `--dot`
(fleet view) is Graphviz; `--cosmo-json` the document for a Cosmo elsewhere;
`--all` adds attempts that ended in the last 24 h. The CT bootstrap installs
cosmo-flow; where it is missing the command prints the text form and says so.
Pan with arrows/hjkl, `/` searches node ids, Esc is Cosmo's menu.

## 13b. Phase 2 (recorded now, built later)

**Merit ledger per configuration** (the operator, 2026-09-03). Trust is tracked per
`(model, prompt_version, effort, area)`, never per "agent". Signals, all
already events: merged clean, validator/evidence pass, CI green on first push,
reverted PR, rollback, review HOLD, declined-correctly. A SQL view
`fleet.merit` over `events` × `attempts` yields a score per key; the reconcile
loop reads it to set **autonomy tier** per area: Tier 1 every PR through the
review gate; Tier 2 (after N clean merges in an area) docs/test-only PRs
auto-merge on green; Tier 3 low-risk areas auto-merge, hard areas still gated.
Any revert demotes one tier. The same score moves resource budgets (subagent
cap, ctx reservation, wall ceiling). Each run ends with a one-line "what was
learned" event (`kind=lesson`) that the sentinel feeds into the next run's
context pack for that area. Reward outcomes, not transcripts; hand out
autonomy slowly. The columns `attempts.prompt_version/effort/area` exist from
phase 1 so the ledger has history when it is built.

**Credits (the operator, 2026-09-03).** One internal currency ties merit and budgets
together: a configuration earns credits from the merit signals above and an
area's runs spend credits on the things that cost real resources — KV
reservation above the default, subagents beyond the cap, a cloud review or
scope, wall clock past the per-run ceiling, a re-attempt. Reverts and holds
burn credits; declining correctly does not. The daily token budgets in §8
become the credit mint rate per namespace, and `fleet watch` shows credits
per area next to the tier. Effect: cheap, well-behaved configurations get
more room automatically; the human never tunes five knobs by hand.

## 14. Definition of done

`uv run pytest` green including the kill/resume test; `ruff` clean; CI green on
the PR; `fleet watch` renders against the test DB with fake data (`fleet demo
--seed` populates it); docs present; PR opened on `cornerstone/fleet` with
screenshots of `fleet watch` and `fleet status` in the body.


September 10 integration: `fleet q` groups actionable questions by pod, and
the TUI exposes pod controls from its questions and graph views. The current
[system map](SYSTEMS.md) and [algorithm](FLEET_ALGORITHM.md) describe the combined runtime.
