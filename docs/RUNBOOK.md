# RUNBOOK

Operating `fleet` in production. Design: `docs/design/2026-09-03-v1-spec.md`.
Build spec: `docs/IMPLEMENTATION.md`. Provisioning: `deploy/pct-create.md`.

Current execution: [Fleet algorithm](FLEET_ALGORITHM.md), [automations](AUTOMATIONS.md)
and [system map](SYSTEMS.md). See [the integration report](INTEGRATION.md) for the
latest recorded deployment; older snapshots below are dated history. The phase-1 specification is historical;
use [crews](crews.md), [CI recovery](CI_RECOVERY.md), and
[model routing](MODEL_ROUTING.md) for the deployed extensions.

## Start / stop

```bash
systemctl start fleetd
systemctl stop fleetd     # Wait for active work to drain (default: up to 600s).
systemctl restart fleetd
journalctl -u fleetd -f
```

`fleetd` = migrate schema, then loop every `tick_s` (default 10s) until
SIGTERM. The database is the source of truth; the process is disposable.

The first SIGTERM closes admission while active authors, critics and the
current meeting stage finish. `KillMode=mixed` sends that signal only to the
daemon, preserving its tool/MCP children during the wait. A second signal or
the configured `drain_timeout_s` deadline interrupts remaining work; attempts
resume through lease expiry at the same attempt number. A restart can still
interrupt work that exceeds that window.

Bootstrap and deployment install a systemd drop-in with `TimeoutStopSec` equal
to `drain_timeout_s + 60` for cleanup. After changing the drain setting, run
`python3 /opt/fleet/deploy/rollout.py --install-service` with Fleet's environment
loaded to refresh it. Confirm with `systemctl show fleetd -p KillMode -p TimeoutStopUSec`.

## Logging and the journal cap

`fleetd` logs one JSON line per event to stdout; systemd captures them into
the journal (`journalctl -u fleetd -f`). Two independent caps keep log volume
from taking the disk gate (`node.disk_max`) down — added after a daemon running
at `--log-level debug` wrote 3.1 GB of `httpcore` state-transition lines to
the journal on a 60 GB root already gated at 0.8, stalling admission for 33 h
(cornerstone/fleet#178):

- **The daemon clamps the HTTP loggers.** `setup_logging` pins `httpx` and
  `httpcore` to `WARNING` regardless of `--log-level` / `FLEET_LOG_LEVEL`, so
  `fleet.*` can run at debug without the HTTP stack filling the journal. To
  see the single `httpx` INFO request line per request, put
  `FLEET_LOG_HTTP=1` in `/opt/fleet/.env` and `systemctl restart fleetd`.
- **The journal itself is capped.** `deploy/journald-fleet.conf` installs
  `SystemMaxUse=500M` as `/etc/systemd/journald.conf.d/fleet.conf`, so the
  whole journal can never grow past 500M even if a logger goes chatty.
  Bootstrap installs it, and the deploy supervisor (deploy/rollout.py)
  re-applies it on every deploy; to get the cap before the next deploy,
  install once:

  ```bash
  install -d /etc/systemd/journald.conf.d
  install -m0644 /opt/fleet/deploy/journald-fleet.conf /etc/systemd/journald.conf.d/fleet.conf
  systemctl restart systemd-journald
  journalctl --disk-usage   # confirm: ~500M cap, not 3.1 GB
  ```

## Status and watch

```bash
fleet status                # one screen: header, pods, questions, held — no curses
fleet status --json          # machine-readable; used by the deploy smoke test
fleet watch                  # curses TUI, refreshes every 5s (--refresh N)
```

`tick_age_s` is the age of the last **completed** scheduler pass. A long pass
also exposes `progress` with its phase, work item, and seconds since the last
actual progress. The status/watch header uses that progress age while a pass
is running. For example, an old completed tick with `poll ci 3s` means the scan
is still advancing.

If no operation advances for 60 seconds, `progress.state` becomes `stalled`
and health fails. HTTP may still report `daemon: up`: the API process responds,
but its scheduler is stalled. Inspect the named phase and its provider or
filesystem operation before restarting; workers, questions, pauses and budgets
remain intact. A failed/cancelled pass cannot retain healthy active progress.
The freshness limit is unchanged, and no timer masks a stuck operation.

```bash
fleet status --json | jq '{ok, daemon, tick_age_s, progress, reason}'
journalctl -u fleetd --since '5 minutes ago'
```

`fleet watch` keys: `j/k` select · `⏎` detail · `g` pods · `a` questions ·
`e` eject · `x` pause · `m` say · `t` transcript · `C` caps · `P` pause all ·
`r` refresh · `?` help · `q` quit. Every keypress that changes state writes
an audit event (`{by: $USER}`).

At 160 columns and above, row mode adds a third column for the highlighted run:
its full title, current activity, observed subagents, and recent events. Subagent
names and delegation depth come from the attempt's dsh session logs; a missing
home is shown as `No session yet`. Detail reads run independently of dashboard
refreshes and operator actions. `v` switches the currently visible layout on the
first press; tiles use the full width. Moving past the visible rows or tiles
scrolls the pod list to keep the selected run on screen. Narrow windows retain
the compact layout.


On an open question, `↑/↓` (or `j/k`) moves the highlighted answer and `Enter`
submits it. `1–9` still answers directly; `t` types a custom answer. Long options
wrap and scroll into view. `PgUp/PgDn` scrolls the text without changing the
selection; `Home/End` jumps to the beginning/end. `n/p` (or `←/→`) switches
questions, and `Esc` returns to the list. For questions with no options, arrows
scroll the text and `Enter` opens the answer prompt.

Questions from finished or superseded attempts are archived immediately and
removed from the active answer queue. The next reconciliation pass also archives
stale questions left by older versions. `fleet graph <run>` and the attempt's
event history retain the question, archive reason, timestamp, and replacement
attempt when present. Archival does not record an answer or resume an agent;
trying to answer an archived question reports a conflict.

## Where the DB is

Postgres, one instance, local to the `fleet` LXC (`pg_url` in
`config.yaml`, default `postgresql://fleet@localhost:5432/fleet`). Core records
include `fleet.models`, `fleet.routes`, `fleet.runs`, `fleet.attempts`,
`fleet.events`, and `fleet.kv`, with additional crew, message, evidence and
usage records defined in `src/fleet/db/schema.sql`. No
Neo4j, no MinIO — this is a control plane, not a data pipeline.

```bash
psql "$FLEET_PG_URL"
fleet db migrate     # idempotent; safe to re-run
```

## Pause everything

```bash
fleet pause --all     # flips fleet.kv{paused:true} — admission stops handing
                       # out new leases; running attempts finish or are
                       # paused individually with `fleet pause RUN`
fleet resume --all
```

This is the kill switch referenced in the spec's governance table. It does
not stop `fleetd` itself — use `systemctl stop fleetd` for that.

## Eject a run

```bash
fleet eject RUN "why"
```

Marks the attempt `declined` with the reason recorded; the workspace is kept
24h for inspection before cleanup. Use this when a run is going somewhere
wrong and you don't want to wait for it to fail on its own.

## Re-run a parked, held run (#198)

A run that parked `review:held` has spent its holds and nothing in the loop
will move it again. To buy it exactly one more fix attempt, either:

* comment on the issue **or the PR** with what to fix — the first line must
  start with `**Review` (or the comment must contain `VERDICT: held`), and the
  comment becomes that attempt's `## Findings to address` section; or
* apply the `fleet:fix` label to the issue, when the held review already says
  everything and you only want another go at it.

Either way the next tick queues attempt `n+1` on the same branch, takes
`review:held` / `fleet:fix` off the issue and comments to say so. **One
comment buys one attempt**: if it parks again, it takes another comment. Write
findings as `[BLOCKING] path/to/file.py:42 — what is wrong`; the verify step
checks the pod's report names every located `[BLOCKING]` line.

Before re-queuing an evidence-only hold, check whether the fleet will clear it
by itself: a hold caused only by the fleet's own base merge carries its
evidence over (see [FLEET_ALGORITHM.md](FLEET_ALGORITHM.md#ci-evidence-and-review)),
an environmental replay failure is re-run as an `infra` attempt, and a run whose
PR merged or whose issue closed is closed out by `sweep_resolved_blocked`.
Runs parked before these fixes need one re-queue (`POST /api/runs/{id}/requeue`
with the admin token, or a `fleet:fix` label) to pass through the new path.

## Read blocked work

The status banner counts **blocked** work: open questions, review holds and
parked jobs. It is not a count of approval requests. `[APPROVE]` appears only
on an explicit approval question; `[REVIEW]` identifies a blocking review
whose findings must be read with `fleet held`. A hold can require code fixes
or missing test, build or screenshot evidence before it can pass review.
`[PARKED]` is a stopped attempt; retrying requires addressing its recorded
reason. Historical or superseded outcomes are labelled `history` and do not
increase the blocked count.

Parked attempts normally release their GPU lease and stop generating tokens.
Saved workspaces and logs use disk; the shared model server can retain GPU
memory while idle independently of the number of parked jobs.

Evidence replay runs the latest complete recorded test/build commands through
the normal tool dispatcher in a separate checkout at the PR head. The source
is mounted read-only; tests and builds write only to disposable container
copies. A global or attempt pause, tool denial, unavailable sandbox, truncated
command, or failed regression pair leaves the gap open. Replay does not create
a commit or approve a review.

## Answer a question

```bash
fleet q                          # open questions, grouped by pod
fleet q QID                      # that question whole, options numbered
fleet q QID 2                    # answer with option 2 (or free text)
```

An attempt in `needs_answer` is blocked on `ask()`/`request_approval()`
inside fleet-mcp; `fleet q QID N` unblocks the same attempt (no new attempt
number). Questions include a subject `category` and a derived `answer_route` in
`/api/questions`, status/graph snapshots, run history, and `fleet q --json`.
The TUI and question list display labels such as `[technical → model]`.

| Category | Decision needed | Answer route |
| --- | --- | --- |
| `technical` | Code, debugging, tests, architecture | `model` |
| `design` | UI/UX implementation advice | `model` |
| `product` | Intended behavior, business tradeoff | `human` |
| `requirements` | Missing facts, scope, acceptance criteria | `human` |
| `access` | Credentials or environment access | `human` |
| `approval` | Authorization to act | `human` |
| `other` | Unclassified or uncertain | `human` |

Pods set `category` on `ask`; the existing `class` still describes the kind of
request. Permission requests always become `approval → human`, even if another
category was supplied. Older or unknown categories read as `other → human`;
no summary-text heuristic silently routes them to a model. These are triage
hints for future routing, not automatic delegation, answers, or permission.
Use the existing `advice.request`/`advice.get` tools for bounded model advice.

Unanswered past `questions.human_ttl_s` (default 4h) falls back per
`questions.fallback` — v1 default `park`.

## The morning recap

`automations[].name: recap` files one `fleet:recap` issue per day at 07:00
`timezone` (AUTOMATIONS.md §5.3). The issue body is **already the facts** —
runs, merged PRs, opened issues, waiting questions, tokens, prod health — and
the pod that picks it up only writes prose over them. Then `notify.recap`
alerts the first ten lines to ntfy `topic_alerts` and the day's issue closes.

```bash
fleet automations                       # is it due, when did it last fire
fleet automations run recap             # fire it now (recorded as by: human)
fleet automations disable recap         # kv override; survives restarts
```

What it counts, and where each number comes from:

| block | source | boundary |
|---|---|---|
| runs opened/done/parked/declined | `fleet.runs.created_at` / `closed_at` | inside the window |
| merged | `merge` events | inside the window |
| rejected | `attempt.end` events with `outcome=rejected` (WP-B2) | inside the window |
| park reasons | the newest `attempt.end` reason per run | — |
| PRs merged | Gitea `merged_at`, per repo in `repo` + `repos` | inside the window |
| issues opened | Gitea `created_at`; fleet's own are the ones carrying `<!-- fleet:origin` | inside the window |
| questions | every unanswered `question` event | **not** windowed — a two-day-old question still blocks |
| tokens | `budget` events, grouped by tier | inside the window |
| prod health | `telemetry.loki_url` | inside the window |

The window is the 24 h **ending at the firing time**, in `timezone` — not
"since the last firing". A recap that silently covered three days because
fleetd was down reads exactly like a recap of one; instead the body carries a
"Gaps in this recap" line naming the missed firing.

Things that look broken and are not:

- **"telemetry: unavailable"** — `telemetry.loki_url` is unset, or the relay
  (`deploy/fleet-loki-relay.service`, app VLAN → 41) is down. The recap still
  files; only the prod-health block is missing, and it says so.
- **No phone alert** — `ntfy.enabled` is false, in which case `notify.py` logs
  what it would have sent (`journalctl -u fleetd | grep 'fleet recap'`). The
  action never fails the run either way: a recap that reached the issue but
  not the phone is still a recap, so it will never park the day's issue.
- **"Rollup issue: none"** — Gitea refused to create the rolling "Daily
  recaps" issue. Open it by hand, or set `params.rollup_issue: <n>`; the pod
  falls back to `gitea.search` for the title.

To change what the pod writes, edit `prompts/recap.md` — the facts are the
originator's job and the prose is the prompt's, and they are deliberately
separate files.

## Add a repo

Add it to `repos:` in `/opt/fleet/config.yaml`, then:

```bash
systemctl restart fleetd
```

The label-diff step (reconcile loop, IMPLEMENTATION.md §9) starts watching
it on the next tick — no migration, no restart-time special-casing beyond
picking up the new config.

## Change the served model

One row in `fleet.models`. To add or repoint a model:

```sql
INSERT INTO fleet.models (name, endpoint, tier, ctx_tokens, caps)
VALUES ('Qwen3.8-27B-FP8', 'http://10.0.3.31:8001', 'ic', 262144, '{tools}')
ON CONFLICT (name) DO UPDATE SET endpoint = EXCLUDED.endpoint, ctx_tokens = EXCLUDED.ctx_tokens;
```

Then point `models.ic` (or `models.review`) at it in `config.yaml` and
restart. The probe (`probe.py`, one-token completion, cached
`probe_interval_s`) marks `probe_ok`/`probed_at` on the row automatically —
don't hand-edit those columns. Admission withholds new leases if the probe
*lookup* fails (network/timeout), not merely if it returns false, so a model
swap that breaks connectivity shows up as stalled queues, not silent bad
runs.

Sanity-check before flipping traffic: `fleet status` should show the new
model's KV pool and probe status; if `probe_ok` stays null/false after one
`probe_interval_s`, don't route real work to it.

### Screenshot input and capture

The leased model's `caps` controls image input: `vision` renders
`input: [text, image]` into the per-attempt dsh settings. Other routes explicitly
declare `input: [text]`. A model name alone does not establish vision support.
Before adding `vision` to a deployment row, send an actual screenshot to that
exact endpoint and verify it can read visible content. Preserve other caps when
updating the row. New attempts and resumed harnesses receive the declaration;
an already running dsh process retains its loaded settings.

Reporter attachments are downloaded by the host to the workspace paths listed
in `CONTEXT.md`. Pods inspect those files with `read_image`, without Gitea or
MinIO credentials. For new evidence, install the target repo's dependencies,
start its dev server in the pod, call `browser.screenshot` with the localhost
URL and a workspace artifact path, then call `read_image` on the returned path.
The browser-equipped pod image and matching repository Playwright dependency
are both required. Verify capture **and** image inspection in the pod: a model
endpoint probe alone does not test dsh's image tool or attachment delivery.

## GPU 1 (the borrowable card)

`vllm-qwen@1` (`:8002`) is the second Qwen3.8-27B-FP8 instance; GPU 0
(`vllm-qwen@0`, `:8001`) is **resident** — the dispatcher's model runs there.
`fleet gpu` starts/stops an instance over ssh + systemd and polls its
`/v1/models` until it answers, printing state before and after:

```bash
fleet gpu up 1        # bring GPU 1 up for a big fleet run
fleet gpu down 1      # free the card when it is not needed
fleet gpu down 0      # refused: resident. --force if you mean it
```

The host, units, ports, resident list and timeouts come from `gpu:` in
`config.yaml` (see `config.example.yaml`); `$FLEET_GPU_HOST` overrides the host
for a one-off, and `--config` points at another config file. Nothing about the
box is compiled in — an ssh alias that only exists on one laptop was the
original bug (cornerstone/fleet#98).

**`scripts/agentctl gpu` in `cornerstone/corner` is deprecated** in favor of
`fleet gpu` — the corner script keeps working but is no longer maintained.

## The dsh template home

Every pod gets its own `DSH_HOME`, but the *profile* inside it is
provisioning: plugin bundles are a one-time root install needing pnpm and the
network. So one shared home is built by `deploy/bootstrap-ct.sh` and the
sentinel copies it per attempt, writing only `settings.yaml` and
`profiles/headless/cordis.patch.yml` on top.

```
/opt/fleet/dsh-home-template          # harness.dsh.template_home
  profiles/headless/
    package.json + node_modules/      # incl. @deepseek-ai/dsh-mcp-client
  sessions/                           # chown agent:agent, with profiles/
  (no settings.yaml — the sentinel owns that)
```

`@deepseek-ai/dsh-mcp-client` is how fleet-mcp reaches dsh; dsh has no
`mcpServers` settings key. If it is missing, every attempt fails immediately
with `failure_class=harness` (which never consumes an attempt) and a reason
naming the fix:

```bash
npm i -g pnpm     # `dsh plugin add` shells out to it
DSH_HOME=/opt/fleet/dsh-home-template /usr/local/node-22/bin/node \
  /opt/fleet/dsh/node_modules/.bin/dsh plugin --profile headless add @deepseek-ai/dsh-mcp-client
chown -R agent:agent /opt/fleet/dsh-home-template/profiles /opt/fleet/dsh-home-template/sessions
```

It reports "installed as a plain dependency, not a profile layer" — expected;
it appears in `profiles/headless/package.json`, never in `cordis.yml`.

To see what a pod is actually given, read a live workspace's home:
`/var/lib/fleet/work/<attempt>.dsh/settings.yaml`. Its top-level keys are
*plugin ids* — `llm-pi-ai` (the provider route, `baseURL`, `compat`,
`streamIdleTimeoutMs`) and `agent-default-model` (route + model id). A file with
`model:`/`provider:`/`mcpServers:` at the top is the pre-#18 shape and dsh
ignores it entirely.

### Local subagent completion and usage

Routine PR reviews use one local Qwen critic that verifies its own findings.
Its native spawn and fork tools are disabled. Full Ultrareview is reserved
for an explicitly requested, watched run; it is not the default for either
bugfix or feature reviews. See the [review-depth policy](design/2026-09-11-review-depth-policy.md).

Headless dsh exits when its conductor becomes idle. Fleet therefore writes
`enableRunInBackground: false` for the `tool-subagent` and
`tool-subagent-fork` instances in each generated headless profile. A native
delegation call returns the child's result before the conductor proceeds;
an explicit background request is rejected. Interactive profiles retain
their background behavior. This does not change the selected model or
enable any paid route.

The dsh usage meter sums the conductor and every child session in the
attempt's fresh home, both during execution and at final collection. Each
session keeps a separate high-water mark so a partially written compressed
log cannot hide another session's growth. Resumed attempts archive the old
home, keeping previous usage out of the new invocation. Context capacity
still applies per model call; the attempt's cumulative budget is separate.

A watched local Ultrareview trial on 2026-09-11 exposed both defects: the
conductor returned a wait message with two active finders, and the old
newest-log meter recorded 987,838 of 1,462,197 tokens present in completed
request records. That run produced no review verdict. These runner fixes
do not by themselves validate Ultrareview's defect detection quality.

## Verified on 100 (2026-09-04)

Operational facts from the first real install:

- **Gitea is not reachable from app VLAN.** `10.0.2.10:3000` does not answer
  from the CT, so `gitea.url` points at `http://10.0.1.10:3080` — a
  `fleet-gitea-relay.service` (`socat`) on the hypervisor host, iptables-scoped to
  `10.0.3.0/24`. If fleetd starts logging Gitea connection errors, check that
  unit on `hypervisor-host` first (`systemctl status fleet-gitea-relay`). It is a stopgap
  pending an router pinhole (same class as #24); when that lands, point
  `gitea.url` back at `https://git.example.internal` and drop the unit.
- **Postgres on the CT is 16 from PGDG** (Debian 13 ships 17). The schema is
  tested against 16 — confirm with `psql -V` before blaming a query.
- **`npm i dsh` needs `NODE_OPTIONS=--max-old-space-size=6144`** or it OOMs.
- **The deploy job sources `/opt/fleet/.env` explicitly** (`set -a; . …; set +a`)
  because `pct exec … bash -lc` does not read `/etc/environment`. Without it
  `fleet db migrate` and the `fleet status --json` smoke both fail with "this
  command needs a database" and the deploy rolls back a healthy build.

## Rollback

The master-push deploy in `.gitea/workflows/ci.yml` stages `deploy/rollout.py`
outside the running tree. It holds `/run/lock/fleet-deploy.lock` through drain,
checkout, dependency sync, migration, image preparation, start, smoke and any
rollback. Code and dependencies change only after `systemctl stop` completes.
An already-installed or superseded revision does not cause another restart.

If the new checkout or smoke fails, the supervisor drains it before restoring
the revision that was installed at deployment start, then verifies recovery.
It updates `.last-good-sha` only after success. A rollback failure stays visible
as a failed deployment; the notification does not claim recovery succeeded.
For manual recovery, choose a compatible known-good SHA and use the same lock:

```bash
ssh hypervisor-host
pct exec <FLEET_CTID> -- bash -lc '
  set -e
  exec 9>/run/lock/fleet-deploy.lock
  flock 9
  cd /opt/fleet
  set -a; . /opt/fleet/.env; set +a
  LAST=$(cat .last-good-sha)
  git fetch -q
  systemctl stop fleetd
  git checkout -q "$LAST"
  /usr/local/bin/uv sync -q
  .venv/bin/fleet db migrate
  systemctl start fleetd
  .venv/bin/fleet status --json
  .venv/bin/fleet-mcp --selftest
'
```

`fleet db migrate` is idempotent (schema.sql is all `IF NOT EXISTS`), so
running it against an older checkout is safe as long as no migration in the
newer commit was destructive (v1 has none — schema only grows).

**One-way migration: `fleet.runs.issue` (#222).** Rolling back to a commit
before the `extract` workflow kind is **not** safe while any subject-keyed run
exists. `DROP NOT NULL` is not undone by re-running an older `schema.sql`, and
the older `Run.issue: int` rejects a NULL at model-validation time — so every
read that lists runs breaks, not just the extract ones. Before
`scripts/rollback.sh` past that commit, with `fleetd` stopped, delete them
(destructive, and there is no other way back):

```sql
DELETE FROM fleet.events   WHERE attempt_id IN (
  SELECT a.id FROM fleet.attempts a JOIN fleet.runs r ON r.id = a.run_id WHERE r.issue IS NULL);
DELETE FROM fleet.attempts WHERE run_id IN (SELECT id FROM fleet.runs WHERE issue IS NULL);
DELETE FROM fleet.runs     WHERE issue IS NULL;
```

Check first — `SELECT count(*) FROM fleet.runs WHERE issue IS NULL;` — because
zero is the common case and then the rollback needs nothing. Full reasoning in
`docs/DECISIONS.md`.

## Repeated workspace starts and comment requests

If a job repeatedly reaches `workspace`, loses its lease, and requests the same
issue's comments at ever-increasing page numbers, pause the run with
`fleet pause RUN`. Gitea can return the complete comment collection even when
`limit` and `page` are supplied. The client now honors `X-Total-Count`, rejects
pages that make no progress, and bounds the number of pages and unique items.
An incomplete listing is an infrastructure error, rather than partial context
silently passed to a worker. Expired local drivers are cancelled before a retry.

When recovering an older daemon already stuck in that loop, restart `fleetd`
after pausing the run to release its retained responses. Deploy the fix, then
`fleet resume RUN`. Verify that the attempt advances beyond `workspace`, its
lease renews, and memory and restart counts remain stable. A green daemon
status alone does not establish that a worker is making progress.

For scripted inspection, `fleet graph` falls back to text when either input or
output is not a terminal. `--tree`, `--json`, and `--dot` also select explicit
noninteractive output.

## Prod logs (Loki) from the fleet CT

`loki.query` and the `logsweep` automation read corner's production logs.
Loki is `10.0.2.12:3100` on **services VLAN**; the fleet CT (100) is on **VLAN
42** and has no route to it. Traffic goes through a socat relay on the thread
host, exactly as the Gitea traffic does:

```
CT 100  --->  10.0.1.10:3101  --(socat, hypervisor host)-->  10.0.2.12:3100
                10.0.1.10:3080  --(socat, hypervisor host)-->  10.0.2.10:3000   (Gitea, already up)
```

**Status: the Loki relay is NOT installed** (checked 2026-09-04 — from the CT,
both `10.0.2.12:3100/ready` and `10.0.1.10:3101/ready` time out; `:3080`
answers 200). The unit is shipped but installing it is a change to the thread
host, which is the operator's to make:

```bash
# on the Proxmox host, as root
install -m 0644 /path/to/deploy/fleet-loki-relay.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now fleet-loki-relay.service
iptables -A INPUT -s 10.0.3.0/24 -p tcp --dport 3101 -j ACCEPT
iptables -A INPUT -p tcp --dport 3101 -j DROP        # same scoping as 3080

# verify from the CT
pct exec 100 -- curl -s -m 5 http://10.0.1.10:3101/ready   # -> ready
```

Until then the degraded behaviour is deliberate and quiet:

| caller | without the relay |
|---|---|
| `logsweep` | logs `logsweep: loki unreachable, filing nothing: ...` once per firing, files **nothing** |
| `loki.query` | the pod gets the tool error `unavailable: loki unreachable: ...` |

To read prod logs by hand in the meantime, go via a host that *is* on services VLAN:

```bash
ssh root@grafana-il 'curl -s -G http://10.0.2.12:3100/loki/api/v1/query_range \
  --data-urlencode "query={unit=\"corner-mcp.service\"} |~ \"(?i)error\"" \
  --data-urlencode "start=$(date -u -d "-2 hours" +%s)000000000" \
  --data-urlencode "end=$(date -u +%s)000000000" --data-urlencode "limit=200"'
```

## Nightly prod release check (`release`)

The `release` automation (docs/AUTOMATIONS.md §5.5) validates corner's **prod**
at 02:30 America/Denver and, when armed, rolls it back on its own. It ships
`enabled: false`; turning it on is an operator edit of
`/opt/fleet/config.yaml` on the fleet CT.

### Env keys (`/opt/fleet/.env`)

| key | required | what it is |
|---|---|---|
| `RELEASE_OIDC_CLIENT_ID` | yes | client_credentials app in Authentik used to mint a Bearer for the one authenticated MCP call. Use a **dedicated** app, not the client's own, so revoking the fleet's prod access does not sign every user out. |
| `RELEASE_OIDC_CLIENT_SECRET` | yes | its secret |
| `RELEASE_OIDC_ISSUER` | no | defaults to `https://auth.example.internal/application/o/corner/`; the token endpoint is derived from it exactly as `scripts/deploy-test.sh` derives it (`…/application/o/token/`) |

Without the pair, `validate.http` returns `unconfigured: …` and the run parks
`needs-human` naming the keys to set. It does **not** report prod as broken —
"the fleet is not configured" and "prod is down" are different facts and the
issue says which one it is.

`loki_url` is a `params:` key, not an env key. Left empty (the default),
`validate.telemetry` reports `skipped`, never a pass. It needs WP-C2's
`fleet-loki-relay.service` because Loki is on services VLAN and the CT is on 42.

### Arming the rollback (P4)

`release.rollback` is `P4` in the governance table — "deploy prod: staging
smoke + human-armed auto, else human". It fires only when
`/opt/fleet/config.yaml` says so:

```yaml
automations:
  - name: release
    # …
    params: { mode: validate-rollback }
```

That file is root-owned and change-controlled; the mode is deliberately **not**
readable from the issue body, the workflow file, or anything a pod or a Gitea
writer can edit. In `mode: validate` (the default) a failed check writes
"rollback NOT armed" into the issue, alerts, and stops.

When armed and a check fails, the fleet dispatches corner's `rollback.yml`:

```
POST /repos/cornerstone/corner/actions/workflows/rollback.yml/dispatches?return_run_details=true
{"ref": "master", "inputs": {"sha": "", "reason": "fleet release check failed (…)"}}
```

An empty `sha` means "roll back to `/opt/corner/.last-good-sha`" — that file
lives on prod's disk, which the fleet CT cannot read, so the workflow resolves
it. The fleet holds **no** SSH key to prod: the deploy key stays in corner CI,
and revoking the fleet's power over prod is deleting that workflow file.

Then it polls the dispatched run to completion and re-runs `validate.http`. A
rollback that leaves prod red is reported as a failure, loudly, whatever the
job said. A rollback that works still leaves the issue open at
`priority:critical`: prod is back, but the commit that broke it is still on
master and that is a human's decision.

### Running it by hand

```bash
fleet automations run release      # fire the originator now
fleet run cornerstone/corner#<n>   # re-run the check on an existing release issue
```

### `mode: train` — the nightly release train (designed, NOT built)

Corner deploys prod on every merge: 13 deploys on 2026-09-04, each writing a
dump, which is what filled prod's disk and took the app down (see
`corner-deploy-disk-retention`). The retention fix was time-based; the
deploy *rate* is the underlying cause and is still there.

`train` would make this release run the thing that deploys, once:

1. `deploy-prod` in corner's `ci.yml` stops running on every push to master.
   It gains `workflow_dispatch` and an `if:` that requires either a dispatch
   or `[release]` in the commit message, so an urgent fix can still ship
   immediately by saying so.
2. The `release` run at 02:30 dispatches `deploy-prod` with master's head,
   then runs the same `validate.*` stages against what it just deployed.
3. A red validation rolls back exactly as `validate-rollback` does today —
   with the important difference that the batch being rolled back is one
   night's merges, so the blast radius is bigger and the bisect is worse.

That last point is why it is recorded rather than built. Batching trades
deploy count (the disk problem) for change size per deploy (the debugging
problem), and staging already absorbs the risk that per-merge deploys were
buying. It should not ship until someone decides which of the two costs the
team would rather pay, and it needs the corner CI change above, which is a
`P6`-shaped edit to the file every deploy runs through.

## A pod rejected the task (`REJECT`)

A pod may end with `**REJECT:** <why>` — "this issue is real, and I am not the
model for it" (docs/AUTOMATIONS.md §4). It is **not** a failure: the attempt
carries no `failure_class`, nothing is fingerprinted, and nothing about the
run's budget is spent on it.

What you will see:

- a comment on the issue marked `<!-- fleet:reject -->`, quoting the reason;
- either attempt `n+1` queued on the **review tier** (`fleet status` shows it
  running on `models.review`, and `runs.overrides.by` is `fleet:escalation`),
- or the run parked with the label `needs-human` — because the day's
  escalation budget is spent, or because the escalated attempt rejected too.

```bash
# how many paid escalations have been bought today (America/Denver by default)
psql "$FLEET_PG_URL" -c \
  "select value from fleet.kv where key = 'escalation:rejected:' || to_char(now(), 'YYYY-MM-DD')"

# who is rejecting, and how often — the reject rate per configuration
fleet merit                       # `n_rejected` next to `score` / `n_attempts`

# today's rejections, escalated or parked
fleet status --json | jq '.status.rejected'
```

Raise or lower the ceiling in `config.yaml` under
`escalation.rejected.max_per_day` (default 5); `model`/`harness` default to
`models.review` / `harness.review`. A **high** reject rate on one configuration
is a routing problem, not a bad model: the triage step is handing it work above
its tier. A rejection that parks needs a person to either do the work, split the
issue, or take the trigger label off.

## `@fleet` in a comment

Writing `@fleet <what you want>` (or `@<gitea.bot_login>`) on an open issue or
PR opens a run on that issue within a minute — no label needed. The comment
text reaches the pod as the "Operator instruction" section of `CONTEXT.md`. If a
run is already open on that issue, the comment is delivered to the live pod
instead (the `fleet say` path) rather than starting a second one. Fleet replies
with a `<!-- fleet:ack -->` comment naming the run id. On a **pull request**, the
run opens on the issue the PR refs (`refs #N` in the body, or its
`fix/issue-N-…` branch); a PR with neither is ignored.

Each comment is acted on exactly once — the id is recorded in `fleet.origins`
under `mention` / `comment:<id>`. To make fleet re-read a comment, delete that
row; to stop the trigger entirely, `fleet automations disable mention`.

## What the alerts mean

The daemon health check answers whether the control plane is responding.
`fleet status` also reports current work separately from all-time run totals.
Its waiting count includes current blockers rather than the length of capped
history lists. Superseded attempts and historical advisory reviews do not become
new requests for action; unresolved work does not disappear merely because it
is old. A fleet with no runnable assignments is idle even when the daemon is up.

Finished attempts stay finished: a late harness error or released-lease notice
must not reopen a declined, parked, or completed attempt. Admission also treats
an active attempt as ownership of its issue when an older run has a stale
`closed_at`, preventing a duplicate job.

Test and build commands use a non-login Bash shell with `pipefail`, including
inside pods. For example, a failing test piped into `tail` still reports failure.
Red/green evidence additionally requires the same complete command for the base
and branch runs. Old records without a command fingerprint cannot establish
that pair. This matches command identity; it does not establish that a base
failure was caused by the bug rather than missing dependencies.

`notify.py` implements an HTTP ntfy sender. When `ntfy.enabled` is false,
it logs the notification and returns false without sending. It was disabled
in the September 9 runtime inspection. A successful deploy notification from
CI does not prove the daemon's notification path is enabled. Check configuration,
the specific caller and a delivery result before claiming an alert reaches a phone.
The phase-1 alert vocabulary below is an operational guide, not proof that every
threshold has an active scheduled producer:

| alert | meaning | what to do |
|---|---|---|
| model probe failing > 10m | the leased model's endpoint has stopped answering a 1-token probe | check vLLM/LiteLLM; admission is already withholding new leases on it |
| queue stall > 30m with capacity | attempts are `queued` but nothing is admitting despite headroom | check `fleet status` admission reasons — probe, budget, disk, or a stuck lease not expiring |
| > 5 `infra` failures in 10m | the workflow auto-pauses itself | infra is flaky (network, disk, Gitea) — `infra` failures never count against the attempt budget, so nothing is lost, but investigate before `fleet resume` |
| budget burn > 80% | today's token spend (`fleet.events` kind=`budget`) is approaching `budgets.day` | expected near end-of-day; if early, something is burning tokens faster than normal — check `fleet status` model-plane pane |
| disk > 80% | `node.disk_max` threshold on the run node | admission withholds new leases until it clears. The disk-withheld tick sweeps `node.workdir` itself (#177): every tree not owned by a `queued`/`admitted`/`running`/`needs_answer`/`verifying` attempt or a live lease goes, so a *held* attempt's clone is reclaimable (#419 — before that, 387 held attempts × 1.5 GB pinned the node with nothing running). If it stays red after a sweep, the space is outside `workdir`: `du -xd1 /var/lib/fleet /root`, the `logs` store (`node.session_logs_max_bytes`, default 8 GiB), or the ZFS refquota itself |
| smoke red after merge | the post-merge staging smoke check failed | not auto-rolled-back in v1 (that's the deploy pipeline's job, not a workflow event) — treat as a human-priority bug |
| any question at the human hop | `fleet ask`/`request_approval` is blocking a run | `fleet q QID N`; re-pinged at TTL |

## The uitest user (nightly UI suite)

`automations.uitest` walks `automations/ui-tests.yaml` in a real browser against
a live Corner deployment, files a bug per failure and comments a pass/fail table
on its own issue. It **ships disabled** and stays that way until these three
things exist.

**1. An Authentik account for it.** A dedicated user, not a person's:

- username `corner-uitest`, in whatever group a normal Corner user is in
  (**not** `corner-admins` — the suite should see what a user sees), with the
  Corner application assigned to it.
- The suite signs in through the ordinary form, so the account must not require
  MFA or a password change on first login.
- It will accumulate chat threads and, on staging, saved searches. That is
  expected; it is why it is not a person's account.

**2. The credentials on the fleet node.** In `/opt/fleet/.env`:

```
UITEST_USERNAME=corner-uitest
UITEST_PASSWORD=…
```

then `systemctl restart fleetd`. These reach `uitest` pods and nothing else
(`workflows/uitest.yaml` `pod.env`; docs/FLEET_ALGORITHM.md §14.2), and the
model never sees the password — it types the literal `$UITEST_PASSWORD` and
fleet substitutes it host-side. Without them the nightly issue is filed with
`needs-human` and no pod is spent.

**3. The browser driver on the node.** The browser runs in the pod; the driver
does not:

```
cd /opt/fleet && uv sync --extra browser && uv run playwright install chromium
```

(The `chromium` download is for the no-pod fallback and for the test suite; a
sandboxed run uses the pod's copy.)

Then turn it on in `/opt/fleet/config.yaml`:

```yaml
automations:
  - name: uitest
    originator: uitest
    cron: "0 1 * * *"
    repo: cornerstone/corner
    workflow: uitest
    enabled: true
    params: { target: https://app.staging.example.internal }
```

### Running it by hand

```bash
fleet automations                  # is it there, when does it next fire
fleet automations run uitest       # fire now: files tonight's issue
fleet automations disable uitest   # stop it without editing config
```

`run` only *files the issue*. The run itself starts on the next tick, like any
labelled issue. To watch it: `fleet watch`, or `fleet status`.

### Running one scenario by hand

There is no per-scenario runner, and there should not be: the pod's value is
that it walks the app the way a person does. To reproduce one scenario, edit a
copy of the suite down to that scenario and point the automation at it:

```yaml
    params: { target: https://app.staging.example.internal, suite: /tmp/one.yaml }
```

then `fleet automations run uitest`. The issue that is filed carries only that
scenario, and the pod walks only it.

### When it goes wrong

| symptom | what it means |
|---|---|
| issue filed with `needs-human` | `UITEST_USERNAME`/`UITEST_PASSWORD` are not in fleetd's environment |
| pod ejects with `set UITEST_USERNAME/UITEST_PASSWORD in /opt/fleet/.env` | same, but the pod got as far as typing |
| `unavailable: playwright is not installed for fleet-mcp` | step 3 above was not done on this node |
| `the pod's browser never answered .../json/version` | Chromium did not start in the pod: `docker exec <pod> cat /tmp/fleet-browser.log`, and check the image is #137 or newer |
| every scenario fails on a timeout after `login` passed | usually egress: the pod can reach the IdP but not the app. `iptables -S FLEET-EGRESS` and check the grant resolved to the address the app is actually on (docs/FLEET_ALGORITHM.md §14.2) |
| the same bug filed two nights running | the origin marker did not match — check the scenario id in the filed issue against `automations/ui-tests.yaml` |

Never point `params.target` at prod to "test the suite". Prod is filtered to
`read_only` scenarios automatically, but the run still signs in as a real user
against the app the customer is using.

## The consolidate automation (duplicate-code detector)

Weekly (Sunday 03:00 in `timezone`), the `consolidate` originator clones the
target repo, hashes every function body with names and constants normalised
away, and files the worst duplications as `type:consolidation` issues. See
FLEET_ALGORITHM §14 for the normalisation and every threshold.

**It ships disarmed.** Two switches, and they do different things:

```bash
# 1. Does the detector run and file issues at all?
#    config.yaml -> automations[name=consolidate].enabled: true
fleet automations                 # the row, its schedule, and whether it is on
fleet automations enable consolidate     # kv override, survives restarts

# 2. Does a *human-filed* type:consolidation issue start a run?
#    config.yaml -> labels.trigger: [bug, type:consolidation]
```

Enabling the automation is enough to put pods on the fleet's own findings:
the loop stamps `fleet:consolidate` on every issue it files and an
`automations[]` entry is the authority for its own label. `labels.trigger` is
only about issues people file by hand. Until it lists `type:consolidation` the
daemon logs, once:

```
workflow consolidate is skipped: its trigger labels type:consolidation are not
in labels.trigger bug, and config decides what may start a run
```

That line is correct and expected on a box that has not armed it.

### Run the detector by hand, without filing anything

The detector is pure and has no dependencies beyond the standard library, so it
runs against any checkout:

```bash
cd /opt/fleet
uv run python -m fleet.originators.consolidate ~/src/corner 10
```

It prints the ranking — `rank`, files, duplicated lines, how many distinct
bodies, and every copy with its line range. Nothing is cloned, written or filed.

To see what it *would* file without a clone or a network call, point the
originator at a local tree:

```yaml
# config.yaml, temporarily
  - name: consolidate
    originator: consolidate
    cron: "0 3 * * 0"
    repo: cornerstone/corner
    workflow: consolidate
    params: { root: /srv/checkouts/corner, max_groups: 3 }
```

`params.root` short-circuits the clone. Then `fleet automations run consolidate`
— which *does* file issues, so use it against a scratch repo first.

### Tuning it when it files noise

| symptom | knob |
|---|---|
| tiny helpers with a coincidental shape | raise `params.min_statements` (4) / `params.min_lines` (12) |
| the same vendored component family every week | add its directory to `params.paths` exclusions by narrowing `paths` |
| too many issues at once | lower `params.max_groups` (5); `originate.max_proposals` (20) is the hard cap |
| an issue that is not a real duplicate | the pod should `**DECLINED:**` it — that is a good outcome, and the `fleet.origins` key stops it being re-filed |

### When a consolidation attempt fails verification

`verify failed: tests-green-unmodified: …` has exactly four forms, and each
says what actually happened:

| reason | what the pod did |
|---|---|
| `a test file was committed: <paths>` | it edited a test to make the refactor pass. This is the failure the change class exists to catch — read the diff before re-queuing. |
| `no green tests.run against=branch after the last commit` | it ran the suite and *then* committed. Usually harmless; the next attempt just needs to run the tests last. |
| `no commit was recorded` / `no committed paths were recorded` | it pushed without going through `git.commit`, or produced nothing. The gate fails closed on purpose. |

The gate is computed from the ledger, not claimed by the pod, so it cannot be
satisfied by recording evidence:

```sql
-- what the gate actually read for one attempt
SELECT id, ts, payload->>'tool' AS tool, payload->>'passed' AS passed, payload->'paths'
FROM fleet.events
WHERE attempt_id = '<attempt>' AND kind = 'tool.call'
ORDER BY id;
```

## The `triage` automation

What it is: the untriaged half of corner's backlog entering the fleet
(docs/AUTOMATIONS.md §5.6). Every 30 minutes the `triage` originator selects
open issues in `automations[].repo` that carry **no** `priority:*`, **no**
label in `labels.trigger`, none of `labels.skip`, and no `fleet:*` label; it
takes the oldest `params.max_batch` (15) and files **one** issue,
`Triage batch <date> (N issues)`, labelled `fleet:triage`, carrying an index
table and each issue's opening 700 characters (`params.excerpt_chars`) so the
pod needs no per-issue read tool. That issue's
workflow (`workflows/triage.yaml`) runs a pod against `prompts/triage.md`,
which labels each listed issue, comments one line of rationale on it, posts a
table on the batch issue and closes.

**Before you enable it**, create the labels it needs. `_label_ids` raises a
404 for a label the repo does not define, so a batch filed with a label that
does not exist fails outright, and a pod applying one fails its call. Checked
against `cornerstone/corner` on 2026-09-04: every label the rubric names
exists (`bug`, `type:feature`, `type:chore`, `question`, `proposal`, `ui`, all
six `area:*`, all four `priority:*`) **except two**:

```bash
# fleet:triage — the batch issue's own trigger label
# needs-human  — what the rubric applies below the confidence bar
for L in fleet:triage needs-human; do
  curl -sS -X POST -H "Authorization: token $GITEA_TOKEN" \
    -H 'Content-Type: application/json' \
    "https://git.example.internal/api/v1/repos/cornerstone/corner/labels" \
    -d "{\"name\": \"$L\", \"color\": \"#ededed\"}"
done
```

`needs-human` is already in `labels.skip`, so an issue the pod sends to a human
is also an issue no run will ever open on — which is the intent.

It ships `enabled: false`. Switching it on writes labels on issues humans
filed, so watch one batch first:

```bash
fleet automations                       # next fire, last status, filed count
fleet automations run triage            # fire once, now, without waiting
fleet automations enable triage         # kv override; survives a restart
```

Reading what it did:

```bash
# the batch issues it has filed, newest first
tea issue list --repo cornerstone/corner --labels fleet:triage --state all
# its dedup ledger: the batch keys, plus one `triage:<repo>#<n>` marker per
# issue it has already put in a batch
psql "$FLEET_PG_URL" -c "select key, issue, created_at, seen_count
                         from fleet.origins where originator = 'triage'
                         order by created_at desc limit 40"
```

**If it stops batching anything**, the marker is the first thing to check: an
issue is suppressed while a `triage:<repo>#<n>` row younger than
`params.retriage_after_h` (168h) exists for it. That is deliberate — a batch
in flight must not be re-filed every 30 minutes — and it is self-healing: a
batch whose pod never ran releases its issues after a week. To release them
now, delete the markers:

```sql
DELETE FROM fleet.origins WHERE originator = 'triage' AND key LIKE 'triage:%';
```

**If the labels it applies are wrong**, the rubric is the fix, not the
originator: edit `prompts/triage.md` and let the next batch run. The
originator makes no judgements at all — it only selects, caps and lists.
Nothing it does removes a label (the pod is told the same, with one exception
for conflicting `priority:*` labels), so a bad batch is corrected by
relabelling the issues by hand; there is no undo command and there does not
need to be.

## The `ci-failure` automation

A red `master` becomes a `bug` issue that the fix workflow picks up on the
next tick (docs/AUTOMATIONS.md §5.1, FLEET_ALGORITHM §14). It polls every
120s, files at most 10 issues per firing, and **ignores PR-branch failures**
on purpose — a red PR already has an author looking at it.

```bash
fleet automations                       # is it enabled, when did it last fire
fleet automations run ci-failure        # fire now, without waiting for the poll
fleet automations disable ci-failure    # stop it (survives a restart)
```

**Turning it off in a hurry.** `fleet automations disable ci-failure` is the
switch. Use it when the runners themselves are broken: a wedged act-runner
fails every job of every push, and a wedged act-runner is one operator problem,
not ten bugs. `max_proposals: 10` bounds the damage, but ten wrong issues per
two minutes is still ten wrong issues.

**An issue that keeps reopening the same failure.** Each issue is keyed by
`sha1(workflow|job|normalised first error line)[:12]`, shown as **Fingerprint**
in the body and in the `<!-- fleet:origin ci_failure <key> -->` marker. If one
failure files two issues, its error line is not normalising to the same text —
diff the two **First error line** values and check what varies (a two-digit
number and a short hex id both survive normalisation on purpose). The fix is a
`params:` change in `config.yaml`, not an edit to the issue.

**No issues at all when master is red.** In order:

1. `fleet automations` — enabled? did it fire? what does `last_status` say?
2. The failure has to be on `params.branch` (default `master`). A run whose
   `path` is `…@refs/pull/N/head` is skipped by design.
3. The failure has to be *newer than the last firing*. A re-run of an old
   failure with an old `completed_at` will not re-file.
4. The error has to be inside the last `log_lines` (200) lines of the job log.
   A job that dumps 5 000 lines of build output after the failure will file an
   issue with a useless title rather than none at all.
5. `bug` must be in `labels.trigger`, or the issue is filed and never routed.

**Reading what it saw, by hand:**

```bash
TOKEN=...   # a Gitea token with repo read
API=https://git.example.internal/api/v1/repos/cornerstone/corner
curl -s -H "Authorization: token $TOKEN" "$API/actions/runs?status=failure&limit=5"
curl -s -H "Authorization: token $TOKEN" "$API/actions/runs/2410/jobs"
curl -s -H "Authorization: token $TOKEN" "$API/actions/jobs/19972/logs" | tail -200
```

Note the log path: it is `/actions/jobs/{job_id}/logs`, with no run segment —
`/actions/runs/{run}/jobs/{job}/logs` is a 404.

## Automations

An automation files Gitea issues on a schedule; everything after that is the
ordinary loop (label scan → workflow → run). Design: `docs/AUTOMATIONS.md`;
as-built thresholds: `docs/FLEET_ALGORITHM.md` §14–§17.

```bash
fleet automations                      # every configured one + its clock
fleet automations --json               # the same, for scripts
fleet automations run recap            # fire now (needs the daemon: --url, not --pg)
fleet automations disable logsweep     # stop it firing, without editing config.yaml
fleet automations enable  logsweep
```

The table columns are `name · kind · schedule · next fire · last fired ·
status · fired · enabled`. A dimmed row is disabled; a red one's last firing
errored, and `last_detail` (in `--json`, or `fleet.schedules`) says why.
`fleet watch` shows the next four firings on its footer.

**Turning one on.** Two switches, and they mean different things:

- `config.yaml`'s `automations[].enabled` — the durable, reviewed default.
  Everything except `ci-failure` ships `false` in `config.example.yaml`;
  turning one on in production is an edit to `/opt/fleet/config.yaml` on the CT
  and a `systemctl restart fleetd`.
- `fleet automations enable|disable <name>` — a `fleet.kv` override
  (`automation:<name>:enabled`) that wins over the file, survives restarts, and
  needs no deploy. This is the 3am switch for a noisy automation; the table
  shows both values (`enabled` vs `configured_enabled` in `--json`).

**Reading a firing.**

```bash
fleet automations --json | jq '.automations[] | select(.name=="logsweep")'
psql "$FLEET_PG_URL" -c "select * from fleet.schedules order by name"
psql "$FLEET_PG_URL" -c "select * from fleet.origins where originator='ci_failure' order by last_seen_at desc limit 20"
```

`fleet.origins` is the dedup ledger: one row per `(originator, key)` with the
issue it filed and how many times it has been seen since. A `seen_count` that
keeps climbing on a **closed** issue means the fix did not hold — the
originator deliberately does not re-file, so that counter is the signal.

**Symptoms.**

| symptom | cause | what to do |
|---|---|---|
| a row's `fired` never moves | disabled (file or kv), or its clock has not come round | check `enabled` vs `configured_enabled`; for cron, `next_fire_at` |
| `status: error`, `detail: LookupError: no originator named …` | the originator module is not deployed (WP-C not merged yet) | disable that automation, or merge its package |
| it fires but files nothing | everything it proposed was a duplicate | `deduped` in the `originate` event; `fleet.origins` has the issues |
| `capped at N of M proposals` | the originator proposed more than `originate.max_proposals` | that is a bug in the originator, not a tuning problem — read what it proposed before raising the cap |
| an issue was filed with no labels | the token could not create them on that repo | the warning names the labels; create them by hand, then re-label the issue so it triggers |
| a cron automation fired right after a restart | someone set `fire_on_start: true` | that is the only way it happens; the default persists `next_fire_at` and waits |
| a cron fires an hour off after March/November | `timezone:` is wrong or unset | it defaults to `America/Denver` and an unknown zone fails the config load |

**Report-shaped runs** (`recap`, `uitest`, `triage`, `release`) produce no
commits. Their run ends `done` on the evidence `report-posted` — the pod
commented on its issue or filed one — and `close` says *"Reported by the …
workflow"*, never "merged". A parked one with the reason *"no report posted"*
means the pod finished without saying anything; that is a prompt or model
problem, not a missing diff.

## Current limits and review behavior

- **Independent review gates acceptance.** Routine review uses a local model
  with a separate critic prompt; paid routing is bounded. Advisory does not
  approve. Supervised workflows park even an approved final PR for operator
  landing. See [model routing](MODEL_ROUTING.md).
- **Scheduled reports are not installed by `fleet digest`.** That command
  prints a current snapshot. The proposed [self-review and delivery](design/2026-09-09-learning-recursive-planners.md#scheduled-self-review-and-delivery)
  needs a durable schedule, report store and delivery tracking. No recurring
  delivery was enabled by the documentation update.
- **Crew graphs are predefined and single-repository.** Recursive planners and
  discovery/report tasks are proposed; see [crew limits](crews.md#declaring-a-graph).
- **One node.** `node: { name: fleet-1, ... }` is singular by design (spec
  Appendix: "absorbing A1... deferred", "per-node fleet-agent... deferred").
  No multi-node scheduling, affinity or controller failover — if the `fleet` LXC is down,
  nothing runs, and there's nothing to load-balance across yet.
- **No GPU utilization in the panel.** `fleet watch`'s model-plane pane
  computes KV/seqs from leases and `fleet.models`, not from `nvidia-smi` —
  there's no SSH path built in v1 to sample GPU util directly (see spec
  "GPU util is not in v1 (no ssh)").


## Routine review and requested deep review

Routine `bugfix` and `feature` reviews use `prompts/critic.md`: one local-first
reviewer investigates and verifies its own suspected findings. Their native
Agent grant is empty, dsh spawn/fork tools are disabled, and the normal
`local_call_tokens` / `paid_call_tokens` budgets apply. The 1.5M per-stage
Ultrareview override and its enlarged example paid run/day caps were removed
following the operator's explicit single-reviewer decision.

A full deep review runs only on an explicit request, as a watched local Qwen
run. It is not an automatic review stage, including on risk routes, and no
production deep-review command is introduced here. The conductor prompt for it
and its original design notes are not part of this repository. The
watched trial completed eight of twelve finders in 30 minutes and never
reached verification; it does not validate automatic landing. See the
[review-depth policy](design/2026-09-11-review-depth-policy.md) for the current
contract.

The existing risk-specific adversary and merge gates still apply. Stage
`pod.effort` controls dsh reasoning effort; it does not choose the number of
reviewers. `fleet graph --gantt <run|#issue>` shows elapsed work. Unbound
`tests-red-green` / `build-log` evidence is repaired against frozen HEAD before
the critic, without starting a new author.

## Supervised batches of bugs and small features

Use `fleet run cornerstone/corner#1686 --workflow supervised-feature` for a
curated feature or `--workflow supervised-bugfix` for a bug. These workflows
have no label triggers: they do not enable every feature issue automatically.
They retain the implementation, regression evidence, CI, and independent
review stages. A held review returns to the author; an approved or advisory
review parks the run with its PR open for the operator to review and land.
The ledger retains the actual review verdict; the parked label remains
`review:advisory` because automated approval is insufficient in this mode.

Before dispatch, inspect issue comments and existing PRs, including merged PRs;
open issues can track remaining operations after the code already landed.
Dispatch dependencies in order, and keep overlapping changes serial. Use the
UI change class with tests-red-green, build-log, and screenshot evidence;
UI authorization does not replace regression tests. Keep external account
setup, production data rewrites, and migrations in their dedicated workflows.

The operator reviews the complete diff and tests, checks all required CI jobs
on the current PR head, and lands through Gitea's protected merge endpoint.
For ranking, identity, data access, and deployment changes, trace callers and
failure paths and independently reproduce the key regression. Recheck the
head SHA before merging; an earlier review does not approve later pushes.
After merging, verify the deployment and close only the acceptance criteria
actually completed. `fleet graph '#1686' --tree` retains the run's evidence
and review history even after the PR is manually landed.


### Restarting an interrupted attempt

The same attempt reuses its verified checkout, including unpushed commits,
staged changes and evidence artifacts. Its previous DSH home moves to
`workdir/logs/<attempt>-history/<unique-id>/`, and the next invocation receives
a fresh template home. This avoids both counting an old session twice and
merging package symlinks into an already populated profile. Homes from failures
before a session starts are archived too. The workspace event records
`archived_dsh_home`; any stored transcript pointer follows its archived file.
The archive includes old profiles/settings and may be larger than a transcript;
inspect these recovery archives when managing the node's retained logs.

### Screenshots in sandboxed attempts

`browser.screenshot` runs Node Playwright inside the attempt's existing pod,
where its development server is reachable. The MCP server writes the returned
PNG through the workspace/fence checks and records the actual HTTP result;
error pages never satisfy screenshot evidence. The target repository must have
its Playwright dependency installed at the workspace root or in `client/`.

Use the browser-equipped `fleet-pod:3` image (or a later verified image), with
Playwright matching the repository's version. `fleet-pod:2` has no browser
binaries; host Python Playwright does not repair that pod. Verify the selected
image with `VERIFY_ONLY=1 TAG=fleet-pod:3 bash deploy/pod/build-pod-image.sh`.
Existing MCP processes need the updated tool code, and existing pods retain
their original image. Coordinate rollout with active attempts; do not restart
an attempt just to install this capability without preserving its work.

Capture the relevant application state after the app is running; a generic
page or infrastructure probe is not evidence for a UI issue. A screenshot
complements the required regression tests and build log, and still requires
review of what the image actually shows.


## GPU capacity and explicit reservations

GPU 0 (`Qwen3.8-27B-FP8@a`) and GPU 1 (`Qwen3.8-27B-FP8@b`) are available
for Fleet workloads. Keep `model_plane.reserved_deployments: []`. The operator
confirmed this policy on 2026-09-12: CODS voice, chat, and training have no
automatic GPU priority or exclusive reservation. Repository queue priority does
not imply hardware ownership.

`model_plane.reserved_deployments` lists serving deployment names that Fleet
must not lease. Use it only for a new explicit operator reservation. Selection,
pinned retries, review seat checks and direct admission all respect it, including
zero-token reservations. Existing attempts are allowed to finish; the setting
never cancels or evicts them. Keep the deployment row for accounting and probes.

Apply changes through the normal drained restart. After releasing a reservation,
verify the model endpoint is healthy and new Fleet leases appear on the returned
deployment. Existing running work must finish normally; changing this policy is
not authorization to kill a training process or a Fleet pod.
