<h1 align="center">
  <img src="docs/img/banner.svg" alt="fleet" width="100%">
</h1>

<p align="center">
  <b>A headless daemon that runs coding agents against a Gitea issue tracker, with a terminal control plane.</b>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#what-it-does">What it does</a> ·
  <a href="#using-it">Using it</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#configuration">Configuration</a> ·
  <a href="#status-and-limits">Status</a> ·
  <a href="#built-on">Built on</a> ·
  <a href="#documentation">Docs</a>
</p>

![The fleet watch dashboard over the seeded demo scene](docs/img/fleet-watch.png)

*`fleet watch` over the demo data that the quick start loads.*

`fleetd` watches a Gitea issue tracker for labelled issues and hands each one to a coding
agent running on a model you host. Every attempt, every call to Fleet's tool server and
every token is recorded in Postgres, and nothing is merged until it has passed evidence
checks, CI and an independent review. There is no web UI: you watch and steer the daemon
from a terminal.

A *run* is one issue going through a workflow. Each try at it is an *attempt*, carried out
by a *pod*: one agent process in its own workspace. *Admission* decides when a queued
attempt may start, a *parked* run has stopped for a person, and *fences* are paths no
agent may commit to.

> **Status:** a reference implementation that has run one team's work since September
> 2026, not a supported product. The agent is not sandboxed by default. Read
> [Status and limits](#status-and-limits) and the warning under
> [Configuration](#configuration) before planning to run it.

## What it does

- **From labelled issue to merged pull request.** A labelled issue becomes a run:
  implement, verify, push, CI, independent review, merge, close. Supervised workflows stop
  after review and leave the merge to a person.
- **Runs on models you host.** Pods talk to any OpenAI-compatible endpoint; Fleet was
  developed against [vLLM](https://github.com/vllm-project/vllm). Each attempt is pinned
  to one model deployment, and admission can reserve context (KV-cache) room on it before
  the pod starts.
- **A durable ledger.** Runs, attempts, events, routes and claims live in Postgres. The
  sentinel renews each attempt's lease while its harness runs. If the daemon dies, the
  lease expires and the attempt is queued again at the same attempt number, a bounded
  number of times.
- **Gates before a merge.** A merge needs complete evidence for the current head (for
  example a test that failed on the base and passes on the branch, or a screenshot for a
  UI change), green required CI, a head that contains the current base, an independent
  approval of that exact commit, no overlap with another pod's active path claim and, for
  configured risk classes, a second, adversarial approval.
- **A policy-checked tool server.** Agents commit, push, open pull requests, run tests and
  take screenshots through `fleet-mcp`, an [MCP](https://modelcontextprotocol.io) server
  started for each attempt. The attempt's tool allowlist, pause flag and budgets are
  re-read on every call, and a commit that touches a fenced path is refused.
- **Budgets and failure classes.** Each run has token, wall-clock and attempt limits, and
  there is a daily token budget. Every failure is classed as infra, harness, model or
  task. Infra and harness failures retry without using up an attempt, and the same
  failure twice parks the run.
- **Agents can ask.** An agent can ask a question and wait. The question appears in the
  dashboard and in `fleet q`; if nobody answers in time, the run is parked.
- **A sandbox, off by default.** With `sandbox.mode: docker` each `dsh` attempt runs in a
  throwaway container with CPU, memory and process limits and none of the daemon's
  credentials, only a per-attempt token for its own tool server. The tool server moves to
  the host, and the network policy admits the configured internal endpoints, drops other
  private address ranges and allows the public internet on ports 80 and 443. Without the
  sandbox the agent runs on the host: see the warning under
  [Configuration](#configuration).
- **Path claims between agents.** Pods can claim the paths they intend to edit. An
  overlapping claim shows as `⚑ contested` for both pods, and a merge waits while its
  changed files overlap another pod's active claim.

## Quick start

This needs only Docker with the Compose plugin. It builds the `fleet` CLI from this tree,
starts a throwaway Postgres that publishes no port, applies the schema, loads a demo scene
and shows the dashboard. Nothing talks to an issue tracker or a model.

```bash
docker compose up -d                                  # build, start Postgres, migrate, seed
docker compose run --rm fleet watch                   # the dashboard: ? lists the keys, q quits
docker compose run --rm fleet watch --once --width 100 --height 30   # or print one frame as text
docker compose down -v                                # remove the containers, network and data
```

The scene is a fixture (`src/fleet/cli/demo.py`): no pod is running and no agent is
called. No daemon runs either, so about a minute after seeding the header shows the
daemon as down. Try `a` for the questions, `Enter` on a pod for its detail and `g` for the
list of pods; `Esc` goes back. Keys that change something write only to the demo database.
These commands were run with Docker 29 and Compose 2.40 on Linux. To run real work, see
[Configuration](#configuration).

## Using it

### The dashboard

`fleet watch` is where you watch and steer the fleet. From top to bottom it shows:

- **Header:** how many runs are blocked on a person, whether the daemon is up, the
  running, queued, held, parked, rejected and done counts, and tokens per minute.
- **Fleet:** totals, today's funnel (queued, pull requests, approved, merged), tokens per
  minute over the last two hours, and failures by class.
- **Model plane:** each model deployment with its KV-cache use and active sequences, and
  the day's token budgets.
- **Pods:** one tile per active attempt with its state, model and harness, wall-clock and
  token budgets, and last activity. `[ANSWER]` marks a pod waiting on a question.
- **Events, questions, and held or parked runs** along the bottom.

| Key | Action |
| --- | --- |
| `j` / `k` | Select a pod |
| `Enter` | Detail view |
| `g` | Pods graph |
| `a` | Questions, grouped by pod |
| `v` | Switch between tiles and rows |
| `m` | Say something to the selected pod |
| `t` | Transcript tail |
| `x` | Pause the selected attempt |
| `e` | Eject the selected attempt (asks first) |
| `C` | Edit the attempt's tool allowlist |
| `P` | Pause everything (asks first) |
| `r` | Refresh now |
| `?` / `q` | Help / quit |

Every key that changes something writes an event recording who pressed it.

### Commands

| Command | What it does |
| --- | --- |
| `fleet status` | One screen: header, pods, questions, held and parked runs |
| `fleet watch` | The live dashboard |
| `fleet q [QID [ANSWER]]` | List the open questions, read one, or answer it (`fleet q QID 2` picks the second option) |
| `fleet run OWNER/REPO#ISSUE` | Queue a run now; admission still applies every budget and limit |
| `fleet pause [RUN]`, `fleet pause --all [--drain]` | Pause one attempt after its current tool call, or the whole fleet |
| `fleet resume [RUN]`, `fleet resume --all` | Undo a pause |
| `fleet eject RUN "reason"` | Stop an attempt and decline it |
| `fleet say RUN "text"` | Send a message to a running pod; it reads it on its next tool call |
| `fleet attach RUN` | Join the terminal of a pod queued with `fleet run --interactive` |
| `fleet caps RUN [+tool] [-tool]` | Show or edit an attempt's tool allowlist |
| `fleet held` | Current blockers and the review and park history |
| `fleet merit` | Merit score per model, prompt version, effort and area |
| `fleet workflows` | List every workflow file and validate it |

`RUN` is a run id (`7f3a`), an attempt id (`7f3a.2`) or the run's name, as shown on its
pod tile. `fleet --help` lists the rest.

The CLI talks to the daemon's HTTP API (`--url` or `FLEET_URL`), or straight to Postgres
with `--pg` or `FLEET_PG_URL`. Through the API, commands that change something need the
admin token in `FLEET_ADMIN_TOKEN`.

## How it works

![Fleet architecture](docs/img/architecture.svg)

- **`fleetd`, the daemon.** One headless process. Its reconcile loop discovers labelled
  issues, expires leases and questions, admits work against model capacity and budgets,
  follows CI, starts reviews, submits the verdict, merges and closes
  (`src/fleet/reconcile.py`). The same process serves the HTTP API that the CLI uses.
- **The sentinel.** Runs inside the daemon around each attempt. It builds the context
  pack (the issue, its comments, earlier attempts and the evidence so far), provisions a
  workspace on a branch, starts the harness, keeps the lease alive, enforces the policy
  and budgets, and classifies the failure if there is one (`src/fleet/sentinel.py`).
- **Pods and harnesses.** A pod is one attempt's agent: a harness running in its own
  workspace. The default harness is [`dsh`](https://github.com/deepseek-ai/deepseek-harness),
  the DeepSeek Harness. `claude-code` runs the paid tier, which handles escalated reviews
  and escalated tasks, and `runner` runs data jobs that are not agents.
- **`fleet-mcp`, the tool server.** An MCP server started for each attempt, exposing git,
  tracker, test, build, browser, review and coordination tools (`src/fleet/mcp_tools/`).
  It re-reads the attempt's policy before every call and writes an event for each one.
  When pods are sandboxed it runs on the host, and the pod holds only a URL and a
  per-attempt bearer token. Otherwise it is a child process of the harness.
- **The ledger.** Postgres tables `fleet.runs`, `fleet.attempts`, `fleet.events`,
  `fleet.routes`, `fleet.claims`, `fleet.models` and others, defined in
  `src/fleet/db/schema.sql`.
- **Workflows.** The files in `workflows/` define the stages, prompts and tool allowlists
  of each kind of work: `bugfix`, `feature`, their supervised variants, `triage`,
  `uitest`, `release` and others.

![Life of a run](docs/img/run-lifecycle.svg)

The state names are the ones in `src/fleet/model.py`. Section 3 of
[`docs/IMPLEMENTATION.md`](docs/IMPLEMENTATION.md) is the original transition table, and
[`docs/FLEET_ALGORITHM.md`](docs/FLEET_ALGORITHM.md) records where the behaviour as built
differs from it.

## Configuration

> **Warning: the sandbox is off by default.** With `sandbox.mode: none` the agent runs on
> the host as the daemon's user, with its own shell tool and no permission prompts, and it
> inherits the daemon's environment, including the tracker token, the Postgres URL and the
> admin API token. The tool allowlist and the fences then govern only what goes through
> `fleet-mcp`. Run it that way only on a machine, and with credentials, that you are
> prepared to hand to a model. `sandbox.mode: docker` with `sandbox.require: true` is the
> isolating setup; interactive pods and the Claude Code reviewer are not boxed even then.
> See [`docs/SANDBOX_ALGORITHM.md`](docs/SANDBOX_ALGORITHM.md).

### Requirements

- Linux. These notes were checked on Debian 12.
- Python 3.12 or newer, and `uv`.
- PostgreSQL. Versions 15, 16 and 17 have been used.
- A Gitea instance with Actions, and two bot accounts: one that opens pull requests and
  one that approves them.
- An OpenAI-compatible model endpoint.
- The `dsh` harness on Node 22: `npm i @deepseek-ai/dsh --prefix /opt/fleet/dsh` (see
  `deploy/pct-create.md`).
- Docker, only if you turn the sandbox on, and the `claude` CLI, only for the paid tier.

### The smallest config

`config.quickstart.yaml` is the smallest config that loads, with a comment on each
setting. Its core is:

```yaml
pg_url: postgresql://fleet@localhost:5432/fleet

gitea:
  url: https://gitea.example.com
  token_env: GITEA_TOKEN                     # the variable holding the bot's API token, never the token itself
  bot_login: fleet-bot
  reviewer_token_env: FLEET_REVIEWER_TOKEN   # a second bot that approves; Gitea does not let the author

repos:
  - your-org/your-repo    # polled for labelled issues

labels:
  trigger: [bug]          # issues carrying one of these labels start a run

models:
  ic: your-model          # the implementer tier: what pods run on, routine review included
  review: claude-opus-5   # the paid tier, run by claude-code: escalated reviews and tasks

harness:
  ic: dsh
  review: claude-code

api:
  host: 127.0.0.1         # read endpoints need no token; keep the API off public interfaces
```

[`config.example.yaml`](config.example.yaml) shows every key with the reason behind it.

### From the demo to a first real run

The steps below come from reading the code and the runbook. Outside the original
deployment they have not been run.

1. Apply the schema: `fleet --pg "$PG" db migrate`.
2. Add a row for your model to the `fleet.models` table. A model's endpoint lives there,
   not in the config; see "Change the served model" in
   [`docs/RUNBOOK.md`](docs/RUNBOOK.md).
3. To have admission check capacity, set `model_plane.kv_pool_tokens` for the model to
   the KV-cache size your model server reports. Without it the capacity check is skipped.
4. Export the tokens the config names: `GITEA_TOKEN`, `FLEET_REVIEWER_TOKEN`, and
   `FLEET_ADMIN_TOKEN` for the API.
5. Start the daemon with `FLEET_CONFIG=config.quickstart.yaml fleetd`.
6. Point the CLI at it with `fleet --url http://127.0.0.1:8300 watch`. The built-in
   default URL is a placeholder.

## Status and limits

Fleet has run in production since September 2026 for the team that built it. As of
2026-11-19 its ledger holds about 4,250 ended runs across all workflows. The two code
workflows, `bugfix` and `feature`, account for 2,854 of them:

| How the run ended | Runs | Share |
| --- | ---: | ---: |
| Fleet merged the pull request after its own gates | 358 | 13% |
| A person merged the pull request outside Fleet | 495 | 17% |
| Closed with no new merge: the issue was already closed or already fixed | 250 | 9% |
| Parked for a person | 1,169 | 41% |
| Declined | 582 | 20% |

The rest are other workflows, such as document extraction, triage, recaps, UI tests and
trials.

It is published as a reference, not a supported product:

- **Issue tracker.** The client in `src/fleet/gitea.py` speaks the Gitea API (issues,
  labels, pull requests, reviews, Actions). Another tracker means porting that client.
- **Model endpoint.** `model_plane` in `config.example.yaml` lists OpenAI-compatible
  deployments with their capacity. Here those are vLLM instances on self-hosted GPUs.
- **Harness.** The default implementer harness is `dsh`, expected under `/opt/fleet/dsh`.
  The paid tier uses `claude-code`. See `harness:` in `config.example.yaml`.
- **Sandbox image.** No prebuilt pod image is published, and the build in `deploy/pod/`
  is pinned to a base image by content ID and to a mirror of the `dsh` source. On another
  machine you would have to build and pin your own base first; see
  `deploy/pod/source/REVIEW.md`.
- **Deployment.** `deploy/` and the deploy job in `.gitea/workflows/ci.yml` assume a
  Proxmox LXC reached over SSH. CI is defined for Gitea Actions only.
- **Defaults and docs.** The defaults in `config.example.yaml` and `src/fleet/config.py`
  describe that team's network, with placeholder addresses. The docs are working notes
  with dates, and the demo data describes that team's product.

## Built on

Fleet depends on these projects, and several of its design choices come from them:

- [dsh](https://github.com/deepseek-ai/deepseek-harness), the DeepSeek Harness (MIT): the
  default agent harness. `deploy/pod/source/` builds it for the sandbox image at a pinned
  upstream commit, with a reviewed lockfile, 16 pinned dependency overrides, upstream
  telemetry turned off and one patch.
- [Claude Code](https://github.com/anthropics/claude-code): the harness for the paid
  tier.
- [Model Context Protocol](https://modelcontextprotocol.io) and its
  [Python SDK](https://github.com/modelcontextprotocol/python-sdk): `fleet-mcp` is an MCP
  server.
- [vLLM](https://github.com/vllm-project/vllm): serves the self-hosted models over an
  OpenAI-compatible API. [LiteLLM](https://github.com/BerriAI/litellm) can sit in front
  of it.
- [Gitea](https://github.com/go-gitea/gitea) and Gitea Actions: issues, pull requests,
  reviews and CI.
- [PostgreSQL](https://www.postgresql.org) through
  [asyncpg](https://github.com/MagicStack/asyncpg): the ledger.
- [Docker and Compose](https://docs.docker.com/compose/) for the optional sandbox and the
  demo, and [Playwright](https://playwright.dev) for the browser tools.
- [aiohttp](https://github.com/aio-libs/aiohttp), [click](https://click.palletsprojects.com),
  [uv](https://github.com/astral-sh/uv) and [ruff](https://github.com/astral-sh/ruff).
- [btop](https://github.com/aristocratos/btop): the dashboard's layout is modelled on it.

## Development

Fleet is about 53,000 lines of Python under `src/` and 51,000 under `tests/`. The
database tests need a disposable Postgres database whose name contains `test`, `tmp` or
`ci`. Without `FLEET_TEST_PG_URL` the suite tries to start its own cluster (which `initdb`
refuses to do as root) and skips the database tests if it cannot. These commands were run
on Debian 12 with `uv` 0.9:

```bash
uv sync --locked --extra dev
uv run ruff check .

# point the suite at a throwaway database (PostgreSQL 15 worked here)
FLEET_TEST_PG_URL=postgresql://postgres@127.0.0.1:55433/fleet_test uv run pytest -q

# the dashboard from source, over seeded demo data
PG=postgresql://postgres@127.0.0.1:55433/fleet_demo
uv run fleet --pg "$PG" db migrate
uv run fleet --pg "$PG" demo --seed
uv run fleet --pg "$PG" watch --once --width 100 --height 30
```

Drop `--once` for the interactive dashboard.

## Documentation

- [`docs/FLEET_ALGORITHM.md`](docs/FLEET_ALGORITHM.md): the mechanisms as built, with
  source references.
- [`docs/SYSTEMS.md`](docs/SYSTEMS.md): the runtime architecture and the workflow catalog.
- [`docs/SANDBOX_ALGORITHM.md`](docs/SANDBOX_ALGORITHM.md): what the per-attempt sandbox
  does and why.
- [`docs/MODEL_ROUTING.md`](docs/MODEL_ROUTING.md): local review, paid escalation and
  their limits.
- [`docs/RUNBOOK.md`](docs/RUNBOOK.md): operating it (pause, eject, answer, add a repo,
  change the model, roll back).
- [`docs/IMPLEMENTATION.md`](docs/IMPLEMENTATION.md): the original build spec (schema,
  state machine, sentinel, harness protocol, tools, API, CLI, config). It is historical;
  the documents above describe what is deployed.

## How this code was written

Most of this code was written by coding agents under human direction and review. Fleet
watches its own repository too, so part of that work went through Fleet itself.

## Contributing

This is a reference release. Issues and pull requests are welcome, but there is no
promise of a response or of support.

## License

MIT; see [LICENSE](LICENSE).
