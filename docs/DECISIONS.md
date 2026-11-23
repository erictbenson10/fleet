# Decisions

One line per implementer call not covered by docs/IMPLEMENTATION.md.

## `fleet watch` refresh reads only visible attempts (2026-09-20)

- `stats_for_watch` scopes last-event, activity, sandbox and parked-event lookups to the attempt ids the panel actually draws, and held-verdict lookup to `held`/`advisory` rows (historical holds stay, including declined). The previous `DISTINCT ON (attempt_id)` over the whole event log was a full scan on every 5s refresh. `fleet watch` fetches status and healthz in one backend call; the paint loop holds the snapshot by reference (the watcher replaces the mapping, it does not edit it).

## Red-base gate lets the designated ci-failure merge (2026-09-20)

- `_withhold_for_red_base` withholds every merge into a red base except the issue stored on the `base_red:` record (the ci-failure originator issue `_escalate_base_red_issue` attached). That PR is the one thing that can unred the base; withholding it deadlocked corner#2770 after an approved review. Other approved work still waits.

## Issue resolution keys off the run, then prose (2026-09-20)

- `gitea.issue.resolve` treats merged PR M as the resolution of issue N when the run that opened M has `runs.issue == N`, when a run for N had its own PR closed as superseded by M, or when M's text names N. A fleet-stamped body may name N in prose (`Both #2307 and #2308 are resolved…`); a human PR still needs a verb-prefixed reference. `#N0` and `other/repo#N` stay misses. Ancestry and `tests.run against=base` on the current base head are unchanged (fleet#416).

## Probe failures are cached failures (2026-09-13)

- `probe_model` still *raises* on a transport error (the endpoint could not be asked), but `admit.probe_ok_cached` now catches it and records a truthful `probe_ok=false` with the current timestamp via the existing `record_probe`, instead of letting it propagate unrecorded: an offline deployment costs one slow probe per `probe_interval_s`, not one per eligible check, and recovers by the ordinary expiry (fleet#359 — a stopped deployment left the ledger reading `probe_ok=true` while every probe timed out). Fail-closed is unchanged: a probe that could not run still never grants, and a model that answers no (4xx/5xx, malformed body) was already recorded as a plain no. The "lookup failed: probe" reason is now for the store itself, not for the plane being down.
- `failure_reason` for a `dsh rc=1` tells the two causes apart: the pod output carrying a transport/timeout marker (`failure.looks_like_transport_failure`) gets `DSH_RC1_TRANSPORT_REASON` instead of the boot/effort verdict, so a stopped deployment no longer fingerprints as a `harness.effort`/adapter misconfiguration. The verdict is still a short, stable classifier string — the retrying classes never park on fingerprint (that bound is `max_same_n_retries`), so only the recorded text changes.

## Routine review depth (2026-09-11)

- The operator selected one local Qwen reviewer that verifies its own suspected findings for routine PRs; deep review requires an explicit request. The [review-depth policy](design/2026-09-11-review-depth-policy.md) supersedes the automatic twelve-finder wiring proposed in #302/#312. Default critic delegation is disabled at the native tool boundary; existing risk-specific gates remain.

## Learning and recursive planning (2026-09-09)

- The operator requested current documentation, durable aggregate learnings, scheduled daily or weekly self-analysis delivered to him, and consideration of recursive subplanners to preserve context. See the [design](design/2026-09-09-learning-recursive-planners.md); implementation details and example limits there are proposals, not deployed behavior.
- The runtime inspection verified `985cf15` on CT 100. Distinguish installed code, observed successful use, historical failures, and future requirements. No crew run was recorded at that inspection.
- Reuse the automation/report work tracked in Fleet #158 and #162 for scheduled review. The existing `fleet digest` is on-demand output and ntfy was disabled at inspection; neither establishes scheduled delivery.
- Proposed planner memory has a compact current checkpoint plus durable source events and artifacts. Subplanners own bounded subtrees; recursion inherits root budgets and policies and cannot approve its own implementation.
- The operator also requested an overnight UI workflow: agents follow standard flows with a test account, record the screen, and an independent judge checks every required flow. Extend the unmerged UI-test work in #163 with recordings and evidence-backed judgments; missing required flows cannot silently skip to green. See the [UI audit design](design/2026-09-09-overnight-ui-audit.md).
- The operator reports degrading UI/UX consistency as features ship (overlapping modals, resizing, formatting and animation) and requests exploration of code bloat/divergence. Add explicit interaction/design conformance to the UI audit and a companion code-health review. Treat existing #142/#166 consolidation work as a starting point; measure preserved behavior and reduced divergence, not lines deleted alone.
- The operator explicitly wants separate workflows feeding the same queue, with workers claiming eligible work as capacity becomes available. Keep UI journeys, UI/UX quality, code health, Fleet self-review, learning consolidation and daily recap independently schedulable and observable; share infrastructure and artifacts rather than combining their run identity.
- The operator requests priority for more urgent queued work, and retry/requeue resilience plus adaptation after failure. The [queue/recovery contract](design/2026-09-09-workflow-queue-recovery.md) defines proposed per-workflow/run priority, lease-based claims, bounded failure-class retries, checkpoint/artifact reuse, manual controls and planner escalation. Existing CODS priority and operator pauses remain authoritative.
- The operator explicitly requested an agent-authored literal UI checklist and state restoration: create a campaign, generate/validate its report, then delete the test-created resources. Record created IDs and compensations durably, preserve pre-existing data, recover cleanup after failure, and require a verified before/after state comparison for all-pass. See the [checklist](ui-test-checklist.md).

## Crews and workflow graphs (2026-09-09)

- The operator accepted **crew** for the pods collaborating on a run and **workflow graph** for their task/dependency/handoff structure. Workflow = reusable definition; run = execution; task = durable work; pod/attempt = execution of that work. This vocabulary does not rename existing storage or CLI identifiers.
- Keep CI repair in existing bugfix/feature workflows and their supervised variants. A separate `ci-fix` workflow is not needed; address diagnostics, permissions, continuation, and state reconciliation there.
- Record durable fanout/join, addressed crew messaging, explicit handoffs, complex-change integration, and recovery in the [crew design](design/2026-09-09-crews-workflow-graphs.md). Initially requirements, their implementation was deployed in `985cf15`; remaining limits and real-run validation must be stated separately.
- The operator prioritizes minimizing Claude credits and unnecessary holds: prefer local review/advice, use bounded paid escalation, and validate routine role permissions before dispatch while preserving test/review gates and deliberate pauses. Add an on-demand read-only advisor role and evaluate dsh against a compatible harness with the same model and task conditions before claiming it helps or replacing it; see R7–R10 of the crew design.

## WP1 spine (2026-09-03)

- `store.transaction()` carries its connection in a `ContextVar`, so every Store method joins an open transaction without a `conn=` parameter; nesting reuses the outer transaction.
- Generic state transitions reuse the closed §2.1 event vocabulary rather than adding a kind: `pushed→push`, `ci_wait→ci`, `merged→merge`, terminal→`attempt.end`, a failure→`failure`, everything else→`attempt.start`; the payload always carries `state` and `prev`.
- `update_attempt_state` treats `failure_class`/`outcome`/`reason` of `None` as "leave unchanged" and adds a `clear_failure: bool` keyword for the same-`n` retry path (the frozen signature is unchanged, the keyword is additive).
- `add_tokens` writes a `budget` event carrying the delta and the model's tier, because the tokens/min graph and `budget_today()` must attribute spend to a minute and a tier after an attempt closes.
- Extra (non-frozen) Store methods the other packages will need: `get_open_run`, `set_run_state`, `next_attempt_n`, `latest_attempt`, `set_lease`/`extend_lease`/`clear_lease`/`list_expired_leases`/`leased_attempts`/`kv_reserved`, `record_probe`.
- Conflicts the schema is designed to produce surface as typed exceptions: `RunConflict` (second open run on an issue), `BranchConflict` (partial unique index), with `lease.LeaseConflict` wrapping the latter.
- `admit`'s `labels` and `open_pr` lookups default to *absent* (their check is skipped) rather than to a stub answer: with no Gitea client wired there is nothing to be uncertain about, and the route row is the authoritative owner decision. A supplied lookup that raises is always fatal to admission.
- `probe_model` returns False for an HTTP error but lets transport errors propagate, so `admit` can distinguish "the model said no" from "we could not ask".
- `failure.classify` sends an unrecognised exception to `harness`, not `task`: withholding on uncertainty means never consuming an attempt on a failure we cannot place.
- Fingerprint normalization strips ANSI, tmp paths, hex ≥ 7 chars and *all* digit runs (unanchored), so "30s" and "31s" fingerprint alike; otherwise the same failure never parks.
- `config.py` uses pydantic `extra="forbid"`: a typo in a P6 change-controlled file must fail loudly, not silently misconfigure.
- Added two config keys beyond §8: `tick_s` (§9 names the default but §8 omits the key) and an `api:` block (§6b names `api.port`); `config.example.yaml` carries both.
- `runs.name` is added to `CREATE TABLE` *and* as an idempotent `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ... DEFAULT ''`, so databases created before the column migrate forward.
- `create_run` derives `name` from a `title=` kwarg via `slugify`, and falls back to `issue-<n>` so the NOT NULL column is never empty.
- `stats_for_watch`'s per-attempt `activity` prefers the latest `tool.call`/`evidence`/`question` event and falls back to the latest event of any kind, so a pod that has not called a tool yet still reads as something.
- `ruff` excludes `docs/` (it held one-off canvas generators, not shipped code; those are not part of the public copy).
- WP1's tests for `config`, `probe` and `notify` live inside `tests/test_admit.py` (admission's inputs) and the `slugify`/`activity_phrase` tests inside `tests/test_store.py`, to stay within WP1's owned test paths.

## WP3 fleet-mcp (2026-09-03)

- **Paused vs denied.** The allowlist is checked *before* the handler (a denied tool has no side effect); `paused` is checked *after* it, so the call that observes the pause still runs and then returns the tool error `paused` — §4.4's "stop after the current call" read literally. The `tool.call` event for that case carries `ok=false, error=paused, ran=true`.
- **Closes-strip happens once, at `git.commit`.** Rewriting unpushed history at push time (filter-branch, a scripted rebase) is fragile in a workspace an agent still holds, so `git.push` only *verifies*: any unpushed commit still matching the §4.6 pattern is refused with the offending SHAs and subjects listed, and the agent amends. `gitea.pr.open` and `gitea.comment` strip their text too.
- **`class` on the wire.** `class` is a Python keyword, so `ask`/`request_approval` declare `q_class` with a pydantic `validation_alias=AliasChoices("class", "q_class")`; the published JSON schema and the accepted argument name are both `class`, exactly as the §6 table says.
- **Fence scope.** Fences are enforced on `git.commit` (the explicit `paths`, or every path `git add -A` would sweep up, read from `git status --porcelain`) and on `browser.screenshot`'s output path. A trip is counted from the attempt's own `tool.call` events, not from process memory, so a restarted server still declines on the second one.
- **Fence matching.** A pattern ending in `/` is a directory prefix; anything else is fnmatch'd against both the whole repo-relative path and any suffix of it, so `.env*` catches `client/.env.local` as well as a root `.env`.
- **`tests.run --against base`** checks the merge-base out into a throwaway `git worktree` (never the pod's own tree) and records `{against, passed}` in its `tool.call` payload. `tests-red-green` is derived by reading that payload back: a base run that failed followed by a branch run that passed, in one attempt. A failing command is a *successful* tool call (`ok=true, passed=false`); only a timeout is a tool error.
- **Question TTL.** `ask`/`request_approval` poll every 2 s (`ToolContext.answer_poll_s`, lowered in tests). An answer returns the attempt to `running`; a TTL expiry leaves it in `needs_answer` and returns `{"answered": false, "fallback": …}` — parking or declining a timed-out question is the reconcile loop's call (§9.4), not the tool's.
- **Command timeout** defaults to 900 s (`ToolContext.cmd_timeout_s`, overridable per call with `timeout_s`), because §6 requires *a* timeout but names none.
- **Artifacts** (test/build logs, screenshots, the commit-message file) live in `<workdir>/.fleet/artifacts/` so evidence travels with the workspace, and `.fleet/` is added to `.git/info/exclude` on first use so `git add -A` never commits fleet's own logs — a local ignore, so the repo's `.gitignore` is untouched.
- **Gitea is injected, never imported at the boundary.** `GiteaLike` is a structural protocol over the five methods the tool surface needs; `fleet-mcp` builds a real `GiteaClient` only when a URL *and* a token are present, and the gitea tools answer `unavailable` otherwise rather than failing at import. `partial` files its children through the same client directly, so they do not consume `gitea.issue.create`'s per-attempt quota of 5 (it has its own cap).
- **Every tool returns a structured dict**, so the SDK publishes an output schema and a harness can read `structured_content` instead of parsing prose.
- **`announce` writes `kind='announce'` as a plain string.** `model.EventKind` is WP1-owned and frozen; `Store.add_event` accepts `EventKind | str`, so the §6a addition needs no edit to `model.py`.
- **Claim overlap** (§6a): two globs overlap when either fnmatches the other's literal prefix (both directions) or one literal prefix is a path-prefix of the other. Deliberately over-eager — a false `contested` costs a note in a tool result, a missed one costs a merge conflict.
- **`announce kind=outcome` mirrors to Gitea best-effort**: the broadcast has already landed in the ledger, so a Gitea outage returns `{"ok": true, "mirrored": false, "mirror_error": …}` rather than failing the tool.
- **Claims are released** by `eject` and by the second-fence decline as well as by the reconcile loop's `store.release_claims(attempt_id)`, so a pod that ends through the tool surface never leaves a stale claim behind.
- **WP1 files touched, by request of the coordinator (§6a addition):** `db/schema.sql` gained the idempotent `fleet.claims` table + `claims_active` index; `store.py` gained a banner-separated section at the bottom of `Store` (`add_claim`, `active_claims`, `release_claims`, `_claim`) plus the `Claim` record and one import (`from pydantic import BaseModel`). Nothing above the banner calls into it. `tests/conftest.py` needed no change: `TRUNCATE fleet.attempts … CASCADE` truncates `fleet.claims` through its foreign key.
- **`fleet-mcp --selftest`** connects to `FLEET_PG_URL`, does one real round trip (`kv_get`), lists the tools, checks none is missing, prints one JSON line and exits 0; any failure prints `{"ok": false, "error": …}` on stderr and exits 1. Both paths are tested against the real console script, as is the stdio transport.
- **The test client's session is opened and closed inside one dedicated task**: anyio cancel scopes are task-bound and pytest-asyncio finalizes an async fixture in a different task than it created it in.
## WP4 CLI/TUI (2026-09-03)

- `FleetClient` is synchronous in both backends: click commands and the curses loop are synchronous, and `PgClient` keeps a private event loop on a daemon thread so one asyncpg pool survives a whole `fleet watch` session.
- **Reconcile health (#296):** `tick` remains the completed-pass receipt, published after its report. `tick-progress` separately records the current phase and work item, and advances only at actual boundaries in the task running that pass. Both CLI backends expose it; a fresh active record keeps a long scan healthy without changing `tick_age_s`. No periodic timer or background worker refreshes it. The existing 60-second limit still marks an operation with no progress as stalled. HTTP can report the process up while reporting the scheduler unhealthy. Failed/cancelled passes invalidate their active progress; a newer completed tick supersedes an old process's record.
- `fleet status --json` prints `{"ok", "daemon", **healthz, "status": <stats_for_watch()>}` and exits 1 when the daemon is down *or* the ledger is unreadable, so the §11b deploy smoke cannot pass on a half-dead node.
- `client.attempt(id)` returns `{"attempt", "run", "events"}`; §6b only promises "attempt + its events", so the extra `run` key (issue, name) is optional to every reader.
- `HttpClient` accepts both a bare list and a `{"<key>": [...]}` envelope from the list endpoints, and both `{...}` and `{"status": {...}}` from `/api/status`, so a WP2 shape choice cannot break the panel.
- Pane builders in `cli/tui.py` are pure functions of `stats_for_watch()` data; `fleet status` reuses them and the curses class only paints and reacts. That is what the tests measure.
- The pods pane orders attempts by attention (`needs_answer`, `running`, …, `queued`, then oldest first) rather than in ledger order, which is by random 4-hex run id.
- Every pod tile is titled with the run name (the handle a human uses); the selected tile is simply brighter, so selection never changes the geometry.
- A full repaint (`clear`) happens when the terminal size or any pane's height changes; steady-state frames keep the cheap `erase` diff. ncurses' scroll optimisation for a shifted layout renders badly on thin terminal emulators.
- `tui.run()` forces a UTF-8 locale before `initscr`: without it ncurses counts *bytes* per cell and every box-drawn line loses its right-hand side.
- `fleet watch --once` renders one frame without curses (screenshots, tests, non-tty callers); `fleet watch` refuses to start curses when stdout is not a terminal.
- The header and the fleet pane report tokens/min as a five-minute mean — a single minute swings between zero and a whole usage flush.
- `fleet caps` is declared with `ignore_unknown_options` and without `-h`, so `-git.push` is an argument and not a bundle of short flags. An empty allowlist means "allow all" (`Policy.allows`), so the first `-tool` starts from the full §6 list.
- `TOOL_NAMES` in `cli/tui.py` is the §6 tool surface, transcribed once and used by both the `C` editor and `fleet caps`.
- `cli/demo.py` is the only module outside `store.py` that issues SQL, and only to backdate the events and attempts it has just written: the events table stamps `now()` and the store has no `ts` parameter by design. Demo leases use a 900s TTL (the real one is 90s) so a seeded scene still shows KV reservations minutes later.
- `fleet demo --seed` is idempotent via a `demo_seed` kv marker; `--force` declines the previous scene's attempts before closing its runs, because an attempt still holding its branch keeps the partial unique index busy.
- WP4's tests for the action verbs live in `tests/test_cli_status.py` (same CLI surface, same client); the pty smoke of `fleet watch` in `test_cli_tui.py` skips unless `pyte` is installed, which is deliberately not a project dependency.

## WP2 sentinel + harness + loop (2026-09-03)

- HTTP API is `aiohttp` (spec §6b left the choice open): nine endpoints over an
  already-async store, no framework or validation layer the daemon never uses.
- Config is a frozen P6 artifact, so WP2's knobs are environment variables
  rather than config keys: `FLEET_RETRY_BACKOFF_S` (constructor arg
  `retry_backoff`, default 30), `FLEET_MAX_SAME_N_RETRIES` (constructor arg
  `max_same_n_retries`, default 3) and `FLEET_ORIGIN_BASE` (clone origins for
  dev and tests — `<base>/<repo>.git`). Three keys *were* added to config on the
  coordinator's instruction: `model_plane.subagent_headroom`, `harness.review`,
  `drain_timeout_s`.
- Subagent headroom is applied in the loop (`Reconcile.reservation()` =
  `ctx_reserve × (1 + headroom)`, `seats()` = `1 + headroom` checked against
  `max_seqs` before admission) rather than inside `admit.py`, which stays
  untouched; admit's own KV check remains as a second, weaker gate.
- `dsh` has no subagent cap flag we can verify from here (dsh is not installed
  on the dev Mac and its docs are not in this repo), so the KV/sequence
  reservation is the only guard on fan-out. Re-check at deploy.
- The generated `DSH_HOME/settings.yaml` shape (model / provider.base_url /
  permission_mode / mcpServers.fleet) was written from the lease's `ModelRef`
  but was **unverified against a real dsh**. It was checked on 2026-09-04 and
  was wrong in every key — see "dsh settings shape (2026-09-04)" below.
- A superseded attempt is `parked` with `superseded by attempt n+1`, and the run
  is explicitly reopened (`set_run_state(..., close=False)`) in the same
  transaction, because any attempt-level terminal state closes the run.
- Fleet's own labels (`review:*`, `fleet:*`) are filtered out of the label diff.
  Without that, parking a run re-labels the issue, the next tick reads a
  "changed" label set, and the loop triggers itself forever (caught by a test).
- Triage always writes the route row, but only opens a run for an agent-owned,
  non-skipped issue; a human-owned route is a decision, not a queue entry.
- `admit`'s `open_pr` lookup is left absent: every attempt after the first is
  continuing its own PR, and the route row is the authoritative owner decision.
  The `labels` lookup is wired to Gitea.
- The critic (spec §8b) runs under the **author's attempt id** — its own
  workspace (`<attempt>.review`), its own lease, and the stage's read-only tool
  list swapped into `attempts.policy` for the duration — rather than as a second
  attempt row, so attempt counting stays the author's.
- Independence is keyed on `(model name, prompt version)` where prompt version is
  `<stem>@<sha1[:8]>` of the prompt file's content; equal on both → the verdict is
  recorded `advisory` and does not gate.
- `claude-code` is not a harness in v1: the critic falls back to `dsh`, and when
  the review model does not probe it falls back to the IC model with
  `prompts/critic.md` (independent by prompt version, so it still gates).
- A read-only pod producing no commits is not a `task` failure (`classify` is
  told `produced_commits=True` for it).
- The `smoke` stage's v1 runner (`staging_smoke`) is a no-op that records an
  evidence event: there is no staging tier for the repos fleet merges into.
- `merge.requires` entries resolve to `_require_<name>` methods; an unrecognised
  requirement is treated as **unmet**. `no_overlap` is approximated in v1 by "no
  other open agent run on this repo with a pushed/ci/review attempt" — the
  `claims` table (§6a) is the precise answer, in phase 2.
- Workflow prompt paths resolve relative to the workflow directory's *parent*
  (`workflows/bugfix.yaml` + `prompts/critic.md`), and `${…}` references must be
  quoted inside YAML flow mappings (`{ model: "${models.ic}" }`) or the YAML
  parser chokes on the brace.
- Drain: the first SIGTERM sets `kv.draining` and stops admission, waits up to
  `drain_timeout_s` for in-flight attempts, then exits; a second signal exits at
  once. `fleetd` clears `kv.draining` at startup so a crashed drain cannot leave
  the fleet permanently idle. `/api/pause {"drain": true}` flips the same switch.
- The question hook writes the `question` event and the `needs_answer` state in
  one transaction, so no observer sees one without the other.
- A daemon with no Gitea token runs against `FakeGitea`, seeded from
  `FLEET_FAKE_GITEA`; `harness.ic: fake` reads its script from
  `FLEET_FAKE_SCRIPT`. That is how `fleetd` is exercised as a real process in
  the kill/resume test and on a credential-less dev box.
- Shared WP2 test scaffolding lives in `tests/wp2_support.py`, not `conftest.py`
  (WP1's file), and the kill/resume test drives the installed `fleetd` script
  directly rather than through `uv run` (same process, no resolver in the loop).
- Store addition (WP2 section at the bottom of `store.py`): `list_run_events`,
  because the fingerprint rule ("the same failure twice parks the run") and the
  hold count span attempts by definition.

## Adversarial review (2026-09-04)

A hostile pass over phase 1, hunting one class first: an infrastructure failure
wearing a legitimate outcome's clothes. Judgement calls made while fixing it.

- **Ambiguity in the critic's verdict resolves to `None`, never to a guess.**
  `parse_verdict` ignores verdict lines inside fenced blocks (the prompt itself
  contained one), ignores the instruction's own `approved|held|advisory`
  alternation, and returns `None` when two *different* verdicts appear. The
  caller already reads `None` as advisory, which parks. Repeating one verdict is
  not a contradiction and still counts.
- **No prompt may contain a line-start `VERDICT: <word>` literal.** Prompts are
  copied verbatim into the pod's `CONTEXT.md`, so a specimen line is a sentence
  the model can restate into an approval. `prompts/critic.md` describes the
  format in prose instead, and a test asserts no prompt parses as a verdict.
  Prompt and parser are belt and braces; both stay.
- **A close that fails does not become a `done`.** The merge is irreversible so
  the stage never retries, but it records the close failure and moves the attempt
  to `escalated` rather than claiming "merged and closed" over an open issue.
- **A merge that cannot be confirmed parks.** `merge_pr` cannot return False
  against the real client, so every refusal is an exception; caught, it parks
  with the reason. Left in `review` it re-ran the critic every tick.
- **The fence judges the index, not the pathspec.** Both `git.commit` paths
  stage first, read `git diff --cached`, fence *that*, and `git reset` before
  refusing. `git status` is read with `-uall -z` everywhere, because plain
  porcelain collapses a new untracked directory into one entry that matches no
  fence.
- **One closes-strip pattern.** `sentinel.py` owns it; `mcp_tools/git_ops.py`
  imports it. Two copies with different coverage existed and the weaker one
  guarded the remote.
- **A park is audible without Gitea.** `_park` writes a `parked` event (a plain
  string kind — `events.kind` is text and `EventKind` is frozen), logs at
  WARNING, and calls `Notifier.alert`, which logs the message itself when ntfy is
  disabled. The Gitea label stays best-effort and the event records whether it
  landed.
- **A tokenless API says so at startup.** Failing closed is right; failing closed
  silently is not, so `build_app` logs a WARNING naming `api.token_env`.
  `deploy/pct-create.md` now generates `FLEET_ADMIN_TOKEN` with `openssl rand`.
- **TTL bookkeeping is not an answer.** The loop closes a timed-out question by
  writing an answer event (`by="fleet:ttl"`); `_answer_for` ignores those, so the
  pod is never handed `"(expired)"` as if a human had said it.
- **`FakeGitea` grows `fail()`/`heal()`/`calls`.** Without failure injection
  there was no way to test what the loop does when Gitea 5xxes, which is why
  three withhold bugs shipped. Test-only surface on the fake, not the client.

Findings that need a behaviour decision were filed rather than fixed:

- **#29** — `ci_wait` has no deadline; a runner that never reports stalls the run
  forever, in a state no sweep looks at.
- **#30** — CI `error` consumes an attempt, but Gitea reports `error` when the
  runner died, not when the tests went red.
- **#31** — collector for the ten `# REVIEW:` comments left in the tree
  (`grep -rn "REVIEW:" src/`), each quoted verbatim so the issue cannot drift
  from the code.
## Deploy pipeline (2026-09-03)

- `deploy.yml`'s `workflow_run` trigger is gone; deploy is a `deploy` job inside `ci.yml` with `needs: [fleet-ci]` gated on `github.ref == 'refs/heads/master' && github.event_name == 'push'` — the exact shape corner's `deploy-staging` uses, because this Gitea does not reliably fire cross-workflow triggers (the old file said "UNVERIFIED"; it never ran).
- The runner reaches the Proxmox host as `root@10.0.1.10` (the hypervisor's mgmt VLAN address, the existing act-runner → hypervisor-host:22 rule), never `hypervisor-host` — that name is a Mac `~/.ssh/config` alias and does not resolve inside the job container.
- Deploy has its own keypair (`fleet-deploy@gitea-actions`, secret `FLEET_SSH_KEY`) rather than reusing corner's `DEPLOY_SSH_KEY`: repo secrets are per-repo on this Gitea (no org secrets exist) and a per-repo key can be revoked without touching corner's deploys.
- `deploy/bootstrap-ct.sh` does pct-create.md steps 2–8 idempotently. It trusts the `fleet` role on loopback only (pg_hba) because `pg_url` is passwordless TCP; installs `uv` system-wide (`/usr/local/bin`) because both the deploy job (`pct exec … uv sync` as root) and the unit need it; pins dsh to `0.1.1-rc.2` (101's version) and Node to v22.23.2; puts `cornerstone/fleet` in `repos:` so the fleet works its own backlog from the first tick.
- Concrete CT values live in pct-create.md §0 (CTID 100, 10.0.3.40, gw/DNS 10.0.3.1, `local-zfs`, Debian 12.12 → PostgreSQL 15). `postgresql-16` in the old text predates the template choice; nothing in the schema needs 16.

## dsh settings shape (2026-09-04, cornerstone/fleet#18)

Verified against a real dsh 0.1.x on CT 100, against the live
Qwen3.8-27B-FP8 vLLM endpoint, and then fixed.

- **The old file was 100% inert.** dsh's `settings.yaml` sections are keyed by
  **plugin id**. `model`, `provider`, `permission_mode` and `mcpServers` belong
  to no installed plugin, so the whole file was discarded, dsh fell through to
  its shipped `agent-default-model: {provider: deepseek-official, …}` and died
  with `MISSING_CREDENTIAL` on a key it was never meant to need. Every pod run
  would have failed there, before touching the repo — not merely missed a
  timeout setting.
- **The real shape** is `llm-pi-ai.providers.<route>` (`apiKeyEnv`, `api`,
  `baseURL`, `streamIdleTimeoutMs`, `compat`, `models[].id`) plus
  `agent-default-model: {provider, model}`. `models[].id` is `served_name` —
  `fleet.models` holds one row per deployment (`…@a`) and vLLM 404s on it. The
  route is named `fleet-<served name>` so the file says which model the pod is
  on and cannot collide with a route dsh ships.
- **`DSH_STREAM_IDLE_MS` is read by nothing** (grepped through the installed
  `@deepseek-ai/dsh-llm-pi-ai` and its documented field list). The idle window
  is real and needed — LiteLLM/vLLM drop a quiet reasoning stream — but it is
  `streamIdleTimeoutMs` inside the provider block. The env var was removed
  rather than left: a dead knob that looks configured is worse than no knob.
- **There is no `mcpServers` concept.** An MCP server is an *instance* of
  `@deepseek-ai/dsh-mcp-client`, and a new instance only arrives through an
  `insert:`-wrapped entry in a cordis patch — a bare `{id, name, config}` is
  rejected with `patch: entry "mcp-fleet" not found`. The sentinel writes
  `profiles/headless/cordis.patch.yml` per attempt, because attempt id, workdir
  and pg_url differ per pod. End-to-end tool calling was confirmed working
  (`git.status` reached `fleet.mcp_server` and failed only on a synthetic
  attempt id).
- **The plugin install is provisioning, not per attempt.** It needs pnpm and
  root, so `deploy/bootstrap-ct.sh` builds one shared
  `/opt/fleet/dsh-home-template` (`harness.dsh.template_home`) and the sentinel
  copies it per attempt. `dsh plugin add` reports this package as "installed as
  a plain dependency, not a profile layer" — it lands in the profile's
  `package.json`/`node_modules` and **never** in `cordis.yml`, so that is where
  the presence check looks. Missing → the attempt fails with
  `failure_class=harness` (never consumes an attempt) naming the exact command,
  rather than a pod burning its wall budget with no tools.

## Trigger labels are config's to decide (2026-09-04)

`Reconcile.trigger_labels()` unioned `config.labels.trigger` with every
workflow's `trigger.labels`. That disarmed shadow mode: a node configured onto
`labels.trigger: [fleet]` still picked up every `bug` issue, because
`workflows/bugfix.yaml` declares `[bug]`. Config is now authoritative over
*whether* a label may start a run; a workflow's `trigger.labels` only selects
*which* workflow a triggered label routes to, must be a subset, and the
workflow is skipped with a startup warning when it is not — silently promoting
its labels is what caused the bug, and silently ignoring a workflow that can
never fire would be the next one.

## `fleet watch` key handling (2026-09-04)

- `_prompt` reads with the window blocking (`timeout(-1)`), like `_confirm` already did: `getstr` honours the window's read timeout, so under the loop's `TICK_MS` it returned `b""` a quarter-second later and the operator's typed line fell through to `_handle` as hotkeys — an answer containing "ey" ejected the selected attempt. `a` was unusable and dangerous; nothing tested it because every pane test bypasses the key path.
- Keys pressed on the detail screen act on the attempt that screen is showing (`detail_for`), not on the main list selection: `j`/`k` there moved an invisible cursor and `e`/`x`/`C`/`t` then hit a different pod while the header still named the one on screen. `j`/`k`/`v`/`⏎` are ignored in the detail view rather than given a new meaning — the detail has nothing to scroll yet.
- The caps editor freezes the attempt it was opened on (`caps_attempt`) instead of re-deriving it from the selection index each frame: the pod list re-sorts on every refresh, so an attempt leaving the fleet slid a different one under the open modal and `⏎` wrote that attempt's allowlist. Capabilities are the control surface — applying them to the wrong pod is the wrong failure mode.
- `m say` gets the same treatment as the other action keys: it goes through `_prompt` (so it was unusable in the same way) and it is on the detail screen's control pane, so it is bound to the attempt on screen there.
- A declined confirm (`n`) forces a repaint: nothing in `_key_of` changes when a confirm is refused, so the panel kept showing `eject …? [y/N]` as if it were still asking.

## Completion classification (2026-09-03, fleet-testbed#34)

- **Token counts are telemetry, never proof of life.** dsh has no usage
  envelope, so a finished turn reports zero tokens; the zero-token rule now
  needs *nothing produced* as well. Work is read from the ledger, not from the
  sentinel's in-process hooks, because a real pod commits, pushes and opens its
  PR through `fleet-mcp` in another process.
- **A failure `reason` is a verdict for the classes that retry, and prose for
  the classes that consume.** `infra`/`harness` retry the same `n` and their
  reason is what the fingerprint guard hashes, so it must be stable
  (`dsh rc=1`). `task`/`model` are bounded by the attempt ceiling already, so
  they keep the model's own account — which also keeps two different dead ends
  from collapsing onto one fingerprint. Prose always survives on
  `SentinelResult.summary` and in the failure event's `final_message`.
- **`_count_commits` measures from `Workspace.start_sha`.** Counting against
  `origin/<branch>` measured zero as soon as the pod pushed its own work, since
  `git push` moves the remote-tracking ref.
- **A non-consuming failure class is capped anyway** (`max_same_n_retries`,
  default 3, then park). The retry rule is right; it needed a floor, so a
  misclassification costs a bounded number of pods and then asks for a human.
- **`fleet db migrate` refuses a non-UTF8 database.** A `SQL_ASCII` ledger
  accepts the schema and then throws `UntranslatableCharacterError` on the
  first non-ASCII byte a pod writes, hours from the cause;
  `deploy/bootstrap-ct.sh` creates the database `ENCODING 'UTF8' LC_COLLATE
  'C.UTF-8' LC_CTYPE 'C.UTF-8' TEMPLATE template0`.

## Token accounting off the dsh session log (2026-09-04, #80)

- The parser matches on **field names, not on a path**: dsh hangs usage off a different node depending on which plugin emitted the event, so `read_tokens` walks each record for any object carrying a known token key. It accepts dsh's own camelCase (`inputTokens`, `outputTokens`, `cacheReadTokens`, `cacheWriteTokens`, verified against `/opt/fleet/dsh/node_modules/@deepseek-ai/dsh-llm-pi-ai`) and keeps the OpenAI/Anthropic snake_case spellings, which cost nothing and cover a future provider adapter.
- Usage is summed as **max-within-a-turn, summed across turns**, because a message's usage is cumulative for its turn (`mapUsage` maps "cumulative usage from the terminal pi-ai event"; `dsh-token-meter` subtracts the previous message before adding the next). Adding every record would multiply a long turn by its message count — and the failure this fixes is a fleet that cannot see churn, so an inflated number would be worse than the zero it replaces. Records outside any turn markers still count, so a harness that emits no `turn/*` events is not silently free.
- Frames are read across, not just the first: dsh appends a zstd frame as the session grows, and `stream_reader` without `read_across_frames=True` returns only the session preamble — which is precisely the part of the log that carries no usage.
- `fleet dsh-usage <log|DSH_HOME>` exists so the next real pod can be checked in one command on the box, and exits non-zero when a log carries no usage at all. Verified against the one real session log on CT 100 (17 records, no usage: it died on `MISSING_CREDENTIAL` before the model answered).

## Provisioning owns its directory (2026-09-04, #82)

- A clone lands in `.provisioning-<workspace>-<8 hex>` and is **renamed** into place. Cloning straight into the live path is what produced `Unable to create '<path>/.git/shallow.lock': No such file or directory` — a clone whose directory was deleted under it — 57 times in one 20-minute window on CT 100, the same attempt id up to nine times. Two writers reach that path: a re-leased attempt provisioning again (normal after a fleetd restart) and another sentinel's pruner (#82). A private directory plus an atomic rename makes both harmless.
- A per-workspace-name `asyncio.Lock` covers the in-process half, which the staging directory alone cannot: two coroutines would otherwise each finish a good clone and rename over each other, and the loser's pod would be running in a directory that no longer exists. Across processes the staging directory is the whole answer — an orphaned clone from a dead fleetd owns a path nobody else will rename onto.
- The pruner must skip `.provisioning-*` and the `logs/` store. That is #82's change, not this one; the naming is deliberately recognisable so the age-based floor and a name check agree.
- **Every** workspace-stage failure is `infra`, not whatever `classify()` makes of the exception. A directory race, a full disk or an unreachable remote say nothing about the task, and only `task`/`model` should consume an attempt or park a run on a repeat. A clone killed by SIGTERM (`-15`, fleetd restarting) or by its directory vanishing is raised as `WorkspaceInterrupted` so the reason reads "clone interrupted" rather than a git stack trace.
- `cleanup` copies the dsh session log to `<node.workdir>/logs/<attempt>.jsonl.zstd` before deleting the home. It is the only record of what a pod spent and how its turns were shaped (`fleet dsh-usage` reads it, #80), and cleanup plus the pruner are why no successful pod log had ever survived on the shadow node. Best-effort: losing the copy never fails an attempt.

## One request is one charge (2026-09-04, corrects the #80 entry above)

The first two real pod logs (6de5.2 and 5543.1 on CT 100, kept by #86's `logs/` store) show the usage object is **per request**, not cumulative within a turn — so "max inside a turn, summed across turns" undercounted by 8–19×:

- `inputTokens` rises monotonically across a turn (10,246 → 12,702 → … → 20,465) because the whole conversation is re-sent, and re-billed, on every request. `outputTokens` does not (52 → 308 → 154 → … → 142), which is what rules cumulative out: a running total cannot fall.
- So a 21-request turn cost **346,645** input tokens, not the 20,465 of its largest request. The ledger's first two budget events read 18,151 and 66,060 against real spends of 346,645 and 515,581.
- Every `assistant/chunk` carries numbers identical to the `assistant/message` that follows it (21 of 21, 14 of 14), so requests are counted from the message records only. A log with just chunks falls back to collapsing consecutive duplicates — never zero, never double.

The earlier reasoning was drawn from dsh's source (`mapUsage`'s "cumulative usage from the terminal pi-ai event", and the meter subtracting the previous message before adding the next). Both are true *within* a request's stream and say nothing about across-request totals. The lesson is the one this fleet keeps relearning: read the source to know the field names, read a real log to know what the numbers mean.

## A pod fleet stopped is not a failed pod (2026-09-04, CT 100)

`systemctl restart fleetd` logged "Stopping fleetd" at 07:06:37Z; from 07:06:50Z
ten running attempts were written to the ledger inside two seconds as `task: no
changes produced` (1–2 tool calls) or `model: model produced reasoning only, no
result` (0 tool calls), 150k–1.16M tokens spent each, several then parked on a
repeated fingerprint. None of them had failed at anything.

- **The tell is that dsh exits cleanly.** It stops after the current tool call,
  so a drained pod returns `rc=0` with no commits — indistinguishable, to
  `classify()`, from an agent that tried and produced nothing. No exception is
  raised and the `rc<0` signal rule is never reached, so the ending is scored
  against the task and the model.
- **So the daemon has to say so out of band.** `Reconcile.begin_shutdown()`
  sets `Sentinel.shutting_down` on every live sentinel, and it is called from
  the signal handler *synchronously*, before the drain coroutine gets a turn:
  systemd SIGTERMs the whole control group, so a pod can be dying before any
  `await` in `drain()` runs.
- **`interrupted` is a flag, not a new failure class.** The class stays `infra`
  (already non-consuming), and the flag is what keeps it out of the
  fingerprint/park machinery and out of the `max_same_n_retries` cap. Ten pods
  stopped by one restart produce identical text; fingerprinting them makes one
  restart look like one bug seen ten times, which is exactly how the fleet
  parked itself.
- **The flag does not swallow work that landed.** Draining is the polite path:
  `_finish` only converts endings that were about to be recorded as a failure,
  so a pod that committed and pushed inside the drain window still advances.
- **`policy.paused` gets the same treatment** (`Paused`, previously a bare
  `SentinelError` → `harness`), plus an admission gate: a paused attempt is
  withheld at `admit()` instead of being re-admitted every tick, or the pause
  would be a provisioning loop rather than a pause.
- **SIGKILL is deliberately not interruption.** `-9`/137 is an OOM or a hard
  kill — a real `infra` failure that must stay bounded by the retry cap.

## Reasoning effort is capped in `settings.yaml`, not left to dsh (2026-09-04)

Attempts on CT 100 spent 260k-1.16M input tokens on 0-2 tool calls. dsh's
default reasoning effort is `xhigh`, and fleet had never told it otherwise.

- **It takes two keys, and the obvious one is not the one that works.**
  `reasoningEfforts` is a per-model-entry key (inside
  `llm-pi-ai.providers.<route>.models[]`, next to `id`) and it only declares
  which levels are *offered* — it composes, it runs, and it caps nothing. The
  key that *selects* a level is `reasoning: <level>` at **provider** level
  (schema `z.union(THINKING_LEVELS)`, becomes dsh's `defaultEffort`). Omit it
  and the surface offers only the provider's default, which is the runaway.
- **The map is emitted from `harness.effort_levels`, and `reasoning:` picks from
  it.** The selected level has to be present in that model's `reasoningEfforts`
  or dsh hard-fails at boot in under a second with `UNSUPPORTED_REASONING_EFFORT:
  pi-ai provider "<route>" model "<id>" does not support reasoning effort
  "<level>"`.
- **dsh validates the declaration; the server decides what it honours.** The map
  is deliberately *not* all of `THINKING_LEVELS`. dsh accepts all seven, but the
  endpoint answers four of them with `INVALID_REQUEST: 400: {"message":
  "Unexpected reasoning effort high. Supported types are xhigh (default), medium,
  and low."}` on the first call — vLLM/Qwen3.8 honours exactly `low`, `medium`,
  `xhigh`. Declaring all seven arms a 400 for the rest, so `effort_levels`
  defaults to the served set and is the knob a different model changes.
- **Config load is the only gate that fires before a pod runs.** `harness.effort`
  is bounded by a pydantic `Literal` over `THINKING_LEVELS` and then *checked for
  membership in `effort_levels`*, which is the check that matters; a mismatch
  fails the load naming both. Nothing downstream catches these in time:
  `dsh --profile headless --dump-config` composes an invalid `reasoning` happily
  and exits 0 (it does not run the provider schema, and never talks to the
  endpoint), and the failure surfaces as `NO_ADAPTER`,
  `UNSUPPORTED_REASONING_EFFORT` or the 400 — none of which names the setting or
  the file. So `failure_reason` for a `dsh rc=1` quotes all three, and the
  RUNBOOK's pre-deploy gate is a **live one-turn run**
  (`dsh --profile headless "Reply with exactly: ok"`) against a real generated
  home, not a config dump.
- **`medium` is the cheapest level that works.** One-turn measurements on 100
  (Qwen3.8-27B-FP8): `low` 4 s wall, 8143 in / 153 out; `medium` 2 s wall, 8117
  in / 86 out; `xhigh` (dsh's default when neither key is written) is the
  300k-1M-token runaway this whole entry exists to stop. At `medium` the think
  stream is empty where the catalog default wrote a paragraph.
- **One value, two jobs.** `harness.effort` was already the merit-ledger key
  (spec 13b); it is now also what the pod is actually offered, and
  `write_dsh_home` stamps it on the attempt so the ledger cannot disagree with
  the file.

## The waiting flag counts, it does not list (2026-09-04, #140)

`fleet status`'s "⚑ N waiting on you" read `len(parked)`, and `parked` is the
last **50** rows — so once the ledger crossed 50 parked attempts the flag read
50 forever, and it counted superseded attempts and `advisory` verdicts, which
are history by design. The fix moves the count into the store: `stats_for_watch`
hands over a `waiting` block computed by `COUNT(*)` under the narrow predicate
(a human action changes the outcome), and the capped lists stay render-only.

- **A parked attempt waits only while it is the run's last word** (`n = max(n)`
  on the run), **the run has not moved on** (no sibling attempt in a
  non-terminal state — the same set the `active` list is built from), and it
  is still actionable. Superseded parks drop structurally, the
  moment the retry row exists.
- **`advisory` is out of the flag entirely** — it is the designed terminal
  state of every review, so its verdict rows are history (still rendered in
  the held pane and `fleet held`). A `held` verdict counts only while it is
  on the run's **latest** attempt.
- **Unresolved current requests do not expire from the waiting panel.** An old
  request still needs an answer unless a retry, completion or other structural
  state transition supersedes it. Time alone must not hide work from an operator.
- **`fleet held --json` now splits `needs_human` from `recent_outcomes`**
  (per-row `waiting` marker); rows without the marker — an older daemon
  behind the CLI — keep the old placement.
- The header's `N held · N parked` tail reads the same counts as the flag;
  it too had been reading the capped list length.

## Self-hosting: the fleet watches its own backlog (2026-09-04, #26)

- `repos:` lists `cornerstone/fleet`, and per-repo fences stay **additive** (`fences.by_repo` merges onto `fences.default`, never replaces it): a repo that the fleet's own pods work cannot unfence anything, so `cornerstone/fleet` keeps `.gitea/workflows/` fenced and its #14 (fold deploy.yml into ci.yml) stays a human-committed change.

## Workflow kind `extract`: subject-keyed data jobs (2026-09-09, #222)

The operator, 2026-09-09: *"that's fine — the workflows it has in its repo, we can make
a new one."* First consumer: PPRBD plan-set extraction (corner #1745). Slice 1
is "a subject-keyed run executes end to end"; the `score` stage and the merit
outcome are slice 2.

- **A second `executor`, not a second loop.** `extract` joins `code` and
  `meeting` on `WorkflowSpec.executor`. It reuses admission, the lease, the
  sentinel's workspace and sandbox, the stage engine and the ledger — which is
  the entire argument for the job being in fleet rather than in Dagster — and
  differs only in what a pod *is* and what a run is *about*.
- **`issue` becomes nullable rather than synthesised.** The alternative was a
  fake Gitea issue per document, which would have kept every code path
  unchanged and put thousands of junk issues in a repo. The cost is that
  `run.issue` is `int | None` everywhere; `Run.ref` / `run_ref()` is the one
  answer to "how does this run name its target", the store puts it on every
  projection as `ref`, and `cli/render.row_ref` is what the panels print.
- **No "one open run per subject".** `runs_open_per_issue` is a partial unique
  index on `(repo, issue)`; NULLs are distinct in Postgres, so subject runs
  coexist without any change to it. Re-extracting a document is legitimate work
  (a better model, a different dpi), so the issue-shaped uniqueness rule is
  deliberately not reproduced for subjects.
- **One attempt runs the whole entry chain.** `render` and `extract` are
  separate stages — separate entrypoints, separate costs, only one wants a
  model — but they share one lease and one checkout, and a stage's `attempts:`
  is an in-place retry of that entrypoint. Giving each stage its own leased
  attempt needs a `stage` column on `fleet.attempts` and a re-admission between
  steps; it buys per-stage retry accounting nothing needs yet.
- **A page is the unit of model work, not the subject** (the operator, corner #1702): a
  248-page plan set fits in no context window. `ctx_reserve.extract` (16384) is
  therefore *per concurrent page call*, and the entrypoint is told the width and
  the per-call size fleet reserved (`FLEET_PAGE_CONCURRENCY`,
  `FLEET_PAGE_CTX`) so it cannot oversubscribe a cache admission
  believes it has accounted for. Sizing the lease like a fix pod would let six
  documents hold a card's whole KV pool for calls using a twentieth of it.
- **Gates read bytes, not assertions.** A code run's `verify` believes the pod's
  evidence because CI and a critic check it afterwards. An extraction has
  neither and its output is written straight into golden tables, so
  `src/fleet/gates.py` opens the artifact itself. All five gates named in #222
  are implemented; `evidence-in-text` and `plausible-ranges` pass *with a
  warning* when the artifact does not carry what they need (no page text, no
  field with a declared range) rather than failing an entrypoint that has not
  grown that far. An **unknown** gate name fails: a check that silently does not
  run is worse than no check at all.
- **A runner failure is `task`, not `harness`.** `failure.classify` reads a
  non-zero exit as the harness falling over, which never consumes an attempt.
  For a runner pod the process *is* the task, so `_classify_extract_result`
  re-reads it (and the "exited 0, wrote no `facts.json`" case, which classify
  sees as no failure at all and the loop would resolve through the *questions*
  fallback).
- **The artifact lives in the workspace** (`.fleet-artifacts/`), not beside it:
  a sandboxed pod's only bind mounts are the workspace and the dsh home, and
  the existing `prune_workspaces` retention then covers it for free.
- **`repo` defaults to the first configured repo for a submit, never for an
  issue.** A submitter names a workflow; which repo holds the entrypoint is the
  fleet's configuration. There is no sane default for "which repo is issue 1420
  in".
- **Fleet delivers, the submitter writes.** `deliver` records the artifact and
  finishes the attempt; no pod holds a prod database credential, and there is no
  issue to close.

### Review follow-ups (2026-09-09, PR #223)

- **A harness may widen the pod's environment allowlist; `ENV_ALLOW` alone
  could not carry this.** `RunnerHarness.sandboxed` is True, and a pod's
  environment is deny-by-default — so ten of the eleven variables that are the
  runner's *entire* contract with its entrypoint were dropped on the way in.
  It was invisible in dev and in every test, because `sandbox.mode: none`
  passes the environment through untouched: only the deployed node would have
  failed, with an entrypoint that saw no model endpoint. The fix is
  `Harness.env_allow` (a tuple the adapter declares) unioned onto `ENV_ALLOW`
  for that pod only, rather than eleven generic names added globally — a dsh
  pod has no business receiving whatever fleetd's environment holds under
  `MODEL_ENDPOINT` or `EFFORT`. `ENV_DENY_SUBSTRINGS` is still applied after
  the widened list: a harness may widen the allowlist, never the credential
  rule.
- **`FLEET_PAGE_CTX`, not `FLEET_PAGE_CTX_TOKENS`.** The name tripped
  `ENV_DENY_SUBSTRINGS` ("TOKEN") and was refused *after* the allowlist, which
  is that rule working exactly as designed. The value is a token count and a
  token count is not a credential — but the answer to that is not to exempt a
  non-secret from the credential rule, it is to stop naming it like one.
- **`data-shaped` has a floor in code (`config.BUILTIN_EVIDENCE`).**
  `required_evidence` answers `[]` for a class config does not name, so
  `_stage_deliver`'s check passed everything unless the deployed `config.yaml`
  happened to name the class — and a deployed config is not a file anyone edits
  when a new class ships. Config still wins where it names the class;
  `code-shaped` and friends are unchanged (config owns those, and they were
  never gated by a loop stage that could silently no-op). Required:
  `facts.json`. Not required: `pages/` (an entrypoint with no text layer is a
  weaker extraction, not an undeliverable one — the `evidence-in-text` gate
  already says so with a warning) and `scoreboard.json` (it exists only for a
  subject that has labels).
- **The migration is one-way, deliberately, and the reversal is manual.**
  `ALTER TABLE fleet.runs ALTER COLUMN issue DROP NOT NULL` is not undone by
  re-running an older `schema.sql` (every statement there is
  `CREATE ... IF NOT EXISTS`), and the pre-#222 `Run.issue: int` rejects a NULL
  at model-validation time — so rolling the *code* back while any subject-keyed
  run exists breaks every read that lists runs, not just the extract ones. The
  added columns themselves are harmless to old code, which does not select
  them. A rollback past this commit therefore has a prerequisite, and it is
  destructive:

  ```sql
  -- Only with the daemon stopped, and only once you accept losing them.
  DELETE FROM fleet.events   WHERE attempt_id IN (
    SELECT a.id FROM fleet.attempts a JOIN fleet.runs r ON r.id = a.run_id WHERE r.issue IS NULL);
  DELETE FROM fleet.attempts WHERE run_id IN (SELECT id FROM fleet.runs WHERE issue IS NULL);
  DELETE FROM fleet.runs     WHERE issue IS NULL;
  ALTER TABLE fleet.runs ALTER COLUMN issue SET NOT NULL;   -- optional; the code does not require it
  ```

  Making it reversible without that step would mean a sentinel issue number
  (`-1`) or a second runs table, and both are worse than a documented one-way
  door: the whole point of #222 is that a run may legitimately have no issue.

### Cost and failure signal for extract runs (#305, 2026-09-11)

An extract run left no signal in the ledger: a 248-page batch parked by a gate
was NULL on `failure_class` (invisible to a failure-class dashboard and to merit
scoring), and its `tokens_in`/`tokens_out` were 0 (the `models.extract` A/B knob
and spend reporting had nothing to measure). Two decisions close both gaps:

- **A gate park is classified `gate:<name>`, not left NULL.** `_stage_validate`
  passes the failing gate's name to `_park`, so a parked extract run reads
  `gate:citations-complete`, not nothing. The `failure_class` column is `text`,
  so the value is free-form; to keep `is FailureClass.INFRA` holding for the four
  closed values *and* accept a `gate:` string, `Attempt.failure_class` is
  `FailureClass | str | None` with a `mode="before"` validator that maps a
  member's value back to its member and lets anything else through as the string
  it is. (A plain `FailureClass | str` union reads the standard values back as
  strings and breaks the `is` checks; a `FailureClass`-only field rejects the
  `gate:` value at model-build time.)
- **The runner reads the entrypoint's `usage.json` and bills it to the attempt.**
  fleet cannot see the vLLM calls the entrypoint makes — the pod's whole contract
  with fleet is its environment and its exit code — so the only channel back is a
  file. The entrypoint sums the usage its model calls actually spent and writes it
  to `<artifact>/usage.json`; `RunnerHarness.read_usage` reads it (lenient on
  shape: a flat total, a raw vLLM/OpenAI usage object, one object per page, or
  usage nested under `usage`, because the writer is corner's code) and puts the
  totals on the `HarnessResult`, which the sentinel's `_finish` bills via
  `add_tokens`. It is read on every result path, not only a delivered one: a run
  that fails its gate or writes no `facts.json` already spent the tokens. A
  missing, empty or corrupt `usage.json` reads as 0, never an attempt failure.
  Per-page *live* sampling stays slice 2 (the `score` stage); this is the
  whole-attempt total, which is all the A/B knob and the ledger need.
  As-built: `docs/MODEL_ALGORITHM.md`.

## Reporter screenshots reach pods as local files (2026-09-10)

Corner #1531 had a 1,065,079-byte `screenshot.png` in Gitea's issue `assets`,
with no image link in the body. Fleet discarded `assets` when parsing an issue
and copied only the text into `CONTEXT.md`. Sandboxed pods cannot repair that
omission themselves: the Gitea credential stays on the host and the public
attachment hostname is not the configured internal relay.

The issue adapter now retains asset metadata. Before a fix or review pod
starts, the sentinel downloads those assets through the configured Gitea host
using validated UUIDs and host-held authentication, stages them in a fresh
`.fleet/artifacts/issue-attachments-*` directory, and lists the local paths in
`CONTEXT.md`. Input attachments do not satisfy before/after evidence gates.
Retrieval failures are named in context instead of silently dropping evidence.
Downloads reject redirects, HTML login responses, empty responses, and size
violations; staging bounds file count/total bytes, sanitizes filenames, and
refuses symlinked artifact parents. No pod credential or network rule changes.

## §12c runs graph: a pure renderer, not another Cosmo view (2026-09-10, #22)

**Spike.** The spec's §12c asks for a terminal graph view over attempts, claims
and PRs and says to *evaluate* Cosmo for it. The fleet/job views already use
Cosmo (`cosmo_document`, `flow_document`), but the runs graph is a different
animal and this spike picks a **pure-Python renderer** for it, in the
`cli/render.py` style, rather than a fourth Cosmo document. Three reasons: (1)
its contract is three ledger reads — `stats_for_watch`, `active_claims`,
`list_run_events` — joined into a dict, so the whole view is a pure function of
one dict, the exact bar `render.py` already sets and `cli/render.py`'s tests
already enforce (width discipline, no ANSI leak); (2) `fleet graph --once` must
be **non-curses output for tests and screenshots**, i.e. one frame to stdout in
a pipe with no TTY and no viewer, which is a text tree, not a Cosmo pane; and
(3) a pure renderer needs no `cosmo` binary present, so `--once` is reproducible
on a bare CI container while the interactive Cosmo views keep the binary as an
optional enhancement. The renderer (`cli/graph.py: runs_document`,
`render_runs`) is a function of its dict and nothing else — no clock, no client,
no terminal — and reads no SQL of its own, keeping the "all SQL lives in
`store.py`" rule intact.

## 2026-09-11 — Ultrareview proposal and revised default

The #302 proposal, subsequently carried into #312, replaced the normal review
with a max-effort finder/verifier/sweep conductor. The operator superseded that default
after watching the local trial: routine review is one local Qwen critic that
verifies its own findings; full deep review requires an explicit request and
remains a watched experiment. The [review-depth policy](design/2026-09-11-review-depth-policy.md)
is authoritative. The native-tool allowlist and optional per-stage budget
cap remain available, but ordinary reviews grant no Agent tool, disable dsh
subagents, use `prompts/critic.md`, and inherit normal routing budgets.

## 2026-09-11 — per-stage dsh knobs, effort wiring, evidence repair, gantt

`PodSpec.effort` now writes dsh `reasoning:` (it used to stamp the ledger only).
`PodSpec.dsh` patches compaction / subagent / native bash on the attempt's
cordis file. Routine reviewers use `dsh.subagents: 0`; an explicitly constructed deep-review
experiment can retain native delegation. A critic that would have held only for unbound
`tests-red-green` / `build-log` first replays those tools against frozen HEAD
(`Reconcile._repair_unbound_evidence`) and does not start a new author. `fleet
graph --gantt` is the wall-clock view for tuning those knobs.

## 2026-09-18 — a workspace is protected while a pod may write to it, not while the attempt is open

`fleet watch` read `nothing admitted: disk 81% over limit 80%` all day with 0
active pods. 62 GB of the 100 GB root was `node.workdir`: 40 GB owned by
attempts in `review`, 6.5 GB in `ci_wait`, 15 GB of never-pruned session logs.
#349 (for #348) had made `Sentinel.cleanup` and the sweep protect every
non-terminal attempt's tree so the merge-time derived checklist could read the
author's clone; with merges withheld the review queue only drains on the 24 h
cooldown, so held clones accumulated faster than anything could reclaim them,
and the disk-withheld self-heal (#177) found nothing it was allowed to remove
(cornerstone/fleet#419).

Decision: **the branch on the forge is the source of truth from the push on.**
`WORKSPACE_OWNING_STATES` (`queued`, `admitted`, `running`, `needs_answer`,
`verifying`) plus live leases (a running critic) are the only things that
protect a tree; `pushed`/`ci_wait`/`review`/`merged` trees are the sweep's.
Anything that needs a tree after the push provisions a frozen checkout and
drops it — `_require_evidence_complete` (a `.landing` clone of the PR head, as
the review stage's `.verify` already did), `staging_smoke` (`.smoke`), and the review
stage's own `.verify`/`.evidence` clones no longer leak. `queued` stays
protected because a same-id retry after a failed push resumes a tree whose
commits never reached the forge. `work/logs` gets a byte cap
(`node.session_logs_max_bytes`, 8 GiB) pruned oldest-first by the sweep.
Rejected: raising the refquota (buys days), lowering `keep_workspaces` (never
consulted for protected trees), slimming `node_modules`/`.venv` (650 MB of
`.git` per clone remains).

## 2026-09-23 — the fleet closes what it fixed; a decline leaves the backlog

~250 trigger-labelled issues sat open with no run. Two causes: runs whose own
PR a human merged went `done` with the issue still open (spec §4.6 strips
`closes #N` so Gitea never closes on merge, and only the fleet's own `close`
stage closed issues), and pod declines ("already fixed on master", duplicate,
not a code defect) are terminal by design but kept `bug`. `gitea.issue.resolve`
also could not close corner#2498: bundle #2657 named it inside
`refs #842, …, #2498 (#2509)` and only the first issue after a verb counted.

Decision: keep the strip and its intent — **only verified landings close an
issue** — and give each dead end a verified exit. An outside merge closes the
issue when the merge commit is in the base head, the run was not `partial`,
and the critic said `Fixes the issue: yes` (humans merge slices and step-1
tools: corner#1577, #1629, #1702 must stay open). `resolve` reads reference
lists and merged commit messages, and takes `fixed_in` (a base commit) for a
fix that predates the issue, still requiring base ancestry plus a passing base
test at the current head. A pod decline removes the trigger label, adds
`fleet:declined` and says why on the issue; re-adding the label is a relabel.
Rejected: letting agents write closing keywords (Gitea would close on any
merge, including partial ones, with no evidence), and closing declined issues
(a decline is not a fix).

