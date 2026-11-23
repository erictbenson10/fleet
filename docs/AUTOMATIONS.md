# Fleet automation operations

Automations originate work; workflows execute it. The [system diagram and catalog](SYSTEMS.md)
show all twelve shipped workflows. This guide describes source behavior; consult
[the integration report](INTEGRATION.md) for the observed live configuration.
The [original specification](design/2026-09-05-automations-spec.md) is historical.

## Configure and inspect

`config.yaml` has one `automations:` list, plus `timezone` for five-field cron
expressions. Each entry names an originator, target repository or repositories,
optional workflow and parameters, and either `cron` or `poll_s`. Names are unique.
Use [config.example.yaml](../config.example.yaml) for complete disabled examples.
Loading these examples does not arm them. Workflow trigger labels also need to be
in `labels.trigger`; `labels.skip`, route ownership, pauses and budgets still apply.

```sh
fleet workflows
fleet automations --json
fleet automations run NAME
fleet automations enable NAME
fleet automations disable NAME
```

`run` explicitly fires the named automation. It can file real issues; it is not
a dry run. Enable/disable overrides and clock state are durable in Postgres.
The status table shows schedule, next/last fire, result, count and effective enablement.

## Originators and outputs

| Originator | Work produced | Dependencies |
| --- | --- | --- |
| `ci_failure` | Failed base CI → correlated bug issue | Gitea Actions reads |
| `logsweep` | Correlated application errors → prioritized bug issue | Configured Loki endpoint |
| `recap` | Ledger/telemetry brief → report workflow | Ledger; optional telemetry |
| `triage` | Unrouted work → classification/report | Issue metadata permissions |
| `uitest` | Browser audit issue → report and discovered bugs | Test account, allowed app egress, browser image |
| `release` | Production validation → native actions | Explicit health/telemetry targets and recovery policy |
| `consolidate` | Duplicate-code candidates → consolidation issue | Repository checkout; optional jscpd |
| `mention` | Authorized `@fleet` request → work on existing issue | Mention config, author/rate restrictions |

A report must publish evidence on Gitea; it does not need a dummy commit. Code
consolidation uses the normal review path and requires green unmodified tests.
Report retries receive instructions for producing the report. Their generated
comments and prior run history are available in a separate reference file;
the issue, human comments, current instructions and latest evidence stay in
the active brief. This keeps UI, recap and other report workflows from
spending their budget on PR revision work or rereading old automated reports.
Deployment installs the optional Python browser driver on the host; Chromium
runs in the pod. Legacy rollback targets without that extra retain their original
dependency installation. Browser sessions remain inside the attempt's configured workspace and egress
policy. The basic UI workflow is separate from the proposed independent visual
judge and recording design.

UI sets `pod.dsh.extra_instruction_files: []` to retain `AGENTS.md` without
automatically loading a repository's extra coding handbook. Global rules and
local instruction overlays keep their existing discovery behavior. Other
workflows omit this option and retain dsh's defaults, including `CLAUDE.md`.
An explicit list adds plain filenames alongside `AGENTS.md`; it cannot remove
that file. This bounds persistent guidance that the harness restores after
context summaries, while preserving workflow instructions and scenario checks.

The UI workflow initializes `.fleet/uitest-progress.json` before starting its
agent. Each scenario uses `uitest.start`, browser assertions, then
`uitest.record`; `uitest.report` publishes the persisted table. Starting an
eligible scenario returns its exact steps, assertions, hints and notes from
the attempt's separate `.fleet/uitest-suite.json` snapshot. This survives
agent restarts and forge outages without expanding the small progress file
or sending every future scenario on each tool call. Legacy/manual progress
without a snapshot retains its original clocks and dependency checks.
The UI pod uses the existing low-effort reasoning preset for these prescribed
checks. Starting an in-progress scenario preserves its clock, passed scenarios stay passed, and
dependencies must pass before their dependents can start. An over-limit pass
becomes a failure. A failed login blocks dependent scenarios; the prompt bounds
credential submission and continuation clicks within the suite's login limit.
The sentinel also publishes the table from what the agent recorded: on its
own the moment the suite is terminal — every row a verdict the tools will not
replace, so the report cannot be stranded on a pod that keeps asking the
browser for refused work (cornerstone/fleet#390) — on an explicit operator
eject, before the attempt is marked declined, and after a crash or budget
stop, including when the agent never called its first tool. A daemon drain
publishes nothing: the attempt is resumable, and a stale partial would sit
behind its own marker and block the resumed run's final table. Blocked and
unexecuted rows keep the run partial and its issue open. Once that terminal
partial is published, failures park the run instead of automatically retrying
the same attempt or spending another attempt's budget. Unpublished recoverable
failures retain their normal retries. An explicit operator replay starts a new
suite; a resumed attempt keeps its rows. Browser results and navigation diagnostics
mask authentication query values.

The dispatcher also enforces the remaining scenario time around browser calls,
including calls already waiting on a page. Expiration records a failure and
blocks dependent scenarios without another model call. Completed scenarios
cannot be restarted; a later record may attach an issue reference to the same
verdict. Each scenario permits one screenshot attempt, including one bounded
capture of the current page after failure. `browser.close` remains available
for cleanup. `browser.batch` runs existing navigation/input/assertion tools in
order, checking policy for every action and stopping at the first failure.
It returns a compact summary and the last result to reduce model round trips.
Click, type and visibility assertions select a visible match before choosing
the first one, so hidden duplicates do not consume the action timeout. Normal
browser actionability checks still apply; a hidden-only target still fails a
visibility assertion. Text observations retain their existing behavior.
Text clicks first prefer a visible button or link with the exact accessible
name, so icon controls are clicked through their labels instead of sibling
tooltips. Other text targets retain the visible-text fallback; explicit
selectors remain authoritative.

When a PR head changes, review refreshes missing checklist evidence in a
separate checkout of that exact head. The author workspace stays intact.
Missing or unbound test/build evidence remains a gap for governed command
replay; refreshing the checklist cannot stand in for those checks.
Code critics can use the existing `build.run` tool in their read-only exec
sandbox to verify a build after a head refresh. Each command gets a disposable
copy, so its dependency installation must be part of that command. Host
reviewers without a sandbox still cannot execute test or build commands.

## Idempotency and uncertain outcomes

`fleet.origins` deduplicates originator/key pairs. Issue bodies contain
`<!-- fleet:origin NAME KEY -->`. The filer holds a Postgres advisory lock for
the pair and writes `origin.pending:NAME:KEY` before the external create.
If Gitea accepts an issue but the response is lost, the next pass searches all
issues for the exact marker and restores the origin mapping. It never blindly
repeats an ambiguous create. Zero or multiple matches surface an error for an
operator to reconcile. Inspect Gitea and the pending key; only clear a pending
key after establishing the write's outcome. The original error remains visible.

## Release validation and recovery

The `release` workflow uses `executor: actions`, without a code-editing model.
It has a lease, honors pauses/drain, records each action start and result, and
reuses completed checkpoints. A restart after a start with no result parks for
inspection because the side effect may already have happened. Unknown action
names also park. Recovery must be explicitly configured by the operator.

The UI-audit handoff currently lacks an awaited completion contract. Selecting
it therefore parks as unconfigured; it cannot report success merely because an
audit was queued. `uitest_queue: false` explicitly requests HTTP/telemetry-only
validation. This is a known limitation, not an implemented end-to-end UI release gate.

## Reporting and learning

Scheduled recap and `fleet digest` provide reports; the latter is on demand.
Notification code does not establish a configured ntfy subscription. Durable
lesson summaries and merit/credit accounting exist; lesson consolidation,
recursive planning and autonomous policy learning remain proposals. Credit
enforcement defaults off pending a workload pilot.

### Exact forge reads

`gitea.search` accepts an optional positive `number`. With `kind: issues` or
`kind: pulls`, it fetches only that item through the authenticated host client,
including closed items. Listing filters apply when `number` is omitted. A
missing or inaccessible item fails the lookup; it never expands to a listing.
With `kind: comments` and `number`, the same tool reads an issue or PR thread,
including author names and timestamps. Read all pages before acting on the
thread: when `truncated` is true, pass `next_after_id` as `after_id` on the next
call. The ID cursor can also start after the agent's last-read comment. An
optional timezone-bearing ISO `since` timestamp filters the client request.
Pages contain at most 50 whole comments and target 32 KiB; one larger comment
is returned whole so a review or decision is never silently shortened.
Credential-shaped text is masked with the shared CI-log masker. This mode uses
the existing authenticated, paginated client and the same `gitea.search` policy.
Code reviewers and adversaries receive the same bounded read operation through
the shared reviewer policy filter. Their declared `review.verdict` operation
records evidence against the active review session and examined head. Adversary
`build.run` traces use the existing read-only container boundary; unsandboxed
host reviewers cannot run either test or build commands.
