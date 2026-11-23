# Separate workflows, shared queue, priority and recovery

Date: September 9, 2026. Status: proposed execution contract reflecting the operator's
explicit requests for separate workflows, shared queued execution, urgency-based
priority, retry/requeue resilience and adaptation after failures. This document
clarifies the other designs; it does not activate the scheduler or new workflows.

## Workflow catalog

Names and schedules below are proposed configuration values, not installed CLI
commands or workflow files. Each workflow has its own version, run identity,
schedule, enable/pause controls, default priority, resource allowance, history,
output contract and retry policy. Manual dispatch creates the same kind of run
as a scheduled occurrence.

| Workflow | Trigger proposal | Output and responsibility |
|---|---|---|
| `ui-journey-audit` | Overnight | Standard test-account flows, recordings, independent judge, functional verdicts and confirmed bugs |
| `uiux-quality-audit` | Overnight independently, plus targeted manual runs | Overlay/focus, resize, formatting, motion, accessibility and cross-feature consistency evidence/judgments |
| `code-health-audit` | Weekly, plus targeted manual runs | Duplication, divergence, unused-code and complexity candidates with source/caller evidence |
| `fleet-self-review` | Weekly | Execution quality, recurring failures, costs, outcome trends and up to three supported improvement experiments |
| `learning-consolidation` | Scheduled or coalesced new-evidence trigger | Deduplicated, scoped candidate/validated lesson revisions with provenance and counterexamples |
| `daily-recap` | Morning | Summary of completed work and available audit results, outstanding blockers, report links and delivery status |

Details live in [UI journeys](2026-09-09-overnight-ui-audit.md),
[UI quality/code health](2026-09-09-ui-consistency-code-health.md), and
[learning/self-review](2026-09-09-learning-recursive-planners.md).
The earlier illustrative name `overnight-ui-audit` refers to the UI-journey
workflow, not a combined audit of every concern.

Code-repair/consolidation runs remain distinct from audit runs. An audit finds and
verifies a problem; its confirmed finding can enter an authorized repair workflow.
The repair retains ordinary regression, CI, independent review and landing gates.
A daily recap may reference a still-running or failed audit and say so; it need
not wait indefinitely for every other workflow. Artifact references connect runs
without making all six one indivisible job.

## Queue and claims

Use one durable logical queue and admission authority. A schedule firing records
one occurrence and enqueues a run; it does not launch an unmanaged subprocess.
A run may contain multiple tasks/stages. Only dependency-ready tasks compete for
worker admission. A worker is assigned a compatible task and claims it atomically
with a renewable lease; a destructive queue pop is not the recovery model.

Compatibility includes workflow role/tools, browser and visual-judge capability,
model availability, sandbox/egress policy, account/data lease, disk, GPU/sequence
capacity and budget. An idle text worker cannot satisfy a visual-judge task merely
because it is at the front of the queue. Display the reason for withheld admission
and continue evaluating other eligible work, avoiding head-of-line blocking.

Record claimed/running, waiting dependency/resource/answer, retry-at, completed,
failed/needs-attention, paused and cancelled distinctly. A waiting planner releases
execution capacity, and a lease expiry does not erase the task or its output.
Before takeover, stop or fence a stale worker's publishing authority so two workers
cannot concurrently commit accepted outputs. Completion acknowledges the claim
only after durable output and required evidence are recorded.

The system provides at-least-once recovery, so external side effects need stable
idempotency keys and reconciliation. Bind issue creation, report publication,
artifact acceptance and notifications to logical task/occurrence IDs. A crash
after a side effect but before acknowledgment must recover that result rather
than blindly repeat it. Provider delivery ambiguity remains explicitly recorded.

Current Fleet already queues code/crew child attempts through admission and leases.
`Reconcile._priority_order` gives CODS preference. General report workflow support,
scheduled admission, generic per-run priority and this unified recovery contract
require implementation/reconciliation with the unmerged automation branches.

## Observed idle backlog

Read-only inspection on September 9, 2026, after deployment of `5b094a6`,
found a healthy daemon with zero runnable jobs and three individually paused
queued attempts. Corner had 343 open issues, including 60 carrying `bug`.
All pages were fetched at the server's 50-item page size. Joining those 60
issues to routing records and their latest runs produced:

| Current route / latest run | Open bugs |
|---|---:|
| Agent-owned / parked | 31 |
| Agent-owned / declined | 13 |
| Agent-owned / done | 6 |
| Human-owned / no run | 10 |

These are a dated operational snapshot, not an estimate of unresolved defects.
Some attempts report that a fix already exists; others have held PRs, missing
evidence, exhausted time/attempt limits, or real access/dependency blockers.
Run `done` does not establish that an open issue is resolved. Inspect current
code and PR evidence before dispatching duplicate repairs or closing issues.

Live configuration enables only `bug` triggers and sets `ui` ownership to
`human`. A read-only call to current `triage` for overlap issue Corner #1456
still returned `human`; the ten UI routes cannot all be explained as stale
policy. Agent UI support and a feature workflow being installed do not enable
them in configuration. The three queued attempts (#1705, #1691, #1680) carry
explicit ownership/blocker pauses; idle capacity is not permission to undo them.

Separately, `Reconcile.label_diff` skips any route whose normalized labels equal
`labels_seen`. It does not reconsider policy changes with unchanged issue labels,
nor does it originate a new recovery plan just because an old run is terminal.
Consequently available workers can stay idle while open backlog exists.

Add periodic backlog reconciliation as a distinct originator feeding the shared
queue. Record a reason for every candidate: disabled trigger, human ownership,
explicit pause/claim, active run/PR, unresolved dependency, retry exhausted,
already resolved pending verification, or eligible next action. Recompute
policy-derived routing when its policy/version changes while preserving explicit
operator ownership overrides. Proposal: policy fingerprints alongside label
fingerprints, rather than faking human relabel events.

For recoverable failures, propose or enqueue only a bounded authorized next step
with the original lineage, branch/evidence and cumulative allowance. Prioritize
verification/review of existing work where appropriate. Repeated failure requires
an adapted approach or a concrete blocker; terminal runs must not be restarted
on every tick. Features and agent-owned UI work need deliberate configuration
changes with existing ownership and evidence gates preserved. The queue view and
recap must distinguish "no eligible work" from "no backlog" and show the counts
by withheld reason.

Regression proof must cover unchanged labels after a policy change, explicit
human overrides, protected pauses, an existing active run/PR, already-fixed code,
terminal failures without changed circumstances, bounded eligible recovery and
duplicate reconciler ticks. This inspection did not change configuration,
restart attempts, enable features, or remove pauses.

## Priority and fairness

Use a workflow default priority and a recorded per-run override, drawing from the
existing `priority:critical|high|medium|low` vocabulary. Scheduled maintenance
normally defaults low; a targeted audit of a severe reported regression can be
high. Priority comes from explicit operator input or a configured, evidence-backed
routing rule. An agent cannot promote its own work merely to obtain resources.

Persist base priority, effective priority, source/reason, submission time and
changes. Retries and child tasks retain the logical run's priority. Proposed
selection order:

1. Eligibility and operator controls first; urgency cannot bypass dependencies,
   deliberate pauses, permissions, evidence requirements or resource limits.
2. Preserve the existing CODS repository priority policy. No new priority label,
   submitter identity or age bonus silently overrides it.
3. Within the allowed policy band, urgency then bounded aging and oldest eligible
   submission decide order. Publish the aging rule; it must not mutate recorded
   severity or erase the original queue timestamp on every retry.
4. Where a critical task is waiting on a lower-priority prerequisite, propagate
   bounded urgency to that prerequisite with the reason recorded. Respect the
   same policy band to prevent priority inversion without bypassing CODS rules.

This is non-preemptive by default: urgent work takes the next compatible available
slot. It does not kill running work or start models on reserved CODS resources.
Expose prolonged starvation rather than promising that aging can defeat an
absolute repository priority under permanently saturated capacity. A future
reserved maintenance allowance requires an explicit policy choice.

The queue view should show workflow/task, role, priority/reason, age, dependencies,
required resources, attempt history and why it is waiting. Authenticated operator
controls can reprioritize queued work and record the reason. Proposed pilot
defaults must be tested before being presented as deployed guarantees.

## Retry, requeue and adaptation

Every workflow declares failure classification, attempt and cumulative resource
limits, backoff, checkpoint validity and terminal/escalation conditions. A retry
is another attempt at the same logical task; a requeue places eligible work back
under admission. Neither discards failure history or grants a fresh unlimited
budget. Never let an exception from one task abort unrelated queue progress.

| Failure | Recovery | What must be retained |
|---|---|---|
| Temporary model/network/runner failure | Bounded exponential backoff with jitter; respect provider retry guidance | Same task, priority, checkpoint and cumulative spend; separate infra retry count |
| Worker crash/expired lease | Reconcile side effects, fence stale writer, resume or replace under a new lease | Accepted outputs, artifact references, consumed resources and history |
| Test/UI assertion failed | Record defect; bounded rerun may assess reproducibility; separately queue repair if authorized | Original failed assertions, video and revision; later pass is a flaky/recovered result, not erased failure |
| Driver failed before evidence completion | Retry only affected scenario/task after preconditions recover | Completed independent scenarios; partial recordings; explicit incomplete coverage |
| Judge failed or gave invalid output | Retry judging saved valid evidence in a fresh bounded context | Original verdict/error and input artifact identities; no needless browser rerun |
| Notification failed | Retry the outbox delivery | Existing report ID, attempt/error/provider receipts; no analysis or browser rerun |
| Implementation or integration failed | Continue branch with diagnostics; rerun affected checks | Successful siblings, current code, accepted input SHAs and applicable evidence |
| Repeated same failure/no progress | Ask owning planner for a bounded graph/approach revision, or surface an actionable blocker | Failure fingerprints, alternatives tried, revision history and root budget |
| Operator pause/cancel | Honor control; resume only through its declared operator path | Checkpoint and artifacts; automatic retries cannot undo the pause/cancel |

Backoff and blocked dependencies should release execution capacity. Retry timestamps
survive restart; duplicate failure events cannot enqueue multiple attempts. An
infrastructure retry must not spend the product-fix attempt allowance, but still
consumes its own retry/resource allowance. Both are bounded. Exhaustion creates
a durable needs-attention state and a report/notification through the selected
channel, with a concrete next action instead of an infinite retry loop.

Checkpoint reuse verifies input revision, scenario/workflow version, account/data
state and environment identity. Reuse only valid evidence; changed inputs
invalidate affected downstream outputs and judge conclusions. Browser sessions
may need re-authentication and deterministic fixture setup after a crash; a session
cookie is not a durable checkpoint by itself. Preserve work even when the old
execution session cannot be resumed.

Manual controls should support retrying one failed task/stage, rejudging saved
evidence, retrying delivery, and requeuing a run with explicit selective invalidation.
Reject duplicate active attempts and stale requested revisions. Exhausted limits
require a recorded new allowance or new authorized recovery run; ordinary retries
inside the declared budget need no repeated permission. Never resurrect cancelled
work silently. Keep a stable lineage to the original task and its findings.

For adaptation, the owning planner may change decomposition, add a discovery task,
request bounded advice, or select an already-authorized compatible model/approach.
Validate graph revisions and contracts under the
[recursive-planning rules](2026-09-09-learning-recursive-planners.md#replanning-and-completion).
It cannot rewrite acceptance criteria to make a failed test pass, widen authority,
or recursively create workers to evade a budget. Successful independent tasks
remain accepted; only invalidated dependencies rerun.

## Required proof

Use tests with a controllable clock and real persistence to cover simultaneous
claims, lease expiry with a stale writer, restart after publication, duplicate
schedule/events, backoff, cumulative limits, priority persistence, aging,
dependency urgency, resource incompatibility and CODS precedence. Verify urgent
eligible work starts before routine audits without interrupting running tasks.

Exercise each recovery row with failed artifacts/results and a subsequent valid
attempt. Prove that a recovered flaky journey retains the first failure, judge
and notification retries reuse artifacts, and a planner revision preserves an
accepted independent sibling. Pause/cancel must survive every retry path.
Show the operator both current state and history. Pilot these properties across
the separate workflows before claiming reliable unattended operation.
