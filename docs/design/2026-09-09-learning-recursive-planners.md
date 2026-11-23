# Learning, self-review and recursive planners

Date: September 9, 2026, America/Los_Angeles.

Status: design proposal following the operator's request to update Fleet's documentation,
save aggregate learnings, run daily or weekly self-analysis and deliver it to him,
and use recursive subplanners to preserve context during complex changes.
The operator subsequently requested [overnight recorded UI audits](2026-09-09-overnight-ui-audit.md)
with a dedicated test account and independent judge. Their confirmed findings
and recurring failure patterns feed the same report and learning lifecycle.
The [UI consistency and code-health proposal](2026-09-09-ui-consistency-code-health.md)
addresses the operator's subsequent concern about feature-driven visual degradation,
overlapping modals, resize/format/motion defects, code bloat and divergence.
The requirements are recorded here; schemas, thresholds, cadence and delivery
choices below are proposals until explicitly selected and implemented.
No scheduler, notification subscription or recursive planner is activated by this PR.

The operator's subsequent direction is to keep these as independently queued workflows,
with priority and resilient retry/requeue. The
[workflow queue contract](2026-09-09-workflow-queue-recovery.md) is authoritative
for their separation and shared scheduling: Fleet self-review, learning
consolidation and daily recap have separate run identities and schedules.

## Verified baseline and evidence

The running Fleet on CT 100 was inspected at `985cf15`, around 21:47 PDT
(04:47 UTC September 10). The matching source is summarized in
[Fleet algorithm](../FLEET_ALGORITHM.md). The old Corner `scripts/agentctl`
monitors `agent-dispatch` on CT 101 and is not the current Fleet monitor.

- Installed: fixed crew graphs, child run/attempt identity, dependency joins,
  revision-bound handoffs, isolated integration, selective retries, acceptance
  plans, CI continuation, local independent review and bounded advice.
- Observed ledger: no crew runs; three open queued runs individually paused;
  global pause and drain false. Existing pauses are intentional controls.
- Across historical runs, 106 were parked at inspection. Their latest attempt
  reasons grouped as wall-clock 49, no changes 17, verification/no commits 9,
  missing evidence 8, review 3 and other 20. These are descriptive counts across
  multiple deployments, not a current failure rate or causal diagnosis.
- Existing learning: `_record_lesson` saves a truncated final harness summary;
  `list_recent_lessons` retrieves five for the same repository and named area.
  Such summaries are unvalidated observations, including from failed attempts.
- Existing reporting: `fleet digest` prints a snapshot. There is no installed
  general schedule or report-delivery lifecycle. `Notifier.send` can post to ntfy
  but `ntfy.enabled` was false in current config and every available backup from
  September 3–9. The code originally defaulted alerts off during phase 1.
  No later operator decision to keep them off was found. CI deploy notifications
  use a separate path and do not establish daemon alert delivery.

Source material: nine user-provided screenshots, `IMG_2364.PNG`–`IMG_2372.PNG`,
reviewed September 9. They describe continuous planning, hierarchical delegation,
upward handoffs, context refresh, concrete task targets and empirical improvement.
They do not document Fleet or prove that recursion increases throughput here.
The snapshot does not include a complete talk transcript or independent benchmark.

## Durable aggregate learning

Keep three levels of memory with distinct lifetimes:

| Level | Contents | Purpose |
|---|---|---|
| Evidence history | Events, attempts, CI/review results, artifacts, operator corrections, revision and environment IDs | Explain what actually happened and reproduce a conclusion |
| Current task/planner state | Objective, acceptance, decisions, live dependencies, uncertainties, accepted outputs, next actions, inbox cursor | Resume work without replaying every transcript |
| Reusable lessons | Scoped, evidence-backed conclusions with confidence, applicability, counterexamples and lifecycle | Improve later work in the same context |

Store lessons as versioned records in Postgres with stable IDs. Required fields:
claim, repository/area/workflow scope, source event and artifact references,
observed deployment/model/prompt versions, supporting and contradicting outcomes,
confidence with rationale, last verification, applicability conditions, and
status (`candidate`, `validated`, `superseded`, `rejected`). Keep the previous
versions and the reason a conclusion changed. A repeated summary from retries
of one failure is one correlated observation, not independent corroboration.

Examples from this inspection:

- Candidate: some retry work may be wasted on already-completed branches.
  Validate against revision-bound CI/evidence and the implementation version;
  the historical reason string alone is insufficient.
- Verified operational observation: `fleet digest` is on-demand and daemon ntfy
  was disabled in the inspected configuration. Recheck config before reusing it.
- Candidate process improvement: expose deployment provenance in documentation
  and audit stale capability claims during weekly review.

Consolidation groups observations, retains contrary evidence, and proposes a
lesson plus a measurable experiment. Validation requires a reproducible check,
an independently reviewed conclusion or corroborating independent outcomes;
the author cannot promote a guess merely by repeating it. User corrections
are retained with attribution and take precedence over inferred preferences.

Context retrieval filters by scope and applicability, ranks recent verified
lessons, and uses a fixed token budget. Include source IDs, confidence and
expiry/revalidation conditions. Treat retrieved material as evidence, not new
instructions or authority to alter permissions. Unknown or conflicting lessons
must be labelled. Do not paste an ever-growing global notebook into every pod.

## Scheduled self-review and delivery

Reuse [automation core #158](https://git.example.internal/cornerstone/fleet/issues/158)
and [morning recap #162](https://git.example.internal/cornerstone/fleet/issues/162).
Their implementation branches (`feat/automations-core`, `feat/automation-recap`)
and the `docs/automations-spec` design exist outside the inspected deployed tree;
inspect and reconcile them before building an overlapping scheduler.

Proposed cadence: a daily deterministic health/throughput summary, plus a weekly
bounded local-model analysis. Suggested schedule is 07:00 America/Los_Angeles,
with weekly analysis on Monday. This timing has not been selected by the operator.
The weekly workflow should:

1. Snapshot complete bounded ledger data and current owned PR outcomes, recording
   window boundaries, deployment versions, query version, coverage and missing
   data. Paginate beyond dashboard row limits. Mask secrets and minimize reporter
   content before giving the packet to the analysis model.
2. Compute objective completion, cycle time, active execution vs queue/CI/paused
   time, retries by cause, accepted outputs reused, review holds, escaped defects,
   operator interventions and resource use. Distinguish logical tasks from their
   attempts, intentional pauses from blockers, and external merges from Fleet
   merges. Show sample sizes, denominators and comparable prior windows.
3. Ask a bounded read-only analysis worker to identify recurring failures,
   successful patterns and up to three worthwhile experiments. Hypotheses must
   reference evidence; a window with insufficient data should say so.
4. Validate report structure, numerical claims against the fact packet, and
   source references. For substantive recommendations, obtain a separate bounded
   reviewer check. The report worker completes with an artifact, not a code PR.
5. Save immutable Markdown and structured JSON reports and references for the
   separate learning-consolidation workflow, then enqueue delivery. Analysis
   completion and delivery completion are separate. A failed consolidation run
   does not force the completed report to be regenerated.

The report should tell the operator what completed, what consumed effort without progress,
what was learned, what changed since the prior period, and which decisions would
help. A successful scheduled run is not evidence that Fleet improved: measure
subsequent experiment outcomes, including unsuccessful changes and reversions.

### Storage, scheduling and delivery contract

- Use a durable schedule occurrence keyed by schedule ID and UTC window. Store
  timezone, next due time, enabled/paused state, lease, attempt history and report
  ID. Restarts and repeated ticks cannot create duplicate analyses. Define DST
  behavior and coalesce missed periods instead of launching an unbounded backlog.
- Keep report generation subject to normal priority/capacity and a separate
  bounded reporting allowance within the root/day budgets. Reporting cannot
  recursively trigger reviews of its own review. Exclude these runs from product
  delivery throughput and show their cost separately.
- Proposed delivery: a durable report in Fleet with an authenticated URL, plus
  a short notification through the operator's selected channel. A Gitea report issue can
  serve as an initial durable surface, but posting needs an explicit configured
  destination and should reuse a report marker on retries.
- Reuse the ntfy sender if selected, after verifying the operator's server/topic and
  subscription. An email adapter is a later option if selected. Do not assume
  the default generic topic is a private, verified recipient. Push payloads
  should contain a brief summary/link, not sensitive logs or full findings.
- Persist an outbox entry per report/channel, delivery attempts, next retry,
  last error and provider receipt. Retry delivery without rerunning analysis.
  Use provider idempotency where available; otherwise admit the small duplicate
  delivery risk after an ambiguous network response. A provider accepting a
  message is different from the operator seeing it.
- Operator surfaces should show last/next run, report history, analysis status,
  channel configuration/readiness, and pending/failed deliveries. Provide
  authenticated run-now, pause/resume, read-report and retry-delivery actions.
  These are proposed surfaces; there is no new runnable CLI syntax in this doc.

Activation requires a selected cadence and destination, a stored first report,
and an end-to-end delivery check. This is a missing recipient/configuration
choice, not a reason to invent a new approval gate for routine future reports.
Self-analysis produces reports, lessons and improvement proposals. Proposed code,
prompt, workflow or routing changes use the usual review/test path; the reporting
role cannot rewrite its own acceptance rules or expand its permissions.

## Recursive planners

Recursion is a first-class extension of the crew model. A root planner owns the
objective; a subplanner owns a bounded subtree and delegates further only when
that makes the work or context manageable. For a ranking change, a scoring
subplanner could own criteria/motivation semantics and regression fixtures,
while a UI subplanner owns explanations and controls. The root retains their
shared interface contract and integration criteria.

Each planner maintains its own compact checkpoint and a persistent task identity.
The execution session can continue across related decisions but is replaceable.
Checkpoint after a graph revision or accepted handoff and before context
compaction, yield or shutdown. Store current objective/acceptance version,
assumptions and reasons, owned interface contracts, child graph/version,
accepted revisions, unresolved concerns, pending messages, event cursor and
remaining resources. Write the checkpoint and cursor atomically.

The parent receives a bounded handoff: what was done, concerns, deviations,
findings, output/evidence references, unresolved decisions and confidence. It
can request details by reference; raw child transcripts stay with the subtree.
This reduces context growth without deleting the evidence behind a decision.
Fresh sessions load the checkpoint and subsequent events. A summary omission
must be recoverable from the retained artifacts/history.

### Ownership and scheduling

- Add explicit planner and artifact/report task kinds. Extend the current
  `CrewTask` validation, which only accepts code workflows. A nested crew exports
  an accepted artifact or integrated revision through a declared contract; the
  parent depends on that export, not every implementation detail inside it.
- Preserve one owner for every task and interface. Parent links form a tree;
  task dependencies remain acyclic. Cross-subtree dependencies must be visible
  to their common ancestor. A dependency cycle cannot be hidden inside nesting.
- A waiting planner releases execution capacity while retaining durable state.
  Parent wait states must not occupy all slots and starve the children they are
  waiting for. Advisor, reviewer, planner and worker spend all roll up once to
  the same root allowance; child budgets are reservations from that allowance.
- Start with configurable bounded recursion. Illustrative pilot limits: root
  plus two nested planner levels, four children per planner, twenty logical
  tasks total, two simultaneous executing workers, and three graph revisions.
  These are proposed experiment settings, not deployed defaults or a task quota.
  One small task needs no subplanner merely to fill the allowance.
- Recursion is a scoped capability: planners can delegate within assigned
  contracts and propose graph revisions. They inherit ancestor pauses, priority,
  sandboxing, fences and remaining budgets. Delegation cannot grant permissions,
  reset retry limits, summon unmetered paid work or cancel a deliberate pause.
  The existing non-recursive advisor role stays distinct.

### Replanning and completion

Wake planners on new evidence, accepted/rejected handoffs, child failure,
integration conflicts, operator changes or a bounded progress deadline. Avoid
continuous model polling when nothing changed. Handoffs flow primarily upward;
addressed sibling messages remain useful for agreed interfaces and must not
silently change task ownership or acceptance criteria.

A graph revision has an ID, expected prior version, evidence/reason and explicit
add/split/replace/defer operations. Validate scopes, cycles, gates and remaining
budgets before applying it transactionally. Quiesce affected executing tasks;
do not invalidate work while it is still writing. Preserve accepted independent
outputs and invalidate only work whose input contract/revision changed. Duplicate
events and replay after restart must not duplicate children or revisions.

The planner decides the next work, not whether its own implementation passes
independent review. Nested integration produces an accepted subtree artifact;
only root integration may land the combined change and close the objective under
the original landing policy. Required checks and accepted handoffs must reference
the final integrated revision. Deferred work is explicitly outside acceptance;
partial progress does not silently satisfy an unfinished objective.

Stop when the objective's acceptance criteria are verified, a deliberate pause
applies, resources are exhausted, or a specific decision blocks progress. A
failure that repeatedly produces the same plan is a reason to escalate or end
with a blocker, not to recursively generate more planners.

## Delivery sequence and acceptance tests

| Slice | Deliverable | Evidence required |
|---|---|---|
| Documentation | Current source/deployment map; retain historical observations | Correct links and capability claims checked against `985cf15`; no claim of activated scheduling |
| Learning records | Structured candidate lessons, versioning and scoped retrieval | Duplicate correlated failures do not inflate confidence; contradictory and stale conclusions survive; retrieval stays bounded |
| Report workflow and delivery | Scheduler/report worker, saved report, outbox, operator read/retry controls | Repeated tick/restart/DST fixtures; exact window counts; failed send retries only delivery; verify selected recipient receives first report |
| Planner task contract | Artifact outputs, checkpoints and parent/subtree identity | A read-only discovery result completes without a commit; checkpoint replay recovers cursor and decisions without duplicate work |
| Recursive execution | Nested delegation, yielding, root accounting and propagation | Root plus two subplanner levels; no parent-slot deadlock; cancel/pause reaches descendants; budgets are conserved; nested cycles rejected |
| Adaptive graph revision | Event-driven split/replace/defer with selective invalidation | Reject stale revisions and active-writer invalidation; preserve independent accepted results; retry cannot reset resource/attempt budgets |
| Real pilot | Bounded complex change using existing integration/review gates | Combined final-head tests/review, operator interventions, wall time, spend, context use and handoff omissions measured against a comparable flat crew |

Learning/report delivery can be developed independently of recursive scheduling.
The [UI audit workflow](2026-09-09-overnight-ui-audit.md) uses the same schedule,
report delivery and lessons infrastructure, with a browser driver and a separate
visual judge. Keep exploratory findings distinct from required journey results.
Recursive context ownership should be designed into the task contract now; its
depth can expand as pilots justify it. Reports should track whether the extra
planning improves completed objectives and reduces rework, rather than treating
more tasks or more agents as success.
