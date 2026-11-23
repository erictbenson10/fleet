# Crews, workflow graphs, and reliable continuation

Date: 2026-09-09 (America/Los_Angeles).

Status updated September 9, 2026: the crew, CI recovery and bounded local review
implementation shipped in `985cf15` (PR #228), verified on CT 100 at about
21:47 PDT. The baseline and failure observations below describe the earlier
`fb97ae3` deployment; they are historical evidence, not current behavior claims.
No crew runs were present in the inspected ledger, so a successful real crew
pilot remains unverified. See the current capability table below.

This extends the [v1 design](2026-09-03-v1-spec.md) and
[implementation spec](../IMPLEMENTATION.md). The
[algorithm document](../FLEET_ALGORITHM.md) describes implemented behavior;
keep planned behavior here until implementation and deployment are verified.

## Current capability status at `985cf15`

| Area | Installed behavior | Remaining work or verification |
|---|---|---|
| Crew tasks | Durable child runs, dependencies, selective invalidation, shared budgets and isolated integration | Real workload pilot; nested crews and graph revision |
| Handoffs | Addressed messages, pagination, receipts, revision-bound acceptance | Planner summaries and subtree context ownership |
| CI recovery | Scoped diagnostics, bounded waiting, failure classification, strict evidence reuse and external completion reconciliation | Verify actual webhook provisioning/delivery separately |
| Review/advice | Local independent review, structured verdicts, bounded paid escalation and local read-only advice | Controlled quality and harness comparisons |
| Acceptance plans | Durable behavior/check/scope/risk plans in worker/reviewer context and PRs | Objective-level checkpoints and adaptive planning |
| Learning | Per-attempt summaries and recent lessons by repository/area; merit view | Validated aggregate lessons and retrieval lifecycle |
| Reports | On-demand `fleet digest`; configurable ntfy HTTP sender | Schedule, durable analysis reports and delivery tracking; ntfy was disabled at inspection |

Operational details: [crews](../crews.md), [CI recovery](../CI_RECOVERY.md),
[model routing](../MODEL_ROUTING.md), and [algorithm](../FLEET_ALGORITHM.md).
The next [learning and recursive planning design](2026-09-09-learning-recursive-planners.md)
extends this implementation rather than repeating its original backlog.

## Vocabulary

| Term | Meaning |
|---|---|
| Workflow | A reusable process definition, such as `bugfix` or `feature`. |
| Workflow graph | The tasks and connections defining how work proceeds: dependencies, parallel branches, joins, and handoffs. |
| Run | One execution of a workflow for a particular change or objective. |
| Crew | The group of pods collaborating on that run. Membership can change as tasks start, finish, or retry. |
| Task | A durable unit of work in the graph, with an owner role, inputs, expected outputs, and acceptance criteria. |
| Pod | A worker execution assigned to a task, with a harness, model, workspace, permissions, and resource allocation. Existing pods remain visible through their attempt identifiers. |
| Attempt | One execution attempt of a task. Each crew task has a child run with its own numbered attempts. A retry retains task identity and history. |
| Dependency | A connection that requires an upstream task's accepted result before a downstream task becomes eligible. |
| Handoff | A connection that transfers an explicit work package or result, including artifacts, evidence, and revision identifiers. |
| Fanout | Creating or admitting independent tasks that may execute in parallel. |
| Join | Waiting for the specified upstream results before integration or another downstream task can start. |
| Advisor | An on-demand crew role that answers a bounded technical question or recommends a next step. Advice is not approval and does not transfer task ownership. |

Use “crew” for people-facing descriptions of collaborating pods and “workflow
graph” for their structure. Keep `workflow`, `run`, and `attempt` identifiers
compatible with existing records and commands; adopting the vocabulary does
not by itself rename database tables or introduce new CLI commands.

Example: “This run has a four-pod crew: backend and frontend work in parallel,
then hand off to integration and review.” A graph node represents a task;
its assigned pod and attempts are executions of that node. Retrying a task
does not duplicate the logical node. Message exchanges do not create scheduling
dependencies automatically. Dependencies should be acyclic; bounded retry
transitions are modeled separately.

## Historical baseline and requirements at `fb97ae3`

| Area | Baseline at `fb97ae3` | Required extension |
|---|---|---|
| Fanout | A harness can use subagents. Fleet reserves KV/sequence headroom for them. | Durable child tasks and membership in a crew; explicit dependencies, joins, scheduling, and independent retry. Headroom alone is not child lifecycle management. |
| Workflow execution | Code workflows follow a sequential stage list. The meeting workflow has its own executor. | Graph execution for composed code changes; role-specific tasks and integration. Existing workflow files must keep working. |
| Messaging | `announce` broadcasts within a repository; `inbox` reads broadcasts and claim notices. `fleet say` addresses an operator message to a pod. | Pod-to-pod addressed messages, conversations scoped to a run/crew, durable delivery and acknowledgment, and explicit handoffs. |
| Permissions | Fix pods have coordination tools; review pods lack `announce`/`inbox`. Both lack `ci.status` in the inspected workflow allowlists. | Read and coordination capabilities appropriate to each role, with automated validation that prompts and policies agree. |
| Decomposition | Workers can file child issues or return `partial`. | Child tasks connected to the parent objective, with dependencies and completion aggregation. Filing an issue alone does not make a scheduled child node. |
| Shared ownership | Advisory path claims expose conflicts; merge checks use claims. | Ownership of interfaces, coordinated conflict resolution, isolated parallel work, and explicit integration of results. |
| CI repair | `ci` polls combined status for attempts in `ci_wait`; failures queue another fix attempt on the same branch. | Failure details, commit-aware continuation, bounded waiting, accurate failure classification, and reconciliation with later PR/CI changes. |
| Recovery | Attempts can retry on the same branch; restart handling preserves work in some paths. | Checkpoints at task and handoff boundaries, evidence validity across attempts, and recovery without unnecessary edits or repeated successful work. |
| Claude usage | The inspected deployment prefers `claude-opus-5` through `claude-code` for review, falling back to the local worker model when unavailable. The configured review budget is 6,000,000 tokens/day. | Local-first review and advice, explicit escalation criteria, and a shared paid-usage budget. A token budget is not a measurement of Claude credits. |
| Harness value | `dsh` drives local Qwen workers and integrates their model/tool execution with Fleet. | Comparative evidence of its contribution to quality, completion, cost, and operational friction; a replaceable harness boundary. |

Baseline code: [workflow schema](../../src/fleet/workflow.py),
[stage engine and CI loop](../../src/fleet/reconcile.py),
[worker context and verification](../../src/fleet/sentinel.py),
[coordination tools](../../src/fleet/mcp_tools/coord_ops.py),
[message delivery](../../src/fleet/mcp_tools/context.py), and
[child issue tools](../../src/fleet/mcp_tools/gitea_ops.py).

## Historical failures and limitations at `fb97ae3`

These are observations from the inspection, not new issue tickets or claims
about every run. Recheck current PR state when implementing a fix.

1. **CI diagnostics are denied to workers.** Attempt `42c1.1`, Corner issue
   [#1680](https://git.example.internal/cornerstone/corner/issues/1680), showed
   `denied: ci.status not in policy`. The tool exists, but workflow permissions
   omit it. This does not prevent the daemon's own CI polling.
2. **A retry receives insufficient failure context.** Attempt `d388.1`, issue
   [#1721](https://git.example.internal/cornerstone/corner/issues/1721), recorded
   a failed security gate on PR
   [#1733](https://git.example.internal/cornerstone/corner/pulls/1733). The next
   attempt's prior-attempt section said only `CI failure`; it did not include
   failed-job logs or assertion details. Job states were in the event ledger,
   but were not carried into that context section.
3. **Continuation exhausted attempts despite completed branch work.** For the
   same run, `d388.2` ended with `missing evidence: tests-red-green`, and
   `d388.3` ended with `no changes produced`. Prior evidence was listed in
   the context pack, while verification required evidence in the new attempt.
   At inspection, PR #1733's head `897977e7` was green and merged, but Fleet
   still recorded the run as parked. This establishes a continuation and
   reconciliation gap; it does not establish that old evidence was valid for
   every later revision, or that Fleet performed the merge.
4. **Incomplete CI can wait indefinitely.** `poll_ci` has no deadline for
   missing/pending statuses or a PR lookup returning no open PR.
5. **Infrastructure status errors consume task attempts.** Status reduction
   folds `error` into failure; the CI retry path consumes an attempt without
   distinguishing a runner problem from a failing assertion.
6. **Repair starts before the full failure set is known.** The recorded failure
   for `d388.1` arrived while several other checks were pending. Early
   diagnosis is useful, but the repair handoff must account for other checks
   as they finish instead of treating the first failed check as the whole run.

At inspection, the three active Corner attempts (#1680, #1691, #1705) were
explicitly paused by a supervisor. Their lack of progress was intentional;
these observations do not authorize resuming or duplicating that work.

## Requirements

Minimizing Claude credits and unnecessary delays is an explicit product
priority, added by the operator during this design review. Achieve it through better
routing, bounded advice, complete context, and appropriate permissions while
preserving correctness, independent review, and required evidence.

### R1. Reliable CI repair within existing workflows

Keep CI repair inside `bugfix`, `feature`, and their supervised variants.
No separate `ci-fix` workflow is required for this behavior.

- Give repair workers permitted access to CI status and scoped failed-job logs.
  Supply repository, PR, head SHA, workflow run/job identifiers, failed checks,
  log links/excerpts, assertion or setup errors, and outstanding checks.
- Distinguish product/test failures from infrastructure failures, cancellation,
  missing CI, and stale results. Classification must use available job evidence;
  an ambiguous result must not silently count as a product failure.
- Use a CI event as the preferred notification mechanism, with periodic
  reconciliation as recovery for missed events. Verify the actual deployed
  Gitea event delivery contract before choosing an event type; repository CI
  already documents unreliable `workflow_run` behavior. Polling is functional
  today and is not itself a repair bug.
- Make duplicate, delayed, and out-of-order notifications safe. Bind decisions
  to the current head and CI run; allow only one active repair for a task/head.
  An old SHA's failure must not restart work on a newer green head.
- Allow early diagnosis, but gather the completed failure set before committing
  a repair plan, or explicitly refresh that plan when additional checks fail.
- Bound missing/pending CI waits and report an actionable blocker. Preserve
  manual pause and supervised landing policies throughout retries.
- Watching a Fleet-owned run does not authorize adoption of unrelated PRs.
  Any future repair of an existing external PR needs explicit ownership/admission.

### R2. Continuation, evidence, and external state

- Continue from the existing branch and last accepted task output. Reuse valid
  work; do not require an artificial new commit just to pass a retry gate.
- Record evidence with base/head SHA, test command and scope, environment or
  dependency identity, result, and durable artifact references. Reuse evidence
  only when those inputs remain valid. Rerun affected checks after changes and
  verify the final integrated head. Merely finding an old “passed” event is
  insufficient.
- Allow a verification-only continuation when implementation is already
  complete, while preserving all required tests and review gates.
- Reconcile later CI success, externally merged/closed PRs, and issue state.
  Record an external merge as such; retain the original attempt failures and
  do not claim Fleet reviewed or landed work it did not perform.
- Carry forward applicable policy, resource limits, ownership, pause state,
  and context across retries. Keep infrastructure retry limits distinct from
  the product-fix attempt budget, with bounded escalation for both.
- Make completion and critic verdicts structured and durably recorded. Missing
  or invalid verdicts must be visible blockers, with the review artifact
  retained, rather than relying solely on a prose summary's formatting.

### R3. Fanout and joins as durable workflow tasks

- Store parent/run relationships, crew membership, task IDs, dependency edges,
  role, acceptance criteria, inputs, outputs, and per-task attempts.
- Admit independent tasks in parallel under actual capacity and shared crew
  budgets. Track each child's lifecycle and spend; do not treat estimated
  subagent headroom as proof that a concurrency bound is enforced.
- Define join conditions explicitly: all required upstream outputs must be
  accepted. Optional tasks and partial outcomes need declared behavior.
  A failed child must block dependent work and surface its reason.
- Retry only the affected task and downstream work invalidated by its changed
  output. Preserve successful independent work. Restarting the daemon must
  not create duplicate children or execute a join twice.
- Propagate pause/cancel and escalation intentionally. Preserve CODS queue and
  GPU priorities, leases, budgets, and existing running work.
- Validate graph structure and required roles/gates before dispatch. Unknown
  tasks, unresolved dependencies, and cycles must fail validation rather than
  silently skip required work.

### R4. Crew messaging and handoffs

- Support addressed messages to a task/pod and broadcast to the current crew.
  Keep repository-wide announcements as a separate scope.
- Persist sender, recipient/scope, run, message ID, reply/thread ID, timestamp,
  and delivery/acknowledgment state. Delivery and acknowledgment are different;
  seeing a message is not the same as accepting a handoff.
- Deliver pending messages at safe worker boundaries, retain them across
  restart and replacement attempts, and avoid loss or duplicate processing.
  Support pagination/cursors without silently dropping busy-crew traffic.
- A handoff contains the output summary, revision/artifact references, evidence,
  unresolved questions, and acceptance conditions. Downstream tasks explicitly
  accept or reject it with a reason; ordinary chat cannot mark work complete.
- Let reviewers coordinate without gaining code-write or merge permissions.
  Test the tool policies against each role's expected behavior.

### R5. Complex changes, ownership, and integration

- Plan a larger change as bounded tasks with explicit interface contracts and
  owners. Cross-repository tasks must identify each repository and revision;
  dependencies cannot be inferred from issue prose alone.
- Use isolated branches/workspaces for parallel writers, with a designated
  integration task. Advisory claims remain useful, but overlapping claims or
  incompatible API/schema changes require an explicit resolution/handoff.
- Integrate accepted outputs, resolve conflicts, then run combined tests and
  independent review on the exact integrated revision. Individual green
  branches do not establish that the combined change works.
- Link follow-up issues to the parent task and show whether they are required
  to complete the objective or deliberately deferred. Partial completion must
  not silently close an unfinished parent.
- Preserve the unit-test bar: never lower coverage, skip valid tests, weaken
  assertions, or remove gates to make a repair succeed. Every behavior change
  needs unit coverage; every regression fix needs a test that fails without it.

### R6. Operator visibility

Show the crew and workflow graph for a run: task roles, dependencies, fanout,
joins, pod/attempt identity, branch/head, accepted outputs, unresolved handoffs,
messages, budgets, and why a task is waiting. Distinguish intentional pauses,
CI waiting, exhausted retries, failed integration, and work completed outside
Fleet. Keep historical attempts visible without presenting a superseded
attempt as the run's current blocker.

### R7. Minimize Claude credits and unproductive work

- Prefer deterministic checks and local models for routine implementation,
  diagnosis, and review. Keep independent review: a separate reviewer context,
  appropriate role/prompt, and the same evidence requirements. Evaluate local
  review quality before expanding its authority on higher-risk changes.
- Escalate to Claude only for a recorded reason: a defined risk class needing
  stronger review, a bounded local attempt that cannot resolve a specific
  uncertainty, or an explicit operator request. Do not automatically launch a
  paid review at every successful worker attempt merely because Claude is up.
- Run readiness checks before invoking a paid reviewer: diff and final SHA,
  required evidence, CI state, accessible artifacts, and valid tool permissions.
  Missing logs or a broken permission should be repaired deterministically.
- Share a paid-usage allowance across advice, review, retries, and child pods,
  with per-call ceilings and a run/day limit. Record the escalation reason,
  provider/model, input/output/cache usage, and observed provider credits/cost
  where available. Label estimates; do not equate local tokens or an internal
  model alias with actual Claude billing. Budget exhaustion must be visible.
- Send the relevant diff, failure details, and a concise work summary; avoid
  repeated repository exploration and redundant review of unchanged work.
  Reuse advice/review only while its revision, scope, and assumptions remain
  valid. A changed integrated head still requires the applicable checks.
- Compare paid usage per accepted result, including supervision and repair
  overhead. Zero Claude calls with endless local retries is not success.

### R8. Remove unnecessary holds and routine permission blocks

- Define role capabilities before dispatch and validate them against the task
  and prompt. CI reads/logs, tests, approved workspace edits, artifact capture,
  and crew communication should work within their declared scope without a
  new permission question for every routine action.
- Carry existing operator authorization into retries and dependent tasks. A
  bounded, preauthorized read-only advisor should not need another approval
  each time it is consulted; paid escalation must still fit its allowance.
- Distinguish a broken tool policy from a product failure. Return the missing
  capability and intended scope, then route policy repair to the controller or
  operator when needed. A worker must not grant itself arbitrary permissions.
- Keep reviewer/advisor work read-only, preserve real secret/path fences,
  supervised merge rules, deliberate pauses, and approval for actions outside
  the authorized task. Routine capability repair must not remove those limits.
- Every hold must name a concrete blocker, responsible role, and next action.
  Release resolved holds automatically when their evidence is current. Advice,
  stylistic preferences, or a missing prose verdict must not cause indefinite
  unexplained waiting; invalid verdicts get bounded recovery, never implicit
  approval.

### R9. Summon bounded advice on demand

- Let a task request an advisor with a precise question, attempted approaches,
  relevant code/CI/artifacts, and a requested answer format. Use the same crew
  messaging and handoff infrastructure rather than a separate unmanaged agent.
- Default to a local read-only advisor with a small context, token/time budget,
  and no ability to merge, expand scope, change permissions, or start an
  unbounded chain of other advisors. Claude advice follows R7's escalation rule.
- Return a recommendation, supporting evidence, uncertainty, and suggested
  next action to the requesting task. The worker retains ownership; the advisor
  does not replace independent review or the final test gates.
- Persist the question/answer and invalidate it when material assumptions
  change. A retry should not pay to ask the identical question again.
- Time out visibly and allow independent work to continue. Repeated advice
  without progress escalates once with a summary rather than spawning more pods.

### R10. Establish whether the DeepSeek harness helps

In this deployment, **the DeepSeek harness (`dsh`) is the agent runtime, while
the configured worker model is local `Qwen3.8-27B-FP8`**. These are separate
choices. Claude review uses a separate `claude-code` adapter.

The [dsh adapter](../../src/fleet/harness/dsh.py) starts the worker, bridges
session activity and usage into Fleet, detects stalls, and converts output
markers into outcomes. The runtime supports the workers' model/tool loop and
harness-level subagents; the installed headless profile includes the Fleet MCP
client. Fleet supplies orchestration, workspaces, tool policies, evidence gates,
leases, and retries. Crew graphs do not appear simply by switching harnesses.

The inspection establishes those functions, not a causal improvement in task
success. Historical profile/plugin, usage-accounting, and resume-home fixes show
integration overhead; they do not prove that all such faults remain unfixed.
Conversely, the observed `ci.status` denial comes from Fleet's allowlist, not
from evidence that dsh refused a permitted call. Raw parked/done counts are not
a harness benchmark: retries, intentional holds, external merges, and task
difficulty confound them.

- Compare dsh against another compatible adapter using the same local model,
  fixed revisions, prompts, tools, test gates, task set, budgets, and resource
  limits. Do not attribute a Qwen-versus-Claude model difference to the harness.
- Include simple repairs, CI continuation, restart recovery, tool/message
  delivery, and parallel tasks with integration. Run in isolated benchmark
  workspaces without duplicate live issue ownership or production mutations.
- Measure correct task completion and regressions, accepted-result latency,
  local tokens/compute, Claude usage including rescues/review, human
  interventions, permission denials, duplicate work, and restart reliability.
- Preserve the [Harness protocol](../../src/fleet/harness/base.py) so the
  controller can replace or simplify the runtime without rewriting workflows.
  Retain dsh if measured benefits justify it; switch only when a tested
  alternative improves these outcomes without weakening protections.

This is a required evaluation, not an instruction to replace dsh immediately
or spend Claude credits on an unbounded comparison.

## Implementation follow-through

The operational implementation is documented in [crews](../crews.md),
[CI recovery](../CI_RECOVERY.md), [model routing](../MODEL_ROUTING.md), and
[dsh diagnostics](../DSH_DIAGNOSTICS.md). These describe the supported behavior
and configuration. The requirements below remain the design of record; the
original baseline observations and documentation-only delivery statement refer
to the earlier documentation PR.

Durable tasks currently share one repository and issue. Cross-repository graphs,
provider-currency accounting, and a controlled same-model comparison against an
alternate production harness are not claimed by this implementation. Native
session export is configurable but requires a reachable collector; it is OTLP
logs, not a claim that distributed trace spans are being collected.

## Delivery order and acceptance

| Order | Deliverable | Required proof before claiming completion |
|---|---|---|
| 1 | R1/R2: CI diagnostics, permissions, and continuation | A real test failure supplies actionable logs, produces a repair on the same PR, and reaches final-head verification. Duplicate/stale events do not duplicate repair. An infrastructure failure does not burn a product attempt; absent CI times out visibly. |
| 1a | R7/R8: cost routing and permission readiness | A routine eligible task completes with local independent review and zero Claude calls. A paid escalation records its reason and stays within the shared allowance. Expected role tools work without repeated questions; forbidden scopes, deliberate pauses, and required review remain enforced. |
| 2 | R2: evidence and state reconciliation | Reproduce the #1721 sequence in a regression fixture. Valid evidence can continue without a dummy commit; changed inputs invalidate it. An external merge updates current status while retaining failure history. Invalid/missing critic output blocks completion visibly. |
| 3 | R3: durable graph and fanout/join | Two independent children run concurrently; integration waits for both. One child's failure/retry preserves the other's result. Restart, pause, cancel, budget limits, and duplicate dispatch are covered. Invalid graphs fail before admission. |
| 4 | R4: crew messaging | Addressed and broadcast messages reach the correct crew/task, survive retries, and support replies and explicit handoff acknowledgment. Test denied scopes, reviewer permissions, and a backlog exceeding one inbox page. |
| 5 | R5/R6: complex-change integration and visibility | Backend/frontend example completes through an integration task and review. Incompatible interfaces and overlapping edits block visibly until resolved; final evidence names the integrated SHA. The graph explains every wait and preserves existing workflows. |
| 6 | R9: bounded advisor | A worker receives useful local advice and continues; repeated requests reuse valid answers, timeouts remain bounded, and paid fallback obeys the same budget. Advisor output cannot approve or merge the change. |
| Parallel evaluation | R10: harness comparison | Publish a controlled comparison with the same model and gates, measured outcomes and limitations, and a keep/simplify/replace recommendation. No runtime replacement is claimed without deployment verification. |

Implementation work must add meaningful unit/regression tests, run required CI
without weakening gates, and verify deployment separately. The current status
table distinguishes installed mechanisms from remaining requirements. Updating
these documents does not dispatch a pilot, resume paused work or enable reporting.
