# Crews and workflow graphs

A **crew** is the connected group of pods collaborating on a run. Its
**workflow graph** declares bounded tasks and dependencies. A **handoff** carries
an accepted revision and evidence; a dependency says the receiving task must
wait for that output. Each task has a durable child run, ordinary attempts,
an isolated branch, and the existing admission, lease, CI and review gates.

## Dispatch and inspect

The `full-stack` example has backend and frontend tasks in parallel, followed
by integration. It has no automatic trigger and uses supervised feature
workflows, so final landing retains the existing human supervision policy.
Adapt the instructions and acceptance criteria to a bounded issue before use.

```sh
fleet --pg "$FLEET_PG_URL" crew run owner/repo#123 --workflow full-stack
fleet --pg "$FLEET_PG_URL" crew inspect RUN
fleet --pg "$FLEET_PG_URL" crew pause RUN
fleet --pg "$FLEET_PG_URL" crew resume RUN
fleet --pg "$FLEET_PG_URL" crew retry RUN backend
fleet --pg "$FLEET_PG_URL" crew cancel RUN
```

`inspect` returns JSON containing task roles, dependency edges, waiting reasons,
accepted SHAs, pinned inputs, child run and attempt identities, branches,
policies, historical attempts, usage and crew controls. `retry` invalidates the
selected task and its descendants while preserving independent accepted work.
It refuses active descendants, completed objectives and exhausted declared
attempt limits. Replacement attempts use fresh isolated branches and preserve operator pauses,
tool restrictions, egress restrictions and per-attempt limits. Cancelled
crews cannot be resumed.

## Declaring a graph

Use `executor: crew`, `crew_budget: {tokens, wall_s, max_parallel}`, and a
`tasks` list. Each task declares `id`, `workflow`, `role`, `instructions`,
`acceptance`, `attempts`, and `depends_on`. A graph requires exactly one
nonoptional `integration` role that depends on every task, directly or
transitively. Dependencies use an all-accepted join. A task marked
`optional: true` may be skipped if its attempts terminate without an accepted
output; this is explicit partial-outcome authorization in the graph.

Invalid cycles, unresolved dependencies, duplicate IDs, missing workflow
references and missing review/CI/evidence/ownership gates fail before dispatch.
`coordinator` is reserved for the parent crew. Tasks currently share the parent
repository and issue; cross-repository task dispatch is not supported.

The graph is fixed at dispatch. `validate_crew` accepts only code workflows as
task references, so a task cannot currently invoke another crew or finish with
only a discovery/report artifact. The reserved coordinator address is not a
persistent planning agent. Retry can invalidate existing tasks but does not
decompose an objective or revise the graph. See the proposed
[recursive planners](design/2026-09-09-learning-recursive-planners.md#recursive-planners)
for nested crews, planner checkpoints, and bounded graph revision.

## Acceptance and integration

Child writers pass verification, CI and independent read-only review. They
produce immutable accepted SHAs and automatic addressed handoffs, without
merging their individual PRs or closing the parent issue. A receiving task
reads `crew.inbox` and explicitly accepts or rejects a handoff using
`crew.respond`; ordinary chat and message delivery do not accept work.

A dependent workspace fetches and merges the exact pinned accepted SHAs.
Conflicts remain visible for the task owner to resolve. Verification refuses a
head that does not contain every pinned ancestor. The integration task must
run combined tests, obtain CI and independent review of the integrated head,
and satisfy the original workflow's landing policy. The parent finishes only
after integration finishes. A rejected or unaccepted input handoff blocks
landing.

Pause/cancel and ancestor task pauses apply at admission and worker tool or
watchdog boundaries. Shared token and wall usage includes child attempts, including elapsed time for
currently active attempts;
actual pod capacity still comes from the normal admission and lease engine.
Crew `max_parallel` counts active task runs, including CI/review waits, so a
waiting task retains its crew slot. Existing repository priority, day budgets,
per-attempt limits, deliberate pauses and supervised landing policies continue
to apply. The graph does not bypass them.

State and dispatch are transactional in Postgres. Restarting the daemon or
reconciling the same graph concurrently does not create duplicate child runs
or repeat an accepted join. Historical failed attempts remain in the ledger.

## Local reviewer and advisor isolation

Local dsh reviewers/advisors require Docker sandbox mode. Their repository is
mounted read-only by the container runtime; unrestricted native shell/file
tools cannot modify the reviewed source. Their separate dsh home and container
scratch space remain writable. Disabling the sandbox or requesting an
interactive local read-only role fails before the agent starts.

For these roles, `tests.run` and `build.run` execute in a fresh disposable copy
inside the container so test caches and build products remain usable. The
source mount stays read-only and command exit codes are preserved. The test
result identifies this execution scope. Governed commit/push/PR-creation tools
are also denied for a read-only workspace even if a policy is misconfigured.
