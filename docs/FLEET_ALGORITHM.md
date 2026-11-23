# Fleet algorithm

Source baseline: the September 10 backlog integration. The separate
[integration report](INTEGRATION.md) records verification and deployment. This
guide describes implemented mechanisms. A mechanism being installed does not establish that a real workload
has successfully exercised it. The [phase-1 algorithm snapshot](FLEET_ALGORITHM_PHASE1.md)
is retained for interpreting older runs; its line numbers and limitations are
historical. Source references below use function names to avoid stale line numbers.

## Control loop and state

`Reconcile.tick` in [reconcile.py](../src/fleet/reconcile.py) runs label discovery,
lease expiry, question expiry, CI reconciliation, crew reconciliation, advice
expiry, admission, review, and budget checks, then records a heartbeat. The daemon
also handles CI notifications; [CI recovery](CI_RECOVERY.md) explains their
validation and periodic recovery. Webhook code being installed is separate from
provisioning and verifying live event delivery.

[Postgres](../src/fleet/db/schema.sql) holds runs, attempts, events, policies,
crew tasks, messages, and usage. [store.py](../src/fleet/store.py) provides
transactional access. [model.py](../src/fleet/model.py) defines the states.
[lease.py](../src/fleet/lease.py), [admit.py](../src/fleet/admit.py), and
[reconcile.py](../src/fleet/reconcile.py) enforce leases, resource admission,
priority, pauses and retries. Infrastructure/harness retries have separate
bounds from task attempts. An operator interruption is recorded distinctly.

A queued or historically parked attempt is not proof that work is currently
running or waiting on an operator. Inspect the current run, latest attempt,
policy and external PR state together. Retries and later external completion
retain their historical failures.

## Workflows and execution

[workflow.py](../src/fleet/workflow.py) supports `code`, `crew`, `meeting`, and
`extract`, and `actions` executors. Code workflows follow implementation, verification, push,
CI, independent review, landing and closure. Bugfix and feature prompts differ;
supervised variants retain operator landing. Only configured triggers authorize
automatic routing. Loading a workflow file does not automatically enable it.

`label_diff` skips an existing route when its normalized issue labels match
`labels_seen` — with one carve-out added for cornerstone/fleet#235: an
unchanged route whose only run has since ended is looked at again. A run that
finished `requeue_after_s` (default 24 h) ago in `parked` state may be
reopened. Intentional `declined` outcomes, including "already fixed", are
terminal until an explicit human requeue or relabel; the daily scan must not
buy the same answer again. Human-owned routes, open runs and a non-positive
`requeue_after_s` also prevent automatic redispatch. The scan does not
reconsider policy changes with unchanged labels.

Closed forge issues are excluded from routing and checked again without the
label-scan cache immediately before admission and before requeueing. A closure
observed after the harness also finishes the run without publishing another PR.
`gitea.issue.resolve` gives fix/feature pods a way to close their own stale open
issue without a no-op commit: it requires a merged PR explicitly referencing
the issue, merged into the run's base, its merge commit in the current base,
and the latest successful `tests.run against=base` bound to that exact base
head. The pod must explain completion of the entire issue; partial feature
slices and remaining ops work do not qualify. Closure is confirmed at the forge
before the run becomes `done`, with a durable `issue.resolved` event and no new
merge credit. Reopening such an issue explicitly permits a new run.

The
count of trigger-labelled open issues with no open run rides in the tick line
(`unworked`) and `fleet status` (`last_tick`), so a stalled backlog is visible
instead of reading `routed: 0, runs_created: 0` all night. See the dated
[idle-backlog diagnosis](design/2026-09-09-workflow-queue-recovery.md#observed-idle-backlog)
for the counts that motivated it.

[sentinel.py](../src/fleet/sentinel.py) prepares isolated workspaces and the
context pack, runs a harness under the attempt policy, records usage/results,
and verifies outputs. [harness/base.py](../src/fleet/harness/base.py) defines the
adapter boundary. Read-only discovery/planning/report tasks are not yet generic
crew task types: `validate_crew` requires a code workflow with its gates.

`task.plan` stores the expected behavior, reproduction/scenario, checks, scope
and risks. For policies that include this tool, the plan is required at governed
publication and verification boundaries. Plans survive retries and appear in
worker/reviewer context and PR bodies. They do not prove the checks passed.
See [acceptance plans](autonomy-quick-wins.md).

## Crews and integration

[crew.py](../src/fleet/crew.py) contains `validate_crew`, `queue_crew`,
`reconcile_crews`, `accept_task`, `retry_crew_task`, `prepare_inputs` and
`verify_inputs`. The [crew guide](crews.md) explains their operator contract.

- A validated, predefined graph creates durable child runs for eligible tasks.
  All tasks share one repository and issue. Required dependencies wait for
  accepted outputs. There is exactly one required integration task.
- Child writers retain verification, CI, evidence, ownership and independent
  review gates. Acceptance pins their immutable SHA; individual child PRs do
  not merge or close the root issue.
- Dependent tasks explicitly accept handoffs and integrate pinned SHAs. Conflicts
  remain visible, and verification checks that every required SHA is an ancestor
  of the final head. Final integrated evidence and review still apply.
- Retrying a task invalidates its descendants while preserving independent
  accepted work. Active descendants must be paused or finished first. Shared
  budgets, ancestor pauses and cancellation apply to the whole crew.
- `max_parallel` counts active task runs, including CI/review waits. It does not
  represent idle planner slots or an unlimited recursive worker pool.

[coord_ops.py](../src/fleet/mcp_tools/coord_ops.py) and
[crew_message_store.py](../src/fleet/crew_message_store.py) provide addressed and
crew-wide messages, pagination, replies, acknowledgment, and revision-bound
handoff acceptance/rejection. Delivery is distinct from acceptance. Repository
announcements retain a separate scope.

At inspection there were no crew runs in the production ledger. The code and
regression suite establish implemented behavior; a real crew pilot remains
necessary before claiming production outcome quality.

## CI, evidence and review

[CI_RECOVERY.md](CI_RECOVERY.md) describes scoped status/log reads, waiting for
outstanding checks, failure classification, same-branch repair, bounded missing
CI waits, and reconciliation of externally completed work.
[evidence.py](../src/fleet/evidence.py) binds evidence to revision/tree, command,
base and environment inputs. Strictly matching evidence can support a
verification-only continuation. Unbound legacy success or a newer failed result
cannot establish current acceptance.

A `tests-red-green` or `build-log` record bound to head A carries over to head
B only when `base_only_carry` proves every commit between them is a base merge
that left the PR's own patch byte-identical (`git diff merge-base..head`, full
blob ids, no renames), no PR commit follows A, and the base changes touched no
PR file, no path named in the acceptance plan's scope or the recorded command,
and no install/build/test-collection input on the way to one of them. A
command naming no path, a conflict, a shallow history or any git failure keeps
the record unbound. The carried record is rebound with `carried_from` and the
reason. Screenshots never carry.

A build/test record whose command never ran against the tree — a `cd` into a
swept worktree, exit 126/127, a shell "not found" — is an infrastructure error
(`infra_error`, also recognised from the stored log of older records). It
neither establishes nor revokes a kind. Evidence replay replays the command
that produced the record, with absolute paths into the attempt's own worktree
made repo-relative, and does not repeat an unchanged replay at the same head
within 15 minutes. An evidence-only hold whose remaining gaps failed replay only
for environmental reasons becomes a fleet re-run (`failure_class: infra`,
attempt `n+1`, bounded by the attempt ceiling) instead of a human park.

`sweep_resolved_blocked` closes out blocked (parked/escalated) runs whose owned
PR merged (external merge event, run `done`) or whose issue closed
(`issue.resolved`, run `done`), at most 20 reads per tick and once an hour per
run. A PR closed without merge on an open issue stays for a human.

The fleet closes what landed. Its own merge closes the issue in the `close`
stage (with the merge commit and PR link). A run's own PR merged outside the
fleet (a human merge, a bundle) closes the issue from `poll_ci`,
`sweep_resolved_blocked` or the unworked scan when the merge commit is
contained in the base head (Gitea `compare base_head...merge` is empty), the
run never ended `partial`, and the run's latest critic verdict says
`Fixes the issue: yes`; the comment (`fleet:landed=<run>`) carries the PR,
merge commit, base head and review line, and an `issue.closed` event makes it
once-only, so a human reopen is never re-closed. `gitea.issue.resolve` lets a
pod close its own issue instead of declining: `merged_pr` counts when the PR is
the run's, superseded the run's, or names the issue with a verb anywhere in its
body, title, a reference list (`refs #1, #2 (#pr), #N`) or merged commit
messages; `fixed_in` names a commit already on the base for a fix that never
named the issue. Both need the commit to be an ancestor of the current base
head and a passing `tests.run against=base` at that head. A pod's reasoned
decline retires the issue from the trigger backlog: the trigger label comes
off, `fleet:declined` goes on, a `fleet:declined=<run>` comment quotes the
reason, and the route records the new labels so re-adding the trigger label
dispatches a fresh run. Human ejects, fence refusals, questions asked in prose,
"already fixed on branch" (a fix with no PR) and timed-out questions are not
retired. The unworked scan settles at most 5 such issues per tick.

[MODEL_ROUTING.md](MODEL_ROUTING.md) describes local independent review,
structured current-head verdicts, sandbox isolation and bounded paid escalation.
`ReviewRoutingConfig` defaults to local-first even if the configured premium
review model/harness names remain present. The default paid limits are 100,000
tokens/call, 300,000/crew or run, and 600,000/day. These are token allowances,
not observed provider currency. Verify effective configuration when operating.

[advice_ops.py](../src/fleet/mcp_tools/advice_ops.py) creates bounded local
read-only advice jobs on a clean pinned revision. Duplicate requests reuse their
identity; revision changes mark answers stale. Advisors cannot recursively request
advisors and cannot approve implementation. This is distinct from the proposed
recursive planning role.

## Existing learning and reporting

`Sentinel._record_lesson` saves a truncated harness final summary as a `lesson`
event when one exists. `Store.list_recent_lessons` selects the five most recent
for the same repository and named area; the context pack includes them. The
mechanism is durable, but does not validate a summary, consolidate duplicates,
track contradictory conclusions, or establish that advice is still applicable.

`Store.merit` and `fleet merit` expose the [merit view](../src/fleet/db/schema.sql)
by model, prompt version, effort and area. Its current weights are: merged clean
+1, at least one evidence event with `ok=true` +1, CI success without a preceding
run-level CI failure/error +1, and each recorded held verdict -2. There is no
separate failure-class or declined bonus in this view. The SQL is authoritative;
these descriptive signals are not an automatic policy or model-training loop.

`fleet digest` in [cli/actions.py](../src/fleet/cli/actions.py) renders a snapshot
on demand. Its mention of a 07:00 digest does not install a timer or post a report.
[notify.py](../src/fleet/notify.py) implements an HTTP ntfy sender with logging
when disabled. CI deployment notifications are a separate sender path.

The inspected config and every available config backup from September 3–9 had
`ntfy.enabled: false`. The initial implementation explicitly defaulted alerts
off during phase 1. This supports an inherited rollout default; it does not
identify a later operator decision or establish a working phone subscription.

## Next extensions and documentation maintenance

[Learning and recursive planning](design/2026-09-09-learning-recursive-planners.md)
proposes consolidated evidence-backed lessons, scheduled self-review and reliable
delivery, artifact-producing tasks, and recursive subplanners with checkpoints.
The automation layer and recap, triage, UI test, release and consolidation
workflows are now integrated; see [automation operations](AUTOMATIONS.md).
Schedules still require configuration. The proposed
[overnight UI audit](design/2026-09-09-overnight-ui-audit.md) extends the basic
browser workflow with recordings and an independent visual judge.
The [shared queue/recovery design](design/2026-09-09-workflow-queue-recovery.md)
keeps all proposed audit/report workflows separate. Current admission has an
explicit CODS repository preference (`Reconcile._priority_order`); general
workflow/run priority and aging in that design are not implemented by this doc.

Every behavior PR should update the relevant operator guide and this source map.
Record separately: implemented commit, observed deployed commit/time, exercised
scenario, unresolved limits and next proposed work. Keep historical observations
explicitly dated. Never infer readiness from an old issue title or a configured
model name alone. Documentation drift should also be a self-review finding.


## Integrated automation and merge behavior

Configured cron/poll originators produce durable Gitea issues with origin markers;
normal route/admission rules then apply. A Postgres session lock serializes each
origin key. An uncertain Gitea write retains a pending checkpoint; a later pass
reconciles the marker before another write. See [AUTOMATIONS.md](AUTOMATIONS.md).
Reports require publication evidence, with no fabricated code commit. Native
`actions` workflows acquire a zero-token lease and run host functions. Stage
results are checkpointed; a started action with an unknown outcome parks for
inspection. Global pause and drain remain admission boundaries.

A merge requires current evidence, green required CI, an up-to-date PR head,
independent approval for that exact head, and no conflicting active path claim.
A base update invalidates earlier head checks. Before review, Fleet verifies a
separate clean checkout matching the live PR head, recomputes derived checks,
and replays available test/build commands through the existing sandboxed tools.
It never relabels tests from a different tree as current evidence. Missing and
unbound evidence both enter that recovery path.

A code-related or ambiguous HOLD still requires a changed head. An explicitly
evidence-only HOLD whose verifier was not passing can receive a new independent
review at the same head after all current gates pass. The old HOLD remains in
the ledger and still blocks merging until a newer independent verdict clears it.
A HOLD written after passing verification cannot repeatedly trigger this path.
Unrepairable evidence gaps park visibly without spending another author attempt;
pauses, drains, crew policy, command permissions and sandbox isolation apply.
Required skipped jobs are classified
from exact-SHA Gitea Actions metadata; absent or unreadable checks fail closed.

Risk-path selection includes successful commit paths from every attempt on the
run, so retrying does not hide an inherited change. Defined risk classes receive
an independent adversarial review. Its `DATA:` output is a reviewer claim; it
is not a mechanical verification that a production query was executed. No new
production access is granted by this stage.

Checklist gates are derived on the host from code and ledger inputs, not from a
pod's evidence list. The PR body is revalidated at merge. A consolidation needs
the latest test run green and no committed test edits. Findings from a HOLD become
the next attempt's context; a permitted human restart buys a bounded iteration.

Budget accounting distinguishes local uncached input weighting from paid input,
output and cache usage. Credit events expose earned/spent resources. Enforcing
credits is opt-in and defaults off; this integration does not establish a pilot.
Pending CODS work retains the repository priority defined in `AGENTS.md`.

Deployment uses the staged supervisor in `deploy/rollout.py`: drain before code
or environment changes, install and migrate, restart, smoke, then mark the last
verified SHA and optionally cut a release. Failed smoke restores the prior
verified release. Operator pauses persist. `.last-good-sha` means last verified,
not proof that the currently running process is that revision.

[Historical branch notes](design/2026-09-10-integration-algorithm-notes.md) retain
originator examples and earlier thresholds; source and the current guides govern.
