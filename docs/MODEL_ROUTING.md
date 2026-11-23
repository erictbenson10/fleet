# Local review, premium limits and advice

Routine review defaults to the local model in a separate reviewer context with
the independent critic prompt. Missing local capacity does not authorize a paid
call. Existing human-only routes and supervised landing policies still apply.

Premium routing requires a risk listed in `review_routing.paid_risks`, explicitly
enabled `paid_on_advisory`, or an authenticated operator request to
`POST /api/runs/<run>/review-escalation` with a bounded JSON `reason`. The request
binds to the current PR head. Green CI, required evidence, the configured CLI
and its read-only controls are checked before reserving credits or starting a
provider call. Missing readiness parks with an actionable reason.

Default paid allowances are 100,000 tokens per call, 300,000 per crew/run and
600,000 per day. Reservations are atomic across retries and child runs. The
ledger records the model, adapter, escalation reason and input/output/cache
usage. Unknown usage conservatively consumes the reservation. These are token
allowances, not observed provider currency. Live metering and wall limits stop
runaway reviews; cancellation stops the paid subprocess.

Reviewers record `review.verdict` against their current revision and
controller-issued session. Conflicting decisions, error outcomes and stale
approvals cannot authorize landing. Holds stop at the workflow's `max_holds`.
Advisory results never silently approve a change. The final merge checks
pause/cancel policy again and passes the approved head to Gitea.

Claude reviewers have native Read/Glob/Grep and Fleet's scoped tool server.
They have no native shell or write tools. Host-side arbitrary test commands are
excluded; they inspect CI logs and recorded evidence. Local dsh reviewers use
an immutable Docker source mount and run tests in disposable copies. See
[crew isolation](crews.md#local-reviewer-and-advisor-isolation).

Workers can use `advice.request` with a precise question and bounded context.
A local, read-only advisor receives a pinned clean revision, up to 32,000 tokens
and 180 seconds, with at most three distinct requests per requesting run. Queue
waits expire after 600 seconds, excluding deliberate pauses. Configure these
limits under `advice`; no premium fallback is implicit.

`advice.get` returns the durable answer; crew messaging also notifies the
requesting task. Identical requests on the same revision reuse the existing
request across retries. Changed revisions mark answers stale. Pause/resume
preserves request identity and cumulative usage. Advisors cannot recursively
summon advisors, edit source, open PRs or replace independent review. Workers
can continue independent work while waiting.

Use `GET /api/crews/<run>` for task state, dependency handoffs and shared paid
usage. [dsh diagnostics](DSH_DIAGNOSTICS.md) checks configuration without a model
call and documents optional native session logs. Readiness alone does not prove
that dsh improves completion or costs; a controlled comparison is still needed.
