# Shared workflow scheduling

Workers, reviewers, retries, and crew children use the existing Fleet ledger
and shared priority policy. No additional queue or GPU ownership is introduced.

Within the existing CODS repository band and then the document-extraction band,
admission orders work by urgency and original run creation time. Urgency comes
from a recorded operator override, otherwise the highest recognized
`priority:critical|high|medium|low` route label, otherwise the workflow's
`priority:` value (default `medium`). The same four levels order the waiting
panel. A critical label remains distinct from high.

For example, an operator-maintained workflow can declare:

```yaml
name: consolidate
priority: low
```

Feature, triage, recap, and consolidation workflows default to low; production
validation and document extraction default to high. Explicit issue labels take
precedence over these defaults. CODS work always retains its repository band.
Document work retains its existing class preference over ordinary code work,
including critical code work; urgency ranks *within* those bands.

Operators can set a run override with:

```sh
fleet --by operator run cornerstone/corner#123 --priority critical
fleet --by operator run --workflow plan-extract --subject sha256:... --priority high
```

The authenticated API accepts the same `priority` field. The override and actor
live on the run, so retries retain them. Crew roles inherit the parent run's
priority; configure the crew workflow rather than passing run-wide overrides.
Pod policies and messages cannot change priority.

Every hour waiting, work gains one priority step, capped at one promotion by
default. Aging never creates critical work and never crosses repository or
document bands. `scheduling.aging_interval_s: 0` disables aging;
`aging_max_steps` accepts 0–2. Age is measured from original run creation, so
retries retain their place. Stored labels and severity are never rewritten.
Equal urgency uses oldest run first, with stable run/attempt tie breakers.

## Capacity for urgent work

```yaml
scheduling:
  priority_repos: [cornerstone/cods]
  aging_interval_s: 3600
  aging_max_steps: 1
  urgent_headroom_jobs: 1
```

With this opt-in setting, ordinary work leaves enough sequence and KV capacity
for one full worker or reviewer, including configured subagent capacity.
The spare capacity is shared across healthy deployments of the same model
group. Fleet can therefore fill one GPU while keeping the spare seat on
another. Unhealthy or explicitly reserved deployments do not count as spare
capacity. The default of zero preserves full background utilization.

Priority repositories and explicitly critical work may use the spare seat.
Workers and independent reviewers both respect it, and their final capacity
check and lease acquisition are serialized within the daemon. A concurrent
critic cannot take the seat between another task's final check and lease.
Withholding is reported as capacity reserved for urgent work.

Extra review headroom covers reviewers waiting for a lease. An active reviewer
already reserves its capacity through its lease, so it does not reserve a
second slot or block other pending reviews through CODS precedence. Expired
or missing review leases still count as waiting work.

This is non-preemptive. Enabling the reserve on a busy fleet takes effect as
existing work finishes; it does not interrupt an author or restart extraction.
Once established, one compatible urgent job can enter on the next scheduling
pass without waiting for an ordinary job to finish. Additional urgent work,
unhealthy models, exhausted budgets, pauses, or incompatible model choices can
still require waiting. The reserve never bypasses eligibility, evidence,
independent review, branch ownership, or paid-model budgets.

## CI reconciliation and workflow budgets

Active CI waits are checked before parked history. `ci.parked_poll_batch`
(default 20) bounds the historical portion of each scan; a durable cursor
rotates through every parked attempt. A periodic tick yields CI reconciliation
to an already-running webhook scan so admission and native work can advance.
This changes polling frequency, never the required CI checks or review gates.

Worker and reviewer pods inherit daemon budgets unless their workflow declares
`pod_budget` with positive `wall_s`, `tokens`, or `stall_s` values. Recorded
attempt-policy overrides take precedence, and the sentinel and harness receive
the same resolved limits. This setting applies to pods; native actions, meetings,
and crew ownership retain their own budget contracts. The plan extraction
workflow explicitly allows three hours for sequential page/crop calls while
retaining the configured token and stall guards. It does not yet checkpoint
individual page calls, so an interrupted extraction can repeat completed calls.

## Pod handoff to review

DSH v3 publishes typed assistant messages in its session log. Fleet reads the
final text from the root session changed by the current invocation, excluding
reasoning, tool calls and delegated-agent messages. Earlier sessions cannot
supply a final report after a restart. Diagnostic terminal output remains in
the separate output tail. Reports are bounded to 16,000 characters and session
records are streamed instead of loading whole transcripts into memory.

The governed PR tool records the published body's hash with its existing git
provenance. Reconciliation preserves that description when the PR head, body
hash, clean-tree binding and current validator all still agree. Otherwise it
renders the final report through the normal PR template. The PR-body gate and
all independent evidence and review requirements continue to apply.

CI deadlines follow the current observed PR head. A base refresh and an accepted
infrastructure rerun receive a fresh bounded wait on the durable CI watch;
repeated polling and daemon restarts do not reset it. Retry-count limits still
apply. Service-account hold comments, including configured author/reviewer/merger
identities and the legacy bug-fix account, cannot authorize a human retry.
