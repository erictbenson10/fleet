# Fleet backlog integration

Integration started from `e9c3d42` on 2026-09-10. The combined backlog landed in
[#295](https://git.example.internal/cornerstone/fleet/pulls/295) and was deployed
as `b2a09ba` on 2026-09-11. Verification and remaining limitations follow below.

## Superseded implementations

PR #154 addressed a fleet that could only produce advisory reviews by permitting
low-risk advisory merges. Current Fleet has independent local review, restricted
reviewer tools, paid escalation and approvals bound to the exact PR head. This
integration preserves those requirements. #154's branch is reconciled as
superseded; its advisory-merging policy is not enabled. This meets the original
autonomy goal through actual independent approval and respects `AGENTS.md`'s
standing instruction not to bypass review requirements.

PR #266 explicitly says it is superseded by the config-driven GPU controls in
#157. It must not replace the deployed implementation.

PR #271 is already represented by #253's fail-closed provenance and explicit
unbound-evidence diagnostics. PR #146 is already represented by #273's base
worktree ownership handover, including failure-before-command behavior.

## Scope

The integration starts from `e9c3d42` and incorporates `fba16f5` (#294), including
its mandatory database tests and installed-package smoke. The following source
PRs are reconciled into the combined implementation. Older policy variants are
superseded as explained above; source branch ancestry is not a claim that every
old line was retained.

| PR | Change | Disposition |
| --- | --- | --- |
| [#139](https://git.example.internal/cornerstone/fleet/pulls/139) | fix: CI never validates workflows/*.yaml — a malformed one merges green and stops fleetd at the next restart | Integrated with current contracts |
| [#144](https://git.example.internal/cornerstone/fleet/pulls/144) | fix: no_overlap is fail-open when an attempt recorded no commit paths | Integrated with current contracts |
| [#145](https://git.example.internal/cornerstone/fleet/pulls/145) | fix: "waiting on you" counts history: 50 of it is a SQL LIMIT, 98 parked attempts are superseded, and nothing ever leaves the flag | Integrated with current contracts |
| [#146](https://git.example.internal/cornerstone/fleet/pulls/146) | fix: tests.run against=base is unusable on nodes where host git runs as root but run_cmd runs as the pod uid | Superseded; see above |
| [#147](https://git.example.internal/cornerstone/fleet/pulls/147) | fix: the waiting panel throws away the issue's priority:* label and paints every row the same alert-red | Integrated with current contracts |
| [#148](https://git.example.internal/cornerstone/fleet/pulls/148) | fix(reconcile): a parked run's open PR no longer starts a second run | Integrated with current contracts |
| [#149](https://git.example.internal/cornerstone/fleet/pulls/149) | fix: Every deploy to the container should cut a release, and fleet should say "update available" | Integrated with current contracts |
| [#154](https://git.example.internal/cornerstone/fleet/pulls/154) | feat(merge): land low-risk work on an advisory review | Superseded; see above |
| [#167](https://git.example.internal/cornerstone/fleet/pulls/167) | feat(originators): ci-failure — failed master CI runs become prioritised bugs (#160) | Integrated with current contracts |
| [#168](https://git.example.internal/cornerstone/fleet/pulls/168) | fix(daemon): bound memory and stop the drain spin (#152) | Integrated with current contracts |
| [#169](https://git.example.internal/cornerstone/fleet/pulls/169) | feat(originators): logsweep — prod log sweep files correlated, prioritised bugs (#161) | Integrated with current contracts |
| [#170](https://git.example.internal/cornerstone/fleet/pulls/170) | feat(automations): triage — unlabelled and standup issues get kind/priority/area and enter the fleet (#165) | Integrated with current contracts |
| [#171](https://git.example.internal/cornerstone/fleet/pulls/171) | feat(automations): release — nightly prod validation with automatic rollback (#164) | Integrated with current contracts |
| [#172](https://git.example.internal/cornerstone/fleet/pulls/172) | feat(automations): uitest — nightly UI suite driven by a pod in the real app (#163) | Integrated with current contracts |
| [#173](https://git.example.internal/cornerstone/fleet/pulls/173) | feat: REJECT outcome with escalation; @fleet mention trigger (#159) | Integrated with current contracts |
| [#174](https://git.example.internal/cornerstone/fleet/pulls/174) | feat(automations): originators, cron/poll triggers, report-shaped workflows (#158) | Integrated with current contracts |
| [#175](https://git.example.internal/cornerstone/fleet/pulls/175) | feat(automations): consolidate — weekly duplicate-code detector and a code-removing pod (#166) | Integrated with current contracts |
| [#185](https://git.example.internal/cornerstone/fleet/pulls/185) | fix: 4 reconcile/queue tests fail on master in the pod environment (KeyError 'bugfix' in loop.workflows) | Integrated with current contracts |
| [#186](https://git.example.internal/cornerstone/fleet/pulls/186) | fix: orphan workspaces are never swept: 102 trees / 39 GB from the OOM window tripped disk_max; keep_workspaces: 40 exceeds the disk gate by design | Integrated with current contracts |
| [#202](https://git.example.internal/cornerstone/fleet/pulls/202) | feat(review): adversarial re-review stage for the defined risk class | Integrated with current contracts |
| [#203](https://git.example.internal/cornerstone/fleet/pulls/203) | feat(review): claude-code critic harness, the review output contract, and head-pinned holds | Integrated with current contracts |
| [#204](https://git.example.internal/cornerstone/fleet/pulls/204) | feat(harness): pre-open checklist in fix.md/feature.md + the gates that back it | Integrated with current contracts |
| [#205](https://git.example.internal/cornerstone/fleet/pulls/205) | feat: hold-as-spec — the critic's findings are the fix pod's spec, and a human can restart a park (#198) | Integrated with current contracts |
| [#206](https://git.example.internal/cornerstone/fleet/pulls/206) | feat(merge): require an up-to-date head, watch the master push run, hold merges while the base is red | Integrated with current contracts |
| [#260](https://git.example.internal/cornerstone/fleet/pulls/260) | fix: budget: ic daily token gate stalled the whole fleet for hours; counts uncached prompt tokens (cache=0) and nobody was told | Integrated with current contracts |
| [#262](https://git.example.internal/cornerstone/fleet/pulls/262) | fix: fleet graph: terminal graph view over attempts, claims, PRs (spec §12c) | Integrated with current contracts |
| [#264](https://git.example.internal/cornerstone/fleet/pulls/264) | fix: credits: one currency tying merit signals to resource budgets (spec §13b) | Integrated with current contracts |
| [#266](https://git.example.internal/cornerstone/fleet/pulls/266) | SUPERSEDED — do not merge: fleet gpu up/down N (landed on master via #157, config-driven) | Superseded; see above |
| [#271](https://git.example.internal/cornerstone/fleet/pulls/271) | fix: evidence provenance is blank on every record (git 'dubious ownership' swallowed, clean=true) — merge gate withholds everything; no fleet merge since 09-05 | Superseded; see above |
| [#272](https://git.example.internal/cornerstone/fleet/pulls/272) | fix: Route the critic's tests.run through the author's pod, so `sandbox.require` can cover it | Integrated with current contracts |
| [#276](https://git.example.internal/cornerstone/fleet/pulls/276) | fix: ci_wait never advances: a skipped PR job (fleet CI / deploy) stays 'pending' in Gitea's combined status, so no fleet-authored PR reaches the critic | Integrated with current contracts |
| [#277](https://git.example.internal/cornerstone/fleet/pulls/277) | fix: Pod cannot call task.plan: dispatcher gates git.commit on it but the dsh tool sync drops it from the exposed tool list | Integrated with current contracts |
| [#279](https://git.example.internal/cornerstone/fleet/pulls/279) | fix: reconcile tick aborts on one attempt's LeaseConflict, so the whole control plane half-dies (6h today); restart re-adopted a consumed attempt | Integrated with current contracts |
| [#293](https://git.example.internal/cornerstone/fleet/pulls/293) | fix: fleet demo --seed: contested claim shown in the pods pane | Integrated with current contracts |

Also integrated: recap implementation (`feat/automation-recap`), the original
automation specification, OpenWebUI Fleet Chat, and the per-pod CLI/TUI branch.
OpenWebUI needs a separate function installation; deploying Fleet does not
install that interface.

## Integration corrections

- Native release actions use leases and durable checkpoints, respect pauses,
  and park uncertain side effects. The awaited UI-audit handoff remains missing.
- Origin filing serializes deduplication and recovers lost create responses by
  marker, preventing a second issue from an ambiguous API write.
- Browser sessions coexist with the existing one-shot screenshot path. Workflow
  environment grants remain explicit; forbidden credentials remain excluded.
- Crew task PRs are parallel deliverables and are not superseded as competing retries.
- Independent approvals bind to the current head. Base updates require new CI
  and review. Unchanged evidence can be rebound only when tree/base inputs match.
- Generated context stays out of product commits and preserves tracked source context.
- Derived checklist gates are host-verified; edited PR descriptions are checked
  again at merge. Consolidation requires the latest test run green.
- Risk-path and overlap checks retain successful commit paths across retries.
- Deployment uses one drain/smoke/rollback supervisor and preserves operator pauses.

## Remaining proposals and configuration

All twelve workflow definitions are catalogued in [SYSTEMS.md](SYSTEMS.md).
Installing a workflow is separate from enabling its schedule, supplying test
accounts and endpoints, or piloting it on production. Credit enforcement remains
opt-in. The broader learning/recursive-planner and independent recorded visual
audit designs remain proposals. Adversarial review's production-data statement
is an output contract, not mechanically checked proof of a production query.

## Verification and deployment

The integration PR records the final test result, required CI on its exact head,
merge SHA and separate deployment check. The workflow's deploy job drains and
smokes the service; a source merge alone does not establish deployment. Inspect
[master's Actions runs](https://git.example.internal/cornerstone/fleet/actions)
and [verified releases](https://git.example.internal/cornerstone/fleet/releases).
Prior to integration, CT 100 was observed at `fba16f5` with `fleetd` active,
seven installed workflows and no configured automation schedules.

PR CI [3535](https://git.example.internal/cornerstone/fleet/actions/runs/3535)
passed on the final source head `4f9b2bd`. Master CI and deployment
[3536](https://git.example.internal/cornerstone/fleet/actions/runs/3536) passed on
`b2a09ba`: 2,283 tests passed, 11 explicit platform/dependency skips, 88% coverage,
Ruff and installed-wheel smoke. The local full suite passed 2,286 tests with
7 skips; the final deployment regression suite passed 23 tests.

Deployment completed at 07:12 UTC after the configured drain window. Four
unfinished attempts reached that deadline and were left for the normal recovery
path; subsequent status showed ten running attempts. Independent checks found
`fleetd` active, live HEAD and `.last-good-sha` both `b2a09ba`, the browser driver
installed, twelve valid workflows, and no configured automation schedules.
The supervisor passed status and MCP smoke and created
[`fleet-v1`](https://git.example.internal/cornerstone/fleet/releases/tag/fleet-v1).

Extended observation also found the pre-existing stale-heartbeat condition:
long reconcile passes can make CLI health report down while work progresses.
This is tracked with before/after evidence in
[#296](https://git.example.internal/cornerstone/fleet/issues/296), not treated as
a healthy scheduler result. The MCP probe's successful tool listing also hid
a background SSE client incompatibility; its follow-up uses the SDK's own HTTP
client and a real-transport regression that rejects logged transport exceptions.

Required validation: full pytest with disposable Postgres, Ruff, diff whitespace
checks, and `scripts/check-package.sh` outside the source tree. Browser tests run
when the browser extra and Chromium are installed. Existing platform-specific
skips must remain explicit; no test/coverage gate is lowered for this integration.

## Repository cleanup

Fleet's historical source branches are retained until their work is represented
on master. Clean obsolete worktrees can then be removed without losing their
branch references. The canonical Corner checkout and the dirty resume-home
worktree contain unrelated ongoing work and must be preserved. The current
system ownership boundaries are documented in [SYSTEMS.md](SYSTEMS.md).

After #295 merged, all 34 original source PRs were reconciled (30 integrated,
4 superseded), 48 verified resolved issues were closed with explanations,
25 clean obsolete/completed worktrees were removed, and 56 fully merged local
branches were deleted. Remote source histories were retained. The dirty Corner
checkout, resume-home worktree and a separate active integration follow-up were
preserved. These counts describe that cleanup, before later follow-up work.
