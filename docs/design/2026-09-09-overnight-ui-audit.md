# Overnight UI audit with recordings and independent judgment

Date: September 9, 2026. Status: proposed workflow following the operator's request.
This adds a proactive bug-discovery workflow to the
[learning and recursive planning design](2026-09-09-learning-recursive-planners.md).
The [UI consistency and code-health extension](2026-09-09-ui-consistency-code-health.md)
defines a separate UI/UX-quality workflow for modal, resize, formatting, motion
and design-system checks, plus a separate code audit that can explain recurring
UI divergence. The [queue contract](2026-09-09-workflow-queue-recovery.md) keeps
these independently scheduled, prioritized and retried.
No test account was used and no overnight job was activated during this design.

The operator additionally requires a literal inventory/checklist of working UI flows and
restoration of the starting state, including create campaign → generate report →
verify → delete the test-created resources. The delegated checklist is maintained
in [UI test checklist](../ui-test-checklist.md). Cleanup is an acceptance condition,
not an optional best-effort step.

## Existing work and missing pieces

[Fleet #163](https://git.example.internal/cornerstone/fleet/issues/163) has an
unmerged implementation on `feat/automation-uitest`, head `6a8bd27` at inspection.
It depends on the unmerged automation core (#158), defines fifteen UI scenarios,
provides browser interaction/screenshot tools, and declares `UITEST_USERNAME`
and `UITEST_PASSWORD` as scoped credential inputs. Its workflow is a report
producer with no independent review stage. It captures screenshots, not continuous
video, and its prompt skips missing screens. It is not present in deployed `985cf15`.

Corner's inspected local `client/playwright.config.ts` uses failure screenshots
and retained failure traces, with no video setting. `client/e2e/smoke.spec.ts`
has an existing `E2E_USER`/`E2E_PASSWORD` login path. Those code paths do not prove
that a dedicated account currently exists or that its credentials are provisioned.
Inspect the current deployed app and suite before reusing old selectors/scenarios.

Reuse the browser and scheduler work after reconciling it with current Fleet.
The new workflow requires continuous recordings, artifact preservation and a
separate judge. It also requires stricter handling of required missing screens.

## Workflow contract

Proposed scheduled workflow: `ui-journey-audit`. Proposed first target: staging,
at 02:00 America/Los_Angeles, ahead of the morning report. The operator must select the
environment and delivery destination before activation; this time is a proposed
default. Use the common durable scheduler/outbox, not a detached cron script.

The sequence is preflight → browser driver → evidence finalization → independent
judge → issue reconciliation → saved report and notification. All stages have
durable identity, bounded retries and restart recovery. A failed delivery does
not rerun the browser; a failed judge can reuse valid recordings of the same run.

### Preflight and test account

- Verify target health, deployed frontend/backend revisions, scenario version,
  account identity/role, required seed data, browser/video support, writable
  artifact storage, and the judge's visual-input capability. Missing prerequisites
  produce an explicit blocked run. Missing credentials cannot skip the suite to
  a successful result.
- Use a dedicated, least-privilege test account and isolated test-owned data.
  Lease the account/dataset so concurrent suites cannot edit the same fixtures.
  Define setup and cleanup, use run-specific IDs for writes, and recover cleanup
  after a crash without removing pre-existing records.
- Configure allowed hosts and actions for the chosen environment. In production,
  use only explicitly allowed test-account operations. Email, campaign sends,
  billing and changes to real users' records need a test sink or must be excluded
  by the selected suite contract before dispatch. A driver cannot decide to
  broaden this boundary to make a scenario pass.
- Inject credentials through the existing scoped secret mechanism. Never put
  passwords, session cookies or tokens into prompts, logs, issue bodies or public
  artifacts. Mask credential entry in recordings while retaining observable
  pre-login and post-login evidence; keep traces/network data access-controlled.

### Standard journeys and bounded exploration

Version each journey with a stable ID, preconditions, numbered steps, expected
outcomes, measurable checkpoints, timeout, viewport and allowed side effects.
Start with these candidate journeys, updating them against current requirements:

| Journey | Required evidence |
|---|---|
| Login, app load, sign-out | Correct test identity; no redirect loop; session ends |
| Map and property search | Map paints; expected fixture result selected; drawer shows matching data |
| Property drawer and panel navigation | Open/close, Escape/back behavior, no blocked controls or clipping at supported viewport sizes |
| Campaign lifecycle | Create a test-owned campaign, configure criteria, retrieve/rank expected fixture results, edit/reopen, and delete only that campaign |
| Report generation and preview | Generate a report for the test-owned campaign, wait for completion, verify expected sections and supported export, then remove test-created reports/artifacts and campaign |
| Template preview | Existing fixture template opens as expected; any created/edited template is removed/restored through a verified cleanup path |
| Saved test-owned state | Save/reload/delete persists and cleans up the expected fixture |
| Grounded chat | A bounded question receives a completed answer with citations; content checked against known fixture facts where possible |
| Error and empty states | Expected feedback and recovery when fixtures deliberately exercise those states |

Use actual supported product contracts rather than assuming each old scenario is
still valid. Assert business/data correctness against fixtures or scoped read-only
checks; a plausible-looking screen is insufficient evidence that a ranking or
owner answer is correct. Keep existing unit and deterministic E2E gates.

After required journeys, allow a separately budgeted exploratory pass over nearby
interactions to find UI bugs, code-behavior mismatches and gaps. Record its paths
and label its findings separately. Exploration cannot replace an unexecuted
required journey. A missing feature suggestion is a candidate gap, not automatically
a bug unless it violates an established requirement.

Basic interaction correctness remains part of a functional journey: a form whose
primary action cannot be reached behind another modal fails. The broader layout,
formatting, motion and cross-feature consistency matrix belongs to the separate
UI/UX-quality workflow. Its results do not silently change this run's identity
or retry state. A recap shows both verdicts; green functional flows cannot hide a
failed quality audit. Compatible artifacts may be shared by immutable reference.

### State restoration

Before mutation, save a scoped starting-state snapshot of the dedicated account:
resource IDs/versions, preferences and other state the selected scenarios can
change. Lease the account across both UI workflows. Record every created resource
and intended compensating action in a durable run journal as soon as its ID is
known. Use stable operation keys to reconcile a crash between creation and journal
acknowledgment. Names alone are not sufficient authority to delete a resource.

Run cleanup on success, failure, timeout and recovery. Complete or safely cancel
asynchronous generation before deleting its parent; otherwise a late job can
recreate artifacts after cleanup. Remove only run-owned resources in dependency
order, restore changed preferences to their exact starting values, and verify
that pre-existing records remain unchanged. Clear test downloads and local browser
state under the same ownership boundary. Preserve audit evidence under its own
retention policy rather than deleting the recording with the tested report.

Use the product's supported delete/reset APIs or isolated fixture restoration,
not ad hoc database deletion. Inspect cascades and soft-delete behavior: a report
row, stored PDF, queued generation, activity record and campaign may have different
lifecycles. Missing compensation or irreversible user-visible effects block that
scenario until a verified test sink/reset path exists. Keep a failed-cleanup
account quarantined from further suites and queue a bounded cleanup-only recovery
using the resource journal; report exactly what remains.

The final result contains both journey verdicts and restoration status, with a
scoped before/after diff. All-pass requires all required journeys passed and
restoration verified. Audit-only history and intentional fixture exceptions must
be documented before the run; the worker cannot waive new residual state afterward.

### Video and artifact capture

Record every required journey, including successful ones, from its visible
precondition through each required checkpoint and final state. Save browser
video plus a timestamped action log, checkpoint screenshots, assertions, console
errors and sanitized network failures. The recorder must cover the browser path
actually used by the agent, including popup/navigation behavior required by a flow.
Choose Playwright context video or a compatible recorder after validating the
existing CDP/pod browser setup; the current screenshot tool does not imply this.

An artifact manifest binds each file to run/scenario/attempt IDs, deployed app
revisions, suite version, browser/viewport, timing, byte hash and durable URI.
Finalize videos on normal close; preserve partial recordings on timeout, crash
or cancellation. Validate that recordings decode, have useful duration and cover
required checkpoints. Black/empty/truncated captures are insufficient evidence.
If deployment changes during a journey, label it inconclusive and rerun against
a stable revision instead of attributing it to one commit.

Retain the recording and relevant clips long enough to reproduce/repair findings,
with configurable storage quotas and retention. Open confirmed defects pin their
evidence until the retention policy permits release. When storage is unavailable,
block artifact acceptance rather than silently dropping video. Reports link to
authenticated artifacts; short notifications do not contain private recordings.

### Independent judge and all-pass semantics

Give the judge the versioned journey contract and raw evidence, not just the
driver's conclusion. Use a separate context and judge prompt with a model that
can inspect video or timestamped frame sequences. A text-only model is not a
visual judge. For frame-based review, sample checkpoints and interactions, allow
the judge to request denser frames/clips, and return inconclusive if sampling
cannot establish behavior. Evaluate judge quality on labelled broken/correct
recordings before relying on it.

The judge records one structured result per required journey:

- `pass`: every required checkpoint is supported by cited frames/timestamps and
  relevant assertions. No conflicting failed assertion or missing step remains.
- `fail`: observed behavior violates an expected outcome; cite the exact step,
  expected/actual behavior, severity rationale and artifact timestamps.
- `blocked`: account, data, dependency or environment prevented execution.
- `inconclusive`: missing/corrupt evidence, conflicting observations, a changing
  deployment or insufficient visual coverage prevents a defensible verdict.

The controller computes overall success only when **every required journey
passes** and artifacts/cleanup satisfy the contract. Missing verdicts, missing
required screens, skipped steps, judge failures and unexecuted journeys prevent
an all-pass result. Optional or inapplicable journeys must be declared before
execution and remain visible; the driver/judge cannot waive them retroactively.
Separate report completion from product-test success: a complete failure report
is a successful reporting job, not a green UI suite.

### Findings, follow-up and morning report

For a confirmed bug, file or update a Gitea issue with the environment/revisions,
scenario and step, expected vs actual behavior, reproduction instructions,
screenshots, recording link/time range, deterministic assertions and judge
verdict. Deduplicate by repository, scenario, violated expectation and normalized
symptom; include the new run evidence when a known issue recurs. Login failure
should produce one root finding with dependent journeys marked blocked, not
fifteen duplicate defects.

Classify defects, infrastructure failures, stale suite contracts and product-gap
suggestions separately. Reuse the repository's labels/routing conventions.
Only confirmed findings enter authorized repair workflows; a judge's UI verdict
cannot itself approve a repair or merge. After repair, rerun the affected journey
and retain before/after evidence. Code-level bug hunters can later share this
finding and report contract with scoped static analysis or log sweeps.

Save a report showing passed/failed/blocked/inconclusive/optional counts, all
required journey results, new and recurring issues, recordings, cleanup state,
resource use and changes from the previous comparable night. Deliver through
the selected channel using the shared outbox. Repeated problems and verified
repairs feed the aggregate learning records and weekly self-review.

## Required validation before activation

Test schedule deduplication and restart recovery, credential masking, account
isolation, allowed-action enforcement, setup/cleanup recovery, usable videos on
success/failure/timeout, artifact retention, judge replay, and issue deduplication.
Regression fixtures must prove that missing journeys, a failed assertion,
unsupported judge input, fabricated pass claims, missing screens, or truncated
recordings cannot produce overall pass. Test blocked dependencies and optional
scenarios separately. A deliberate known visual defect must be detected by the
judge and linked to the correct recording before/after its fix.

Run one supervised end-to-end pilot using the selected test account/environment,
verify the stored recordings and received report, and then enable the nightly
schedule. The old unmerged branch's screenshot-only behavior is a starting point,
not evidence that the requested recording/judge workflow is already working.
