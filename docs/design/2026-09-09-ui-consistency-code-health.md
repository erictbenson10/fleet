# UI consistency, interaction quality and code health

Date: September 9, 2026. Status: proposed extension, requested by the operator during
the Fleet workflow review. The operator reports deteriorating UI/UX consistency during
continual feature releases: overlapping modals, poor resizing, formatting and
animations. He also asks to explore code bloat and divergence. These symptoms
are user-reported; this documentation change does not claim a new browser
reproduction or a verified code-level root cause.

The operator requested separate workflows. A UI/UX-quality audit examines interaction,
layout, formatting and motion; a weekly code-health audit examines implementation
duplication, divergence and unnecessary complexity. Both are separate from the
[overnight functional UI-journey audit](2026-09-09-overnight-ui-audit.md). They share
the [queue, priority and recovery infrastructure](2026-09-09-workflow-queue-recovery.md)
but retain independent schedules, budgets, verdicts and retry state. Correlate
their findings without assuming every visual defect is caused by duplicated code.

## UI quality is part of acceptance

A journey's acceptance includes functional behavior, interaction/accessibility,
layout, formatting/visual consistency and motion. Required dimensions must all
pass; an average quality score cannot hide a blocked button or inaccessible
dialog. Existing known failures remain visible, with linked issues and ownership,
rather than being silently accepted as the new normal.

Maintain a versioned interaction/design contract describing canonical shared
primitives and tokens, overlay ordering, dismissal/focus rules, responsive
behavior and motion conventions. Use product-approved reference screens and
component examples where available. An approved reference is not simply the
latest screenshot. Pin its version in reports; automated runs cannot replace
references to make a detected regression disappear.

Document deliberate exceptions with a reason and owner. When the intended design
is genuinely unspecified, report a design gap with options/evidence. The visual
judge should not invent a preferred aesthetic and classify it as a product bug.

### Interaction stress matrix

Give the UI/UX-quality workflow its own required interaction journeys. Use a bounded pairwise matrix
for breadth and explicit high-risk sequences for known failure classes; do not
attempt every combination of every UI state each night.

| Area | Scenarios | Acceptance evidence |
|---|---|---|
| Overlays | Drawer → modal → dropdown/tooltip; a second dialog; dismiss in reverse order | Intended stacking, visible actions, correct backdrop, focus trap/return, Escape closes the intended surface, background cannot intercept input |
| Resizing | Resize with panels/modals open; docked/expanded modes; narrow supported desktop; browser zoom; long content | Controls stay reachable, no unintended overlap/clipping or page overflow, minimum widths honored, documented responsive transition |
| Formatting | Empty/loading/error states, long labels, large numbers, tables, report/Markdown content | Typography, spacing, alignment, wrapping, number/date/currency formatting and truncation match the contract |
| Motion | Open/close rapidly, reverse a transition, switch workspaces mid-animation, resize during transition | No stuck invisible backdrop, orphaned overlay, flicker, large layout jump or input blocked after settling |
| Reduced motion | Repeat key transitions with the OS/browser preference enabled | Nonessential motion respects the contract while state/focus and usability remain correct |
| Cross-feature consistency | Same dialog/select/button/toast pattern in campaigns, properties, reports and templates | Shared semantics, spacing, dismissal and keyboard behavior; documented exceptions identified |
| Accessibility | Keyboard-only navigation, focus visibility/order, accessible names and appropriate roles | Primary flows remain usable; relevant automated checks plus observed keyboard behavior |

Use repository-supported viewports and breakpoints. Corner's inspected local
Playwright suite explicitly uses 966×662 for layout regressions; include that
case alongside current supported wide/narrow sizes. Local files under
`client/src/features/shell/` and shared UI components include ongoing changes;
inspect the deployed revision before attributing a recorded failure to them.

Record clips around transitions and interactive resizing, with timestamps and
UI state/action logs. Capture focus target, relevant bounding rectangles and
overflow/hit-test results where useful. Use browser performance instrumentation
for timing/frame claims: a choppy recording alone does not prove an application
animation dropped frames. A static final screenshot cannot establish that a
transition worked.

The independent visual judge compares evidence against pinned contracts and
references. It can request denser frames or a focused reproduction. Insufficient
coverage remains inconclusive. Report functional/interaction/visual/motion
results separately and map each failure to a violated rule and reproduction.

## Code-health and divergence review

Existing work: [Fleet #142](https://git.example.internal/cornerstone/fleet/issues/142)
describes a consolidation loop; [#166](https://git.example.internal/cornerstone/fleet/issues/166)
supersedes that initial design. The unmerged `feat/automation-consolidate` branch
was inspected at `7824e56`. It contains a Python AST/TypeScript token duplicate
detector and a consolidation workflow. It is not in the deployed `985cf15` tree.
Its structural normalization can equate functions with different meanings;
candidate matches require semantic review. Reconcile it with current Fleet and
the automation core before reuse.

The proposed weekly review combines deterministic measurements with bounded
code inspection. Snapshot the repository and comparison commit, exclude generated
and vendored files, and inspect recent changes plus recurring high-risk areas:

- Duplicate or near-duplicate components, hooks, validators, formatting helpers
  and business rules. Compare behavioral differences, defaults, types and callers;
  similar syntax alone is insufficient to recommend unification.
- Parallel UI systems: custom modals alongside shared dialogs, local z-index
  values bypassing layer tokens, one-off spacing/typography, competing resize
  logic, or differing dismissal/motion implementations for the same interaction.
- Confirmed dead code and abandoned compatibility paths. Check dynamic imports,
  route registries, public exports, feature flags and runtime coverage before
  declaring a path unused. Static absence of references is a candidate signal.
- Module/dependency cycles, duplicated state ownership, excessive component
  responsibilities, unsupported cross-layer imports and competing sources of truth.
- Bundle growth and duplicated dependencies, including actual production bundle
  impact where measurable. Added source lines alone do not establish bloat.

Each finding names exact revision/file/symbol locations, callers and runtime
surfaces, intended canonical owner, meaningful behavioral differences, confidence,
risk, and a proposed verification plan. Rank by observed user impact, recurrence,
maintenance risk and expected benefit. A proposed initial cap of five findings
per weekly report limits noise; it is not a requirement to invent five issues.
Deduplicate against existing issues and attach new evidence to recurring findings.

When a UI audit fails, a read-only code investigator can trace the affected
surface to its shared primitives and feature overrides. For example, overlapping
dialogs plus multiple local overlay implementations is a hypothesis worth testing;
only a reproduction and source trace establishes a causal connection. The parent
planner can delegate separate layout/motion/data subtrees and integrate the result.

## Improvement and prevention

Investigation outputs are reports and candidate issues. Repairs use bounded,
reviewed changes with an explicit canonical contract. Avoid a sweeping cleanup
that mixes unrelated feature behavior with component consolidation. Preserve
public interfaces or provide a justified migration for all callers.

Keep valid assertions and the unit-test bar. For behavior changes and regressions,
add tests that exercise the changed behavior and fail without the fix. A pure
consolidation must preserve observable behavior and keep the original checks
passing; additional characterization tests can establish uncovered differences.
The older branch's `tests-green-unmodified` gate is narrower than this proposal:
preserve its existing protection when reusing that workflow, and use an explicitly
defined reviewed path for additive characterization or required import updates.
No path may weaken assertions, remove valid cases or lower coverage to pass.

For UI consolidation, rerun affected journeys across the interaction matrix and
compare before/after recordings on the integrated revision. A local component
looking correct in isolation does not establish compatibility across its callers.
Measure duplicated implementations removed, caller coverage, bundle impact,
consistent use of shared primitives and recurrence of the original defect.
Do not reward lines removed at the expense of clarity, correctness or useful tests.

Prevent recurrence by maintaining a concise inventory of shared primitives,
business-rule owners and design tokens in repository guidance. New feature plans
should identify which existing primitive/contract they use, or explain the
required extension. Add narrow import/token/architecture checks where contracts
are explicit; introduce checks with baseline inventories and reviewed exceptions,
not broad heuristics that fail every existing feature. Visual references and
exceptions change through normal review with before/after evidence.

## Acceptance and reporting

- Test the UI matrix with known overlap, overflow, focus and interrupted-animation
  defects plus corrected controls. Verify the judge finds them without falsely
  rejecting intentional variants. Keep functional pass and visual failure distinct.
- Test duplicate detection with identical, intentionally similar and behaviorally
  divergent examples. Cover dynamic/public callers and generated-file exclusions.
- Test finding deduplication, changed-revision attribution, incomplete-data reports,
  and delivery failure without repeating analysis.
- Pilot one shared-primitive repair or consolidation and measure its effect across
  affected screens. Preserve independent final-head review and all existing gates.
- Daily reports summarize visual/interaction failures with clips; weekly reports
  connect recurring symptoms, code-health findings and completed experiments.
  Track new versus recurring defects, rework, accepted output quality and user
  interventions. Keep historical evidence and rejected hypotheses in the learning
  records so future planners can avoid repeating unsuccessful approaches.

This design expands proactive discovery to UI quality and code structure. It does
not claim a completed codebase audit, turn on overnight workloads, delete code,
change the current design system or replace the existing release checks.
