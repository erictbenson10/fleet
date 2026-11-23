# Routine review and explicit deep review

The operator's decision, 2026-09-11: **one local Qwen reviewer for routine PRs;
deep review only when explicitly requested.** This supersedes the proposal
in PR #302 to put the full Ultrareview conductor in the normal `bugfix` and
`feature` review stages. PR #312 brought that wiring onto master while this correction was being
validated; this change restores the routine default.

Routine review uses `prompts/critic.md`, the existing local-first routing,
and the normal review budgets. The operator's follow-up specifies `xhigh` reasoning
for the main reviewer: both routine review stages explicitly select it, and
the generated dsh provider settings and attempt ledger record that level.
This is Qwen3.8's thorough-analysis setting; the earlier medium-effort trials
do not establish its review quality at xhigh. Sampling remains the resident
model's thinking-mode defaults (temperature 1.0, top_p 0.95, top_k 20).
The reviewer traces suspected defects and
checks evidence itself. It does not delegate, enumerate twelve specialist
passes inline, or launch a verifier for each candidate. Native dsh spawn and
fork tools are disabled for the default critic, including its local fallback.
Implementation pods retain their existing delegation capability.

The routine critic receives current requirements, human clarifications, the
operator instruction, verification state and acceptance plan in its brief.
Fleet supplies the exact head, merge base and a linked complete committed
diff, so the reviewer can read the change directly without reconstructing Git
metadata or guessing MCP tool aliases. An unavailable merge base is explicit.
Automated comments, prior attempts and old diagnostics remain in a linked,
ignored history file. The latest record for each evidence kind is shown with
its command and provenance; a later failure supersedes an earlier success.
Author artifact paths may be unavailable in the review mount, so the critic
uses current CI or a targeted check instead of searching old host workspaces.

Read-only `tests.run` copies added and modified branch tests onto base code in
its disposable container checkout, as the author runner already does. Base
copies live under `/var/tmp` in the disposable container disk layer; the small
RAM-backed `/tmp` mount cannot hold Corner's Node dependency installation. Base
and branch must use the identical command to establish red/green evidence.
Command execution failures and pytest collection failures cannot establish
red/green evidence. A collection error before assertions run requires a
runnable behavioral regression test, even if an old plan calls it acceptable.
The critic stops after assessing the change and verifying concrete suspicions;
unavailable checks become explicit report limitations or required evidence
holds. This changes neither the model context window nor production budgets.

The existing risk-specific adversary stage, review independence, verdict
mapping, hold limits, evidence requirements and merge gates still apply.
A risk label or a paid routing decision does not opt a PR into full
Ultrareview. This policy does not enlarge any token allowance or authorize
a paid model for a requested local deep review.

Deep review is an explicitly requested, watched local Qwen experiment until
the full workflow is validated. The operator's request must identify the PR
revision and scope; the run must keep normal admission, resource priority,
leases and token/wall limits. Merely having a subagent-capable harness or an
Ultrareview prompt on disk is not permission to enable it for routine PRs.
There is no new automatic trigger or production deep-review command in this
change. The existing manually constructed watched harness remains available
for an explicit request; its result is not automatic landing evidence.

The watched compact trial on PR #302 at `f13fb00` used only local
`Qwen3.8-27B-FP8`: eight of twelve finders finished before the 30-minute wall
limit; verification and the coverage sweep never ran. It recorded 39 model
calls and 886,860 cumulative tokens, with a largest input of 38,928 and no
compaction. These are recorded usage totals; interrupted requests may have
unreported usage. The trial demonstrated working delegation and accounting,
not adequate review quality or an efficient default.

The shipped-workflow regression check pins the ordinary critic, local-first
routing, no native Agent grant, and no enlarged per-stage token override.
The #302/#312 workflow wiring and acceptance tests are updated to preserve
this default. Reducing model reasoning effort alone
does not satisfy the single-reviewer requirement.
