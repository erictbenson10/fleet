# Bounded application inference

`application-inference` executes in the persistent Fleet daemon. It creates a
normal run and attempt with `harness=application`, obtains a shared model lease,
then invokes one allowlisted `model.structured_completion` tool. It creates no
checkout, pod, shell, code interpreter, MCP connection, or model-selected tools.

The first profile, `corner-study-features-v1`, accepts exactly a system prompt and
source text from Corner, and produces at most eight typed feature/document/page/
quote bindings. Fleet fixes Qwen3.8-27B-FP8, non-thinking mode, JSON schema,
temperature 0 and 2,000 output tokens. Corner still verifies each quotation and
applies its reviewed buyer-scenario policy; Fleet validates structure only.
The submitted schema digest must match the registered profile. Change the
profile version when that wire contract changes.

The second profile, `corner-study-facts-v1`, serves Corner's offering-facts read
(#3679): at most forty typed key/value facts, each with its nullable
suite/rsf/condition/former_use/kind/price/basis fields and a
quote/page/document citation, under its own pinned schema digest (Corner's
`FACTS_V2_RESPONSE_FORMAT`). The caller names the profile; Fleet selects the
fixed response schema, terminal output validation, stored-request re-validation
and retry behaviour per profile, and admits only the matching pinned digest —
cross-profile digest swaps are refused with 400. Both profiles share the same
transport, model, admission, budgets and cancellation path, and the profile
set is closed: a changed Corner schema ships as a new profile version, never a
caller-supplied one.

The third profile, `corner-study-reasoning-v1`, serves Corner's separate
buyer-reasoning stage (corner#3827): a `{hypotheses, reason}` envelope of at
most eight hypotheses, each with an `audience_role`
(owner_user/investor/developer/tenant), a headline (≤120 chars), a rationale
(≤300), up to four assumptions (≤160 each), up to six cites and up to six
business categories, plus a required top-level `reason` (≤160), under its own
pinned schema digest (Corner's `REASONING_RESPONSE_FORMAT`). Fleet validates
that structure only — whether a cite names a fact Corner actually supplied, and
every other buyer policy, is applied by Corner on the returned envelope. It
shares the same transport, admission, budgets, retry and cancellation path as
the other two; cross-profile digest swaps and unregistered versions are
refused with 400.

## Enable and authorize

Set `applications.enabled: true` in the daemon's config and put a separate
`FLEET_APPLICATION_TOKEN` in its environment. Configure Corner with
`STUDY_FLEET_URL=http://10.0.3.40:8300` and the same token in
`STUDY_FLEET_TOKEN`. Keep the token in protected runtime configuration, never a
repository, browser, application payload, or PR job. Missing configuration fails
closed. Corner must not use a direct-Qwen fallback.

All application endpoints require this scoped bearer token, including reads.
It cannot change Fleet policy, pause/resume the scheduler, or submit code runs.
The normal run ledger contains status and timing metadata. Exact inputs,
generated text, results and detailed failures live in private application
tables; they are not included in ordinary run events.

## Request and inspect

`POST /api/application-runs` accepts `profile`, `request_id`, `prompt_version`,
`schema_digest`, optional `caller_ref` (Corner's background job id), and
`messages`. The request id is an idempotency key: re-sending identical input
returns the same run; reusing it for different input returns 409. The caller
cannot choose a repo, model, endpoint, tools, schema, or inference parameters.

`GET /api/application-runs/{run_id}` returns the input and all attempts, their
model deployment, prompt version, timings, token usage, output or failure.
`GET /api/application-runs/{run_id}/events?after=0&wait=10` tails durable queued,
running, delta and terminal events. Advance `after` to the last received event
id; drain pages while `has_more` is true. Reconnecting does not repeat inference.
Each event names its attempt, so explicit retries remain distinguishable.

`POST /api/application-runs/{run_id}/retry` with `{"after_attempt":"…"}` creates
a linked attempt after failure/interruption, within both application and global
attempt limits. Repeating this retry returns the already-created attempt.
Successful work cannot be retried this way; changed source text is a new input.
`POST /api/application-runs/{run_id}/cancel` closes queued/running work. The
operator can withdraw the tool through the normal per-attempt policy; the
worker checks that policy while the stream is active.

## Capacity and recovery

Admission shares CODS priority (including pending reviews), pauses, draining,
probe health, daily budgets, node capacity, KV pools, sequence limits and the
same serialized lease acquisition as code workers. A short wake-up pass avoids
waiting behind a long forge scan, but uses the same scheduler gates. It never
evicts a running task or reserves a GPU exclusively.

Each request reserves its UTF-8 input byte bound plus 8,192 tokens for the
template/schema/completion. There are no subagents and no purchased extra code
seats. Application work stays within the global per-attempt wall/token limits;
code-worker credit extensions are inapplicable. Existing node and sequence
accounting remains conservative for application attempts. Reported usage feeds
the same daily token ledger. Broken/lost streams are charged a disclosed upper
bound rather than zero.

Default queue and execution deadlines are each 120 seconds. A lost lease or
daemon shutdown records an interruption instead of silently starting another
model call. A generation token fences stale stream writes. Queued requests
survive daemon restart; interrupted calls require a linked retry. Final output
requires a matching served model, normal completion and the complete strict
schema. Partial text remains an observable trace and is never a successful
result. Deployment uses the normal Fleet CI, drain, migration and smoke path.
