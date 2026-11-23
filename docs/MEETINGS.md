# Meeting workflow

`workflows/meeting.yaml` is Fleet's native service workflow. Secretary discovers
recordings and submits their Nextcloud file paths; Fleet owns transcription,
minutes, file publication, Gitea follow-ups and ntfy delivery. The primary model
resolves from `models.ic`; `meetings.fallback_models` supplies optional local
fallback aliases. No recording enters a code-editing pod.

Each job is keyed by SHA-256(room token + NUL + canonical secretary file path).
Chat delivery, folder scanning and replay of a lost enqueue response converge on
one job. Source files must remain available until transcription is checkpointed.

Path equality is not content equality, so submission identity is only the first
layer. Before transcription, the worker hashes the fetched bytes (SHA-256) and
atomically claims `(room token, content hash)` in `fleet.meeting_content`. A
second path with identical bytes in the same room — renamed, re-uploaded or
delivered again — resolves to the claim's owner instead of reprocessing: the
job is checkpointed as terminal `duplicate` with `canonical_meeting_id`
pointing at the owner, and never re-runs transcription, minutes, chat
notification or Gitea follow-ups. The claim outlives the owner's status, so a
duplicate submitted while the owner is in-flight, parked, or done stays a link;
operators retry the canonical job and the duplicate keeps pointing at its
result. The claim records the digest of the bytes fetched at transcription and
is not re-validated: if the owner's source file is overwritten with different
bytes while the owner is still retrying, a resubmission of the *old* bytes
dedupes against that owner instead of processing independently — known
limitation, deliberately accepted (re-validation at claim time would change
dedup semantics). The claim is scoped per room: identical bytes in a different room
process separately, so private-room results are never shared across rooms.
A duplicate is terminal — it has no retry and no side effects of its own — but
keeps its own source path in the ledger for audit, and the public status
exposes `content_sha256` and `canonical_meeting_id`. The adapter's outbox
contract is unchanged, so no adapter change is required.

The adapter persists `/var/lib/talk-bot/fleet-outbox.json` before advancing its
chat cursor or recording-scan state. It retries submission on every poll and
removes a job only after Fleet acknowledges its exact ID. Corrupt or unwritable
outboxes do not discard recordings.

Fleet stores requests, outputs, stage, failure count and retry time in
`fleet.meetings`, alongside events in `fleet.events`. A dedicated asynchronous
worker holds a Postgres session advisory lock, allowing one meeting stage at a
time across daemon instances without blocking code-workflow reconciliation.
A process death releases that lock; the next worker repeats the unfinished
stage. Completed transcription and model outputs are reused. Pausing or draining
Fleet prevents new stages from starting.

The ordered stages are transcription, saving/sharing the transcript, minutes,
saving/sharing minutes, chat notification, Gitea follow-ups, and ntfy. Sharing the
transcript precedes model inference so it remains usable during a model outage.
Follow-up synchronization follows minutes publication: a Gitea failure cannot
withhold completed minutes. Model responses must finish normally, be nonempty,
and include all four required minutes sections; truncated output is retried.

Failures back off exponentially from 30 seconds to one hour. After 12 consecutive
failures at one stage, the job parks with its artifacts retained. Operators use:

```sh
fleet meetings
fleet meetings --retry <job-id>
```

Both commands support the normal `--pg` and `--url` backends. HTTP uses
`FLEET_MEETINGS_TOKEN` or the admin token. `/api/meetings` accepts POST submissions
and GET status; `/api/meetings/{id}/retry` retries waiting/parked jobs. These reads
also require authentication and omit transcript/minutes bodies. The dedicated
meetings token cannot mutate code workflows.

File PUTs use stable paths. Shares are checked before creation. For chat,
[Talk's referenceId](https://nextcloud-talk.readthedocs.io/en/latest/chat/) is a
lookup key, not a promise of server-side deduplication: retries page back through
history to find a successful but unacknowledged send. Gitea extraction and match
decisions are checkpointed before writing; deterministic markers in issues and
comments reconcile ambiguous responses, including issues closed before retry.
External systems do not provide a cross-system transaction. ntfy is at-least-once
and may repeat a notification after a lost response; deleting chat messages or
issue markers can also defeat replay reconciliation.

## Rollout

1. Install the Fleet release with the additive schema migration. The workflow
   ships disabled; existing code workflows continue normally.
2. Install root-only `/etc/fleet/meetings.env` with `FLEET_MEETINGS_TOKEN`,
   `MEETINGS_NC_PASS`, `MEETINGS_LLM_KEY`, and (when follow-ups are enabled)
   `MEETINGS_GITEA_TOKEN`. `fleetd.service` loads this optional environment file.
3. Configure `meetings.enabled: true`, Nextcloud/STT/LiteLLM endpoints, optional
   local fallbacks and `ntfy_url`. Set `followups_repo: cornerstone/corner` to
   preserve Secretary's issue synchronization, using its existing Gitea token.
   Leave this empty to disable follow-ups. Credentials never belong in YAML.
4. Restart Fleet through its normal drain, verify `/healthz`, then enable the
   Secretary adapter with `FLEET_URL=http://10.0.3.40:8300` and the same dedicated
   `FLEET_MEETINGS_TOKEN` in `/etc/talk-bot.env`. Restart `talk-bot` after installing
   the adapter. Keep its existing state file; do not replay historical recordings.
5. Submit a small recording in Pipeline Test, verify `fleet meetings` reaches
   `done`, verify both files and the chat message, then submit the same path again
   and verify the job ID and published outputs are unchanged.

To recover an existing transcript explicitly, submit `source_kind: transcript`
with its DAV path, room token/name and source filename. It creates a new artifact
set with a stable job suffix, avoiding overwriting old minutes. Do not submit
previously processed recordings during routine rollout.

Rollback: stop submitting new jobs (unset Secretary's `FLEET_URL` only if you
intend to restore its legacy pipeline); disable `meetings.enabled` and restart
Fleet. Retain both outbox and ledger. They resume when the integration is enabled
again. Never truncate the production ledger for verification; tests use a
throwaway Postgres instance.
