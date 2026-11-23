# Extraction recovery

An authenticated consumer can POST `/api/runs/{id}/recover` with
`{"attempt":"<observed attempt id>","uri":"<fresh signed document URL>"}`.
The endpoint is limited to `plan-extract` document runs and three total Fleet
attempts. It accepts parked extractions or a completed extraction whose
`facts.json` is missing on its owning node. It refuses an existing delivery,
an active or superseded attempt, a paused/draining daemon, and exhausted runs.
It does not waive validation or admit a worker outside the usual queue/budget
and lease controls.

Requests are serialized on the run. A stale or repeated request receives 409
without opening another attempt. The document identity and run ID stay the
same; only the transport URI is refreshed. The previous attempt and its gate
events remain readable. A `requeue` event with `source=automatic` records the
reason, and a new undelivered artifact event invalidates any previous delivery
before the retry starts. A consumer that loses the POST response discovers the
new attempt on its next GET, instead of creating a second run.

Corner's ten-minute collector uses this endpoint for up to five recoveries per
pass. Exhaustion requires operator review of the saved reasons; manual
`/requeue` remains an explicit decision to exceed the automatic limit. Missing
files can be regenerated, but this endpoint does not change workspace retention.

Regression coverage: `tests/test_extract_recovery.py` exercises the real API,
Postgres ledger, duplicate requests, pauses, attempt ceiling, artifact presence,
and validation/delivery after recovery.
