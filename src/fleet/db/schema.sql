-- fleet schema (implementation spec §2.2) — authoritative, idempotent.

CREATE SCHEMA IF NOT EXISTS fleet;

CREATE TABLE IF NOT EXISTS fleet.models (
  name          text PRIMARY KEY,           -- one row PER DEPLOYMENT, e.g. Qwen3.8-27B-FP8@a
  group_name    text,                       -- logical model, e.g. Qwen3.8-27B-FP8; admission spreads across rows of a group
  endpoint      text NOT NULL,              -- base URL the pod will call (pinned per attempt at lease)
  tier          text NOT NULL,              -- ic | review
  ctx_tokens    integer NOT NULL,           -- window
  caps          text[] NOT NULL DEFAULT '{}',   -- vision, tools, ...
  probe_ok      boolean,
  probed_at     timestamptz
);
-- databases created before models.group_name existed:
ALTER TABLE fleet.models ADD COLUMN IF NOT EXISTS group_name text;

CREATE TABLE IF NOT EXISTS fleet.routes (
  id            bigserial PRIMARY KEY,
  repo          text NOT NULL,
  issue         integer NOT NULL,
  labels_seen   jsonb NOT NULL,             -- the label set that produced this row
  workflow      text NOT NULL,              -- bugfix | bugbash | review | triage
  change_class  text NOT NULL,              -- code-shaped | risky-diff | ui | human-only
  risk          text[] NOT NULL DEFAULT '{}',
  owner         text NOT NULL,              -- agent | human
  required_evidence text[] NOT NULL,        -- tests-red-green, build-log, screenshot, review-rationale
  decided_by    text NOT NULL,              -- triage:<model> | human:<login>
  created_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (repo, issue)                      -- written once; a human correction UPDATEs it
);

CREATE TABLE IF NOT EXISTS fleet.runs (
  id            text PRIMARY KEY,           -- 4-hex short id, e.g. 7f3a (collision -> regenerate)
  repo          text NOT NULL,
  issue         integer,                   -- NULL for a subject-keyed run (see the ALTERs below)
  workflow      text NOT NULL,
  name          text NOT NULL,              -- hyphen slug from the issue title, <= 40 chars, e.g. dead-package-report-button
  route_id      bigint REFERENCES fleet.routes(id),
  state         text NOT NULL,              -- mirrors the latest attempt's state; done/parked/declined/escalated terminal
  overrides     jsonb NOT NULL DEFAULT '{}', -- operator overrides from `fleet run`: {harness, model, interactive, by}
  created_at    timestamptz NOT NULL DEFAULT now(),
  closed_at     timestamptz
);
ALTER TABLE fleet.runs ADD COLUMN IF NOT EXISTS parent_run_id text REFERENCES fleet.runs(id);
ALTER TABLE fleet.runs ADD COLUMN IF NOT EXISTS task_id text;
DROP INDEX IF EXISTS fleet.runs_open_per_issue;
CREATE UNIQUE INDEX runs_open_per_issue
  ON fleet.runs (repo, issue) WHERE closed_at IS NULL AND parent_run_id IS NULL;   -- one open run per issue
-- databases created before runs.name existed:
ALTER TABLE fleet.runs ADD COLUMN IF NOT EXISTS name text NOT NULL DEFAULT '';
-- Hand-queued runs (`fleet run`) carry their operator's overrides here:
-- {harness, model, interactive, by}. Empty for everything the label scan opens.
ALTER TABLE fleet.runs ADD COLUMN IF NOT EXISTS overrides jsonb NOT NULL DEFAULT '{}'::jsonb;
-- Subject-keyed runs (workflow kind `extract`, cornerstone/fleet#222). A run is
-- either about a Gitea issue or about a subject: a document, a record, a row.
--   subject : {kind, ref, source, uri, ...} — `ref` is the identity the
--             submitter and the ledger agree on (`sha256:<hash>`).
--   batch_id: groups the runs one `POST /api/runs {subjects: [...]}` created.
-- `issue` therefore has to be nullable. The partial unique index above still
-- holds one open run per issue: Postgres treats NULLs as distinct in a unique
-- index, so any number of subject runs coexist on one repo — which is what a
-- 200-document batch is. Re-extracting the same document is legitimate work,
-- so there is deliberately no "one open run per subject" rule.
ALTER TABLE fleet.runs ADD COLUMN IF NOT EXISTS subject jsonb;
ALTER TABLE fleet.runs ADD COLUMN IF NOT EXISTS batch_id text;
ALTER TABLE fleet.runs ALTER COLUMN issue DROP NOT NULL;
CREATE INDEX IF NOT EXISTS runs_batch ON fleet.runs (batch_id) WHERE batch_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS fleet.attempts (
  id            text PRIMARY KEY,           -- run_id + '.' + n, e.g. 7f3a.2
  run_id        text NOT NULL REFERENCES fleet.runs(id),
  n             integer NOT NULL,
  state         text NOT NULL,
  failure_class text,                       -- infra | harness | model | task | NULL
  outcome       text,                       -- closed vocabulary or NULL while running
  reason        text,                       -- <= 500 chars, human-readable
  node          text,
  branch        text,
  harness       text,                       -- fake | dsh | claude-code
  model_name    text,                       -- copied from fleet.models at lease time
  model_endpoint text,
  ctx_reserve   integer,                    -- KV tokens reserved for this attempt
  prompt_version text,                      -- merit ledger key (phase 2, spec 13b)
  effort        text,                       -- merit ledger key (phase 2): reasoning effort / thinking budget label
  area          text,                       -- merit ledger key (phase 2): repo area, from labels or files touched
  lease_expires timestamptz,                -- NULL when not leased
  policy        jsonb NOT NULL DEFAULT '{}',-- {paused, tools[], egress[], tier_ceiling, stall_s, wall_s, tokens}
  tokens_in     bigint NOT NULL DEFAULT 0,
  tokens_out    bigint NOT NULL DEFAULT 0,
  tokens_cache  bigint NOT NULL DEFAULT 0,
  wall_s        integer NOT NULL DEFAULT 0,
  started_at    timestamptz,
  ended_at      timestamptz,
  UNIQUE (run_id, n)
);
-- databases created before the merit-ledger keys existed (spec 13b):
ALTER TABLE fleet.attempts ADD COLUMN IF NOT EXISTS prompt_version text;
ALTER TABLE fleet.attempts ADD COLUMN IF NOT EXISTS effort text;
ALTER TABLE fleet.attempts ADD COLUMN IF NOT EXISTS area text;
-- databases created before the harness transcript path existed (issue 13):
ALTER TABLE fleet.attempts ADD COLUMN IF NOT EXISTS session_log text;

-- two pods on one branch is impossible:
CREATE UNIQUE INDEX IF NOT EXISTS attempts_active_branch
  ON fleet.attempts (branch) WHERE state IN ('running','needs_answer','verifying') AND branch IS NOT NULL;

CREATE TABLE IF NOT EXISTS fleet.events (
  id            bigserial PRIMARY KEY,
  attempt_id    text REFERENCES fleet.attempts(id),   -- NULL for daemon-level events
  ts            timestamptz NOT NULL DEFAULT now(),
  kind          text NOT NULL,
  payload       jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS events_attempt_ts ON fleet.events (attempt_id, ts);
CREATE INDEX IF NOT EXISTS events_kind_ts ON fleet.events (kind, ts);
-- `stats_for_watch` takes the newest event per live attempt by `id`, and the
-- parked pane asks EXISTS (attempt_id, kind). The ts index does not serve
-- either plan; without these, a refresh scanned the whole event log.
CREATE INDEX IF NOT EXISTS events_attempt_id ON fleet.events (attempt_id, id DESC);
CREATE INDEX IF NOT EXISTS events_attempt_kind ON fleet.events (attempt_id, kind);
-- `Store.list_recent_lessons` runs at every attempt start and filters
-- `payload->>'area'` across the whole event log (cornerstone/fleet#99). The
-- expression is indexed with `id DESC` rather than `ts DESC` because that is
-- the order the query actually asks for — `id` is the monotonic tiebreaker,
-- and a plan that had to sort would defeat the index at exactly the volume
-- this is for.
CREATE INDEX IF NOT EXISTS events_lesson_area ON fleet.events ((payload->>'area'), id DESC) WHERE kind = 'lesson';

-- questions are events: kind='question' with payload {qid, class, summary, options[], ttl_s, answered:false}
-- answers are events: kind='answer' with payload {qid, answer, by}
-- the daemon-wide pause switch is a row in a tiny kv table:
CREATE TABLE IF NOT EXISTS fleet.kv (key text PRIMARY KEY, value jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());

-- Pod-to-pod coordination (spec §6a, 2026-09-03). A claim is an advisory
-- "I am changing these paths": it never blocks, it makes the overlap visible.
-- Released automatically when the attempt ends (store.release_claims).
CREATE TABLE IF NOT EXISTS fleet.claims (
  id            bigserial PRIMARY KEY,
  attempt_id    text NOT NULL REFERENCES fleet.attempts(id),
  repo          text NOT NULL,
  path_glob     text NOT NULL,
  note          text,
  contested     boolean NOT NULL DEFAULT false,
  created_at    timestamptz NOT NULL DEFAULT now(),
  released_at   timestamptz
);
CREATE INDEX IF NOT EXISTS claims_active ON fleet.claims (repo) WHERE released_at IS NULL;

-- Merit ledger per configuration (spec 13b, phase 2): one row per
-- (model_name, prompt_version, effort, area); `score` is the sum of the signal
-- weights over that key's attempts, `n_attempts` how many contributed.
-- Weights (documented in docs/FLEET_ALGORITHM.md §13):
--   +1  merged clean — attempt outcome 'done', a `merge` event on the attempt,
--       and no `verdict` event with verdict 'held' earlier in the run
--   +1  evidence pass — an `evidence` event on the attempt with payload ok=true
--   +1  first-push CI green — a `ci` event on the attempt with status 'success'
--       and no earlier `ci` event in the run with status 'failure' or 'error'
--   -2  per `verdict` event on the attempt with verdict 'held'
--   -3  revert — NOT scored: no `revert` event kind exists in the schema yet;
--       future work, documented in docs/FLEET_ALGORITHM.md
--   0   outcome 'declined' — a correct no-op neither earns nor loses merit
--   0   outcome 'rejected' — a configuration that correctly knew its limits
--       (docs/AUTOMATIONS.md §4). Never negative: a rejection is not a failure
--       of the configuration, and scoring it as one would teach every pod to
--       attempt work it cannot do. Not positive either, because a fixed reward
--       for rejecting is a reward for rejecting *everything*; the honest signal
--       is the rate, so it gets its own column (`n_rejected`) and `fleet merit`
--       prints it next to the score.
-- Attempts that never leased a model (model_name NULL) have no configuration
-- to score and are left out. "Earlier" means (ts, id) order on the events.
CREATE OR REPLACE VIEW fleet.merit AS
WITH per_attempt AS (
  SELECT
    a.id,
    a.model_name,
    a.prompt_version,
    a.effort,
    a.area,
    a.outcome,
    CASE
      WHEN a.outcome = 'done'
       AND EXISTS (
             SELECT 1 FROM fleet.events m
             WHERE m.attempt_id = a.id
               AND m.kind = 'merge'
               AND NOT EXISTS (
                     SELECT 1 FROM fleet.events h
                     JOIN fleet.attempts ha ON ha.id = h.attempt_id
                     WHERE h.kind = 'verdict'
                       AND h.payload->>'verdict' = 'held'
                       AND ha.run_id = a.run_id
                       AND (h.ts, h.id) < (m.ts, m.id)))
      THEN 1 ELSE 0
    END
    + CASE
        WHEN EXISTS (
             SELECT 1 FROM fleet.events e
             WHERE e.attempt_id = a.id
               AND e.kind = 'evidence'
               AND (e.payload->>'ok')::boolean = true)
        THEN 1 ELSE 0
      END
    + CASE
        WHEN EXISTS (
             SELECT 1 FROM fleet.events c
             WHERE c.attempt_id = a.id
               AND c.kind = 'ci'
               AND c.payload->>'status' = 'success'
               AND NOT EXISTS (
                     SELECT 1 FROM fleet.events f
                     JOIN fleet.attempts fa ON fa.id = f.attempt_id
                     WHERE f.kind = 'ci'
                       AND f.payload->>'status' IN ('failure', 'error')
                       AND fa.run_id = a.run_id
                       AND (f.ts, f.id) < (c.ts, c.id)))
        THEN 1 ELSE 0
      END
    - 2 * (
        SELECT count(*) FROM fleet.events v
        WHERE v.attempt_id = a.id
          AND v.kind = 'verdict'
          AND v.payload->>'verdict' = 'held'
      ) AS score
  FROM fleet.attempts a
  WHERE a.model_name IS NOT NULL
)
SELECT model_name,
       prompt_version,
       effort,
       area,
       sum(score)   AS score,
       count(*)     AS n_attempts,
       count(*) FILTER (WHERE outcome = 'rejected') AS n_rejected
FROM per_attempt
GROUP BY model_name, prompt_version, effort, area
ORDER BY score DESC, n_attempts DESC, model_name, prompt_version, effort, area;

-- Credits (spec 13b, phase 2): one internal currency per configuration. The
-- balance per (model_name, prompt_version, area) is
--   mint    — the daily token budget share per namespace: `credits_mint_rate`
--             from fleet.kv ({"ic": …, "review": …}, written by the reconcile
--             tick from budgets.day) per day the namespace has existed, by the
--             model's tier. Fallback 40/6 = the config defaults (40M/6M tokens
--             a day at 1 credit per 1M tokens) for a ledger with no daemon.
--   earned  — the fleet.merit score for the key, summed over its efforts.
--   spent   — debit `budget` events with a spend why:
--             kv_reserve_above_default (headroom seats the lease books above
--             the default ctx_reserve), subagent_headroom_above_config (seats
--             beyond the config cap), review_tier (a cloud review),
--             wall_s_above_ceiling (a policy wall past budgets.per_run.wall_s),
--             attempt_n (each attempt n > 1).
--   burned  — debit `budget` events with a burn why: held_verdict (a
--             verdict=held signal), revert (a revert signal — #9 defines the
--             signal but ships no writer yet; EventKind.REVERT is the hook).
-- Every movement is a `budget` event carrying {"credits": delta, "why", …}
-- with the key in the payload and NO total/tier, so the tokens/min and
-- budget queries keep reading the token events unchanged. A negative balance
-- behaves like zero: the hooks fall back to defaults, they never block a run.
-- As with fleet.merit the view pins the attempt key columns: drop this view
-- (and fleet.merit) before altering them.
CREATE OR REPLACE VIEW fleet.credits AS
WITH keys AS (
  SELECT DISTINCT model_name, prompt_version, area FROM fleet.merit
  UNION
  SELECT payload->>'model', payload->>'prompt_version', payload->>'area'
  FROM fleet.events
  WHERE kind = 'budget'
    AND (payload->>'credits') IS NOT NULL
    AND payload->>'model' IS NOT NULL
),
earned AS (
  SELECT model_name, prompt_version, area, sum(score)::int AS earned
  FROM fleet.merit
  GROUP BY model_name, prompt_version, area
),
debits AS (
  SELECT payload->>'model' AS model_name,
         payload->>'prompt_version' AS prompt_version,
         payload->>'area' AS area,
         COALESCE(sum(GREATEST(-(payload->>'credits')::int, 0))
           FILTER (WHERE payload->>'why' IN ('held_verdict', 'revert')), 0)::int AS burned,
         COALESCE(sum(GREATEST(-(payload->>'credits')::int, 0))
           FILTER (WHERE payload->>'why' NOT IN ('held_verdict', 'revert')), 0)::int AS spent
  FROM fleet.events
  WHERE kind = 'budget' AND (payload->>'credits') IS NOT NULL
  GROUP BY 1, 2, 3
),
first_day AS (
  -- The namespace exists from its first `attempt.start` event: one mint per
  -- day since, including today.
  SELECT k.model_name, k.prompt_version, k.area,
         min(date_trunc('day', e.ts)) AS day
  FROM keys k
  JOIN fleet.attempts a
    ON a.model_name = k.model_name
   AND a.prompt_version IS NOT DISTINCT FROM k.prompt_version
   AND a.area IS NOT DISTINCT FROM k.area
  JOIN fleet.events e ON e.attempt_id = a.id AND e.kind = 'attempt.start'
  GROUP BY 1, 2, 3
),
rate AS (
  SELECT COALESCE(NULLIF((SELECT (value::jsonb)->>'ic' FROM fleet.kv WHERE key = 'credits_mint_rate'), ''), '40')::int AS ic,
         COALESCE(NULLIF((SELECT (value::jsonb)->>'review' FROM fleet.kv WHERE key = 'credits_mint_rate'), ''), '6')::int AS review
)
SELECT k.model_name,
       k.prompt_version,
       k.area,
       GREATEST(1, (date_trunc('day', now())::date - COALESCE(f.day::date, date_trunc('day', now())::date)) + 1)
         * (CASE WHEN COALESCE(m.tier, 'ic') = 'review' THEN r.review ELSE r.ic END) AS mint,
       COALESCE(e.earned, 0) AS earned,
       COALESCE(d.spent, 0) AS spent,
       COALESCE(d.burned, 0) AS burned,
       GREATEST(1, (date_trunc('day', now())::date - COALESCE(f.day::date, date_trunc('day', now())::date)) + 1)
         * (CASE WHEN COALESCE(m.tier, 'ic') = 'review' THEN r.review ELSE r.ic END)
         + COALESCE(e.earned, 0) - COALESCE(d.spent, 0) - COALESCE(d.burned, 0) AS balance
FROM keys k
CROSS JOIN rate r
LEFT JOIN earned e
  ON e.model_name = k.model_name
 AND e.prompt_version IS NOT DISTINCT FROM k.prompt_version
 AND e.area IS NOT DISTINCT FROM k.area
LEFT JOIN debits d
  ON d.model_name = k.model_name
 AND d.prompt_version IS NOT DISTINCT FROM k.prompt_version
 AND d.area IS NOT DISTINCT FROM k.area
LEFT JOIN first_day f
  ON f.model_name = k.model_name
 AND f.prompt_version IS NOT DISTINCT FROM k.prompt_version
 AND f.area IS NOT DISTINCT FROM k.area
LEFT JOIN fleet.models m ON m.name = k.model_name
ORDER BY balance DESC, model_name, prompt_version NULLS LAST, area NULLS LAST;

-- Operational workflows have no synthetic Gitea issue or code-change attempt.
CREATE TABLE IF NOT EXISTS fleet.meetings (
    id text PRIMARY KEY,
    request jsonb NOT NULL,
    stage text NOT NULL DEFAULT 'transcribe',
    status text NOT NULL DEFAULT 'queued'
        CONSTRAINT meetings_status_check CHECK (status IN ('queued', 'running', 'retry', 'parked', 'done', 'duplicate')),
    data jsonb NOT NULL DEFAULT '{}',
    failures integer NOT NULL DEFAULT 0,
    error text,
    content_sha256 text,
    canonical_meeting_id text REFERENCES fleet.meetings(id),
    available_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS meetings_pending ON fleet.meetings (available_at)
    WHERE status IN ('queued', 'running', 'retry');
-- Databases created before content-hash dedup: additive columns, and the
-- status check re-issued so 'duplicate' is admitted. Original tables carry
-- the server-named inline check, so drop it under that name as well.
ALTER TABLE fleet.meetings ADD COLUMN IF NOT EXISTS content_sha256 text;
ALTER TABLE fleet.meetings ADD COLUMN IF NOT EXISTS canonical_meeting_id text REFERENCES fleet.meetings(id);
ALTER TABLE fleet.meetings DROP CONSTRAINT IF EXISTS fleet_meetings_status_check;
ALTER TABLE fleet.meetings DROP CONSTRAINT IF EXISTS meetings_status_check;
ALTER TABLE fleet.meetings ADD CONSTRAINT meetings_status_check
    CHECK (status IN ('queued', 'running', 'retry', 'parked', 'done', 'duplicate'));

-- One meeting owns each (room, content) pair. The durable claim that makes
-- content-hash dedup atomic across workers and restarts: a second path with
-- identical bytes resolves to the owner instead of reprocessing the call.
CREATE TABLE IF NOT EXISTS fleet.meeting_content (
    room_token text NOT NULL,
    content_sha256 text NOT NULL,
    meeting_id text NOT NULL REFERENCES fleet.meetings(id) ON DELETE CASCADE,
    claimed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (room_token, content_sha256)
);

-- A crew is a durable workflow graph. Child runs use the ordinary attempt/lease ledger.
CREATE TABLE IF NOT EXISTS fleet.crew_tasks (
  parent_run_id text NOT NULL REFERENCES fleet.runs(id),
  task_id text NOT NULL,
  child_run_id text UNIQUE REFERENCES fleet.runs(id),
  spec jsonb NOT NULL,
  state text NOT NULL DEFAULT 'waiting',
  accepted_sha text,
  inputs jsonb NOT NULL DEFAULT '{}',
  reason text,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (parent_run_id, task_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS runs_crew_task ON fleet.runs(parent_run_id, task_id)
  WHERE parent_run_id IS NOT NULL AND task_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS fleet.crew_messages (
    id bigserial PRIMARY KEY,
    crew_id text NOT NULL REFERENCES fleet.runs(id) ON DELETE CASCADE,
    sender_run_id text NOT NULL REFERENCES fleet.runs(id) ON DELETE CASCADE,
    sender_task_id text NOT NULL,
    sender_attempt_id text NOT NULL REFERENCES fleet.attempts(id) ON DELETE CASCADE,
    scope text NOT NULL CHECK (scope IN ('task', 'crew')),
    recipient_task_id text,
    kind text NOT NULL CHECK (kind IN ('message', 'handoff')),
    text text NOT NULL,
    payload jsonb NOT NULL DEFAULT '{}',
    reply_to bigint REFERENCES fleet.crew_messages(id),
    thread_id bigint REFERENCES fleet.crew_messages(id),
    client_key text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (crew_id, sender_task_id, client_key)
);
CREATE TABLE IF NOT EXISTS fleet.crew_receipts (
    message_id bigint NOT NULL REFERENCES fleet.crew_messages(id) ON DELETE CASCADE,
    recipient_task_id text NOT NULL,
    delivered_at timestamptz,
    delivered_attempt_id text REFERENCES fleet.attempts(id) ON DELETE SET NULL,
    acknowledged_at timestamptz,
    disposition text CHECK (disposition IN ('acknowledged', 'accepted', 'rejected')),
    reason text,
    PRIMARY KEY (message_id, recipient_task_id)
);
CREATE INDEX IF NOT EXISTS crew_message_scope ON fleet.crew_messages(crew_id,id);


-- Shared paid-call reservations; missing telemetry stays charged at reservation.
CREATE TABLE IF NOT EXISTS fleet.paid_calls (
  id text PRIMARY KEY,
  attempt_id text NOT NULL REFERENCES fleet.attempts(id) ON DELETE CASCADE,
  crew_id text NOT NULL REFERENCES fleet.runs(id) ON DELETE CASCADE,
  budget_day date NOT NULL,
  reserved_tokens bigint NOT NULL CHECK (reserved_tokens > 0),
  used_tokens bigint CHECK (used_tokens >= 0),
  reason text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);
CREATE INDEX IF NOT EXISTS paid_calls_day ON fleet.paid_calls(budget_day);
CREATE INDEX IF NOT EXISTS paid_calls_crew ON fleet.paid_calls(crew_id);

ALTER TABLE fleet.paid_calls ADD COLUMN IF NOT EXISTS model text NOT NULL DEFAULT '';
ALTER TABLE fleet.paid_calls ADD COLUMN IF NOT EXISTS provider text NOT NULL DEFAULT '';
ALTER TABLE fleet.paid_calls ADD COLUMN IF NOT EXISTS tokens_in bigint;
ALTER TABLE fleet.paid_calls ADD COLUMN IF NOT EXISTS tokens_out bigint;
ALTER TABLE fleet.paid_calls ADD COLUMN IF NOT EXISTS tokens_cache bigint;
-- Automations (docs/AUTOMATIONS.md §2.2). Two tables, both fleet-level: they
-- have no attempt and no run, because an automation is what *creates* the
-- issue a run is later opened for.
--
-- `schedules` is the clock's memory. `next_fire_at` is persisted rather than
-- recomputed from `last_fired_at`, so a daemon restarted between two firings
-- does not fire on boot and does not skip: the next occurrence was already
-- decided in `timezone` by the firing that preceded it.
CREATE TABLE IF NOT EXISTS fleet.schedules (
  name          text PRIMARY KEY,           -- automations[].name
  last_fired_at timestamptz,
  next_fire_at  timestamptz,
  last_status   text,                       -- ok | error | skipped
  last_detail   text,                       -- <= 500 chars
  fired_count   integer NOT NULL DEFAULT 0
);

-- `origins` is the dedup ledger: one row per (originator, key), so a two-minute
-- poll that keeps seeing the same CI failure bumps a counter instead of filing
-- 720 issues a day. The issue body also carries
-- `<!-- fleet:origin <originator> <key> -->`, so this table can be rebuilt from
-- Gitea and a human reading the issue sees where it came from.
CREATE TABLE IF NOT EXISTS fleet.origins (
  originator    text NOT NULL,
  key           text NOT NULL,              -- originator-chosen dedup key
  repo          text NOT NULL,
  issue         integer NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  last_seen_at  timestamptz NOT NULL DEFAULT now(),
  seen_count    integer NOT NULL DEFAULT 1,
  PRIMARY KEY (originator, key)
);
CREATE INDEX IF NOT EXISTS origins_repo_issue ON fleet.origins (repo, issue);

-- Application inputs and model text are private, unlike the general tailnet
-- event feed. Only the scoped application API reads these payloads.
CREATE TABLE IF NOT EXISTS fleet.application_requests (
  run_id text PRIMARY KEY REFERENCES fleet.runs(id) ON DELETE CASCADE,
  request_id text NOT NULL UNIQUE,
  digest text NOT NULL,
  body jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS fleet.application_executions (
  attempt_id text PRIMARY KEY REFERENCES fleet.attempts(id) ON DELETE CASCADE,
  token text,
  generation integer NOT NULL DEFAULT 0,
  queued_at timestamptz NOT NULL DEFAULT now(),
  started_at timestamptz,
  ended_at timestamptz,
  result jsonb,
  error jsonb
);
CREATE TABLE IF NOT EXISTS fleet.application_events (
  id bigserial PRIMARY KEY,
  attempt_id text NOT NULL REFERENCES fleet.attempts(id) ON DELETE CASCADE,
  kind text NOT NULL,
  body jsonb NOT NULL DEFAULT '{}',
  ts timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS application_events_attempt ON fleet.application_events(attempt_id, id);
