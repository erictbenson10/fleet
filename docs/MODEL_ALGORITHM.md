# Model algorithm (as-built)

What `src/fleet/model.py` actually does, not what the spec's §2.1 sketched. Same
contract as `docs/FLEET_ALGORITHM.md` and `docs/SANDBOX_ALGORITHM.md`: every rule
cites `path:line`, every threshold is named with its default and its source, and
where the code and the issue disagree, the code is what is written down. §7 lists
what is *not* built yet.

`model.py` is the ledger's record types (spec §2.1, `model.py:1-6`): every enum is
a `StrEnum` so values round-trip through Postgres `text` columns and JSON without
conversion, and every record is a pydantic model built from asyncpg rows in
`store.py`. This doc covers the two signals a run leaves in the ledger — the
attempt's **failure classification** and its **token accounting** — because that is
the path #305 changed and the path the failure-class dashboards, merit scoring and
the `models.extract` A/B knob read. Everything else in the runtime that consumes
these records is in `docs/FLEET_ALGORITHM.md`.

## 0. Why this exists

Across all 36 runs of batch `3315bca29f0e` (cornerstone/fleet#305):

- `fleet.attempts.failure_class` was **NULL on every row, including the two
  parked runs** — a gate failure parked the run but never classified it, so a
  parked extract run was invisible to any failure-class dashboard and to merit
  scoring;
- `tokens_in` / `tokens_out` were **0 on all 36 attempts** — the runner harness
  could not see the vLLM calls its entrypoint made, so the `models.extract` A/B
  knob (`config.example.yaml:73-76`) had nothing to measure and `fleet dsh-usage`
  could not see extraction spend.

Both signals live in the `Attempt` record this module owns, so the as-built is
written here: the classification rule (§2), the accounting formulas (§3), and the
channel that gets the runner pod's spend into the row (§4).

## 1. The closed vocabularies

| vocabulary | values | where |
|---|---|---|
| `State` | `queued … merged, done, parked, declined, escalated` | `model.py:20-35` |
| `TERMINAL_STATES` | `done, parked, declined, escalated` — states a run never leaves | `model.py:38-39` |
| `ACTIVE_BRANCH_STATES` | `running, needs_answer, verifying` — states where the attempt owns its branch | `model.py:41-42` |
| `FailureClass` | `infra, harness, model, task` — the closed failure axis (spec §4.8 per `model.py:46`); NULL in the DB when there was no failure | `model.py:45-51` |
| `NON_CONSUMING_FAILURES` | `infra, harness` — these retry the same attempt `n` and never consume an attempt | `model.py:54-55` |
| `Outcome` | `done, declined, rejected, partial, needs_answer, error, interrupted` | `model.py:58-70` |

Two rules ride on these vocabularies:

* **`rejected` is not a failure.** An attempt that ends `Outcome.REJECTED` keeps
  `failure_class` NULL, takes no fingerprint, and escalates to the review tier
  instead (`model.py:63-66`). A gate park is the opposite: it parks *for* a named
  check, so it is a failure (§2).
* **Only `infra` and `harness` are non-consuming.** A `task` or `model` failure
  consumes the attempt; `gate:<name>` parks are not in `NON_CONSUMING_FAILURES`
  either — a gate failure is a statement about the artifact, not about the
  machine or the harness (`model.py:54-55`).

## 2. `failure_class`: two writers, one coercion rule

The column is `text`, so the value is free-form; two writers put values in it.

**Writer 1 — the closed axis.** Harness/infra/model/task failures write one of
the four `FailureClass` members.

**Writer 2 — a named gate.** `_stage_validate` parks with the failing check's
name, `f"gate:{bad.name}"` (`reconcile.py:2142-2144`, into `_park` whose
`failure_class` parameter is `FailureClass | str | None`, `reconcile.py:6199-6205`):
a gate park is a failure — the artifact could not pass a named check — and the
name says *which* check, so a parked extract run reads
`gate:citations-complete`, not nothing. The `gate:` prefix is the literal string
inline at `reconcile.py:2144`; its source is the fix proposed in #305, recorded
in `docs/DECISIONS.md` ("Cost and failure signal for extract runs").

Because the column is free-form but the closed values must still read back as
the enum (so `is FailureClass.INFRA` keeps holding for every consumer that
branches on the axis), `Attempt` carries a `mode="before"` validator,
`_coerce_failure_class` (`model.py:365-383`), with exactly this table:

| input from the row | reads back as | why |
|---|---|---|
| `None` | `None` | no failure |
| a `FailureClass` member | the same member | already the enum |
| `"infra"` / `"harness"` / `"model"` / `"task"` | the matching member | without this, a `FailureClass \| str` union reads the four standard values back as plain strings and `is FailureClass.X` stops holding |
| any other string (e.g. `gate:citations-complete`) | the string, untouched | a `FailureClass`-only field would reject it at model-build time |

Consequence for readers: a dashboard that groups by `failure_class` sees the four
closed buckets plus one `gate:<name>` row per named check that has ever parked a
run. A reader that assumes a `gate:` row is a `FailureClass` member is wrong —
that assumption is what #305 made NULL invisible in the first place.

## 3. Token accounting: the formulas

The `Attempt` row carries three raw counters, all defaulting to 0
(`model.py:358-361`), and one derived total:

```
tokens_total = tokens_in + tokens_out + tokens_cache          (model.py:385-387)
```

That is the **display** total — what a panel shows for the attempt. It is not
what the daily budget gate charges. The budget charge is a different formula,
owned by `config.py` and applied in `store.add_tokens` (`store.py:1330-1375`):

```
charged  = max(tokens_in * input_weight − tokens_cache, 0) + tokens_out    (config.py:517-529)
```

at the default `input_weight` 1.0 that is `in − cache + out`, never
`in + out + cache`: `tokens_cache` is the cached *part* of `tokens_in`, not an
addition to it, and billing it twice is the #105 bug (63.1M charged against a
40M ceiling on 2026-09-04, `config.py:522-525`). One exception is written down,
not inferred: a `review`-tier model or a `claude-code` harness reports uncached
input separately from cache, so it charges all three
(`store.py:1366-1373`). The charge is also what the `budget` event carries, so
spend stays attributable to a minute and a tier after the attempt closes
(`store.py:1345-1346`).

Per-attempt ceilings on these counters are `Limits` — `wall_s` default **1800**,
`tokens` default **2,000,000**, `stall_s` default **900** (`model.py:183-188`,
source: the module's spec §2.1 defaults) — overlaid by per-attempt `Policy`
overrides where the override wins and the default otherwise
(`model.py:207-214`). Enforcement is the sentinel's, not the model's.

## 4. How the runner pod's spend gets into the row

A runner pod's whole contract with fleet is its environment and its exit code —
fleet cannot see the vLLM calls the entrypoint makes (`docs/DECISIONS.md`,
#305 entry). The one channel back is a file: the entrypoint sums the usage its
model calls actually spent and writes it to `<artifact>/usage.json`
(`USAGE_NAME`, `harness/runner.py:85`; the artifact contract is documented in
`gates.py`'s module docstring and in `docs/DECISIONS.md`). fleet's half of the
contract is read + bill:

1. **Read** — `read_usage(artifact_dir)` (`harness/runner.py:146-166`):
   missing, empty or corrupt file reads as `(0, 0, 0)` — token accounting is
   telemetry, never an attempt failure. On a parseable file it finds every node
   at any depth that carries a token field (`_usages`, `harness/runner.py:125-143`)
   and sums each node's `(in, out, cache)`. Matching is by *field name*, not
   path: the alias tables `harness/runner.py:100-109` accept the flat totals fleet
   names (`tokens_in/out/cache`), the raw vLLM/OpenAI usage object
   (`input_tokens`/`completion_tokens`, `cache_read_input_tokens`, and the
   camelCase forms), because the writer is corner's code and the reader must not
   be the thing that breaks. A file holding one object per page sums all pages.
2. **Attribute** — on **every** result path of `RunnerHarness.run`
   (`harness/runner.py:307`): a stage that exited non-zero
   (`harness/runner.py:365`), a run that exited 0 but wrote no `facts.json`
   (`harness/runner.py:373-383`), and a delivered run
   (`harness/runner.py:391`). A run that failed its gate or wrote nothing
   already made the vLLM calls that cost the tokens.
3. **Bill** — the totals ride the `HarnessResult` to the sentinel's `_finish`
   (`sentinel.py:2151`), which calls `store.add_tokens` (`sentinel.py:2178`,
   `store.py:1330`) — the same sink a dsh pod's streamed usage uses.

That is why `tokens_in`/`tokens_out` on an extract attempt row are now the pod's
real spend, and why the `models.extract` knob (`config.example.yaml:73-76`,
"the line you move to A/B a model across the next 200 documents") and
`fleet dsh-usage`-style spend reporting can finally see extraction cost.

## 5. Every threshold in this module, with default and source

There is no scoring formula in `model.py` — it is a record module — so this list
is the exhaustive one:

| threshold / constant | default | source |
|---|---|---|
| `NON_CONSUMING_FAILURES` | `{infra, harness}` | module comment `model.py:54` (the axis itself is spec §4.8, `model.py:46`) |
| `SUBJECT_REF_DIGEST_CHARS` | `8` | module comment: four bytes of sha256 already separate the documents one batch holds, `model.py:247-249` |
| `SLUG_MAX_LEN` | `40` | `Run.name` contract: "hyphen slug from the issue title, ≤ SLUG_MAX_LEN chars", `model.py:303`, `model.py:421` |
| `Limits.wall_s` | `1800` | spec §2.1 module default, `model.py:186`; per-attempt override `Policy.wall_s` (`model.py:204`, overlay at `model.py:211`) |
| `Limits.tokens` | `2,000,000` | spec §2.1 module default, `model.py:187`; per-attempt override `Policy.tokens` (`model.py:205`, overlay at `model.py:212`) |
| `Limits.stall_s` | `900` | spec §2.1 module default, `model.py:188`; per-attempt override `Policy.stall_s` (`model.py:203`, overlay at `model.py:213`) |
| `Question.ttl_s` | `14400` (4 h) | record shape only — the *effective* TTL is resolved by `config.py:556-565` against `questions.human_ttl_s` (default `14_400`) with a pod floor `min_ttl_s` (default `600`); the model's field is what the panel reads back, `model.py:407` |
| `charged_tokens` input_weight | `1.0` | `config.py:517-529` (§3 above); a local fleet may weight `in` down, the stopgap for dsh's `cached_tokens` still being off the wire |

Nothing else in the module is numeric: `State`/`Outcome`/`FailureClass`/`Tier`/
`Verdict` are closed vocabularies (§1), and `Tier` is "a cost column, not a
hierarchy" (`model.py:79-84`).

## 6. Worked example, end to end

One plan-extract run on one document, both halves of #305 in one pass
(the same shape as `tests/test_extract.py`'s two #305 tests):

1. **Admit.** The `plan-extract` run is admitted; the attempt's model is
   `models.extract` = `Qwen3.8-27B-FP8` (`config.example.yaml:73`). The attempt
   row starts `state=running`, `failure_class=NULL`, tokens 0/0/0
   (`model.py:336,340,358-361`).
2. **Spend.** `render` and `extract` exit 0. The entrypoint made per-page vLLM
   calls totalling 1,234 input / 56 output / 12 cache tokens and wrote
   `{"tokens_in": 1234, "tokens_out": 56, "tokens_cache": 12}` to
   `<artifact>/usage.json`.
3. **Gate.** One fact came back with `page_ref: ""` and `evidence: ""`, so
   `citations-complete` fails. `failed_gate` returns it
   (`reconcile.py:2135`).
4. **Park, classified.** `_stage_validate` calls `_park(run, attempt, "gate
   citations-complete failed: …"[:500], "gate:citations-complete",
   label=HELD_LABEL)` (`reconcile.py:2142-2144`). The row reads
   `state=parked`, `failure_class="gate:citations-complete"`, with the reason
   truncated at 500 characters.
5. **Bill.** Independently of the park, `RunnerHarness.run` read `usage.json`
   on its result path (`harness/runner.py:373`); `_finish` billed it via
   `add_tokens` (`sentinel.py:2178`). The row now reads
   `tokens_in=1234`, `tokens_out=56`, `tokens_cache=12`, so
   `tokens_total = 1234 + 56 + 12 = 1302` (`model.py:385-387`). The budget
   charge for the same spend, at `input_weight` 1.0 on an ic-tier model, is
   `max(1234·1.0 − 12, 0) + 56 = 1278` (`config.py:517-529`) — 24 less than the
   display total, because the cached prefill is not re-charged.
6. **Read back.** `Attempt(failure_class="gate:citations-complete")` passes the
   validator through as the string (`model.py:382-383`); an `Attempt` read from
   a row holding `"infra"` comes back as `FailureClass.INFRA`
   (`model.py:379-380`), so `is FailureClass.INFRA` still holds.
7. **Ledger sees both signals.** The parked run sits in a
   `gate:citations-complete` bucket on the failure-class dashboard and in merit
   scoring (§2), and the `models.extract` A/B line has 1,302 tokens of measured
   spend for this (model, entrypoint) pair (§4).

Before #305, steps 4 and 5 read `failure_class=NULL`, `tokens_in=out=cache=0`:
the same run, invisible. The tests that pin this are
`test_a_gate_failure_classifies_the_park` (`tests/test_extract.py:604`),
`test_an_extract_run_attributes_the_pods_vllm_usage_to_the_attempt`
(`tests/test_extract.py:627`) and
`test_read_usage_sums_the_entrypoints_usage_file` (`tests/test_extract.py:796`).

## 7. Still not built

* **Per-page *live* usage sampling** — the whole-attempt total from
  `usage.json` is all the A/B knob and the ledger need; the `score` stage is
  where per-page sampling lands (slice 2, `docs/DECISIONS.md` #305 entry).
* **Merit scoring that reads these columns** — the `fleet.merit` view is phase 2
  (`model.py:349-350` on the merit-ledger keys); #305 makes the data exist, it
  does not score it.
* **A `revert` event writer** — #9 defines the signal (−3 merit) but ships no
  writer yet; the kind exists so the signal lands the day a writer does
  (`model.py:143-147`).
