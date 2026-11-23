The change rewrites owner ids from the EPC source of record. Rules implemented,
from `ingest/ingest/lib/resolution.py:88-140`:

1. split the raw owner string on `&` and ` AND `
2. drop a leading `DE ` / `LA ` particle from each part
3. normalise, then MD5 the result into `owner_id`

| input | output (PR) | output (master) | assessment |
|---|---|---|---|
| `SMITH PAT & SMITH MARY` | two owners | one owner | regression — rule 1 splits a married couple that master kept as one deed party |
| `DE LA CRUZ, MARIA` | `CRUZ, MARIA` | `DE LA CRUZ, MARIA` | regression — rule 2 eats a name particle, not a filler |
| `NGUYEN LA THI` | `NGUYEN THI` | `NGUYEN LA THI` | regression — rule 2 fires mid-name |
| `ACME HOLDINGS LLC` | unchanged | unchanged | correct — no delimiter, no particle |

DATA: counted 412 of 11803 rows — `select count(*) from golden.owners where …`
run read-only against the staging clone.

1. Rule 1 must not split on `&` when both parts share a surname.
2. Rule 2 must only strip a particle it can prove is a filler.

VERDICT: held
