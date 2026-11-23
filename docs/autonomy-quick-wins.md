# Acceptance plans and reviewer benchmarks

## Acceptance plans

The shipped `bugfix`, `feature`, `supervised-bugfix` and `supervised-feature`
workflows give new implementation attempts the `task.plan` tool. Before coding,
the implementer records:

- Expected behavior, tied to the issue's requirements.
- Reproduction steps, or the scenario for a new feature.
- Concrete tests and other checks, including before/after captures for UI bugs.
- Intended scope (files or areas).
- Risks and boundaries, including what must remain true.

For attempts whose policy includes `task.plan`, fleet refuses governed commits,
pushes and PR creation until a valid plan exists. Verification and the existing
merge evidence check also require a saved plan, covering commits made outside
the MCP commit tool. This is not a filesystem write restriction: the model is
instructed to plan before editing, while the enforced boundary is publication.

Plans live in Postgres as `acceptance-plan` evidence events with the full
structured payload. Revisions append events; retries reuse the newest plan for
the run. The full plan appears in `CONTEXT.md` for implementers and reviewers,
and is appended to fleet-created PR bodies. Scope and checks are assertions to
review, not a replacement for executed test evidence or the existing fences.
Recording a plan does not satisfy any regression, build or screenshot gate.

Existing attempts retain their saved tool policies. Custom workflows opt in by
adding `task.plan` to the implementation tool list; review pods should not have
that write tool. No existing pause, budget or retry policy is changed.

## Offline reviewer scoring

Run `fleet review-benchmark cases.json results.json` to score a completed review
evaluation. It runs locally, needs no daemon or model credentials, and launches
no model or GPU workload. It does not change model routing or merge policy.

Use historical buggy and corrected PR snapshots as **blind** inputs to the
reviewer being evaluated. Keep the answer key separate. An independent evaluator
maps the review's actual findings to defect IDs; asking the candidate to read
the key and report IDs would not measure its ability to find defects.

Answer key format (illustrative examples, not a validated corpus):

```json
{"cases": [
  {"id": "tenant-leak", "defects": [{"id": "missing-owner-filter", "severity": "critical"}]},
  {"id": "corrected-filter", "defects": []}
]}
```

Results format:

```json
{"model": "local-model@revision", "prompt_version": "critic@commit", "reviews": [
  {"case_id": "tenant-leak", "verdict": "held", "detected_defects": ["missing-owner-filter"]},
  {"case_id": "corrected-filter", "verdict": "approved", "detected_defects": []}
]}
```

Output includes defect recall, critical misses, false approvals (a defective
case approved, even if the review mentions its defect), and false holds (a clean
case held or advisory). Rates with no applicable cases are `null`.

Exit 0 requires at least one clean and one defective case, every labelled defect
found, no defective approvals, and no clean holds. Any quality failure exits 1;
missing or duplicate cases, unknown findings and malformed results are errors.
A small corpus passing is a regression signal, not proof of reviewer safety.
Add each escaped bug and its corrected counterpart to the independently labelled
corpus; record model revision and prompt version with every run.
