# Working agreement

An implementation or fix request includes testing, linting and opening a pull
request with its latest CI and review state. Preserve unrelated working-tree
changes, and verify a deployment separately before claiming it is live.

Priority applies when capacity is available; do not kill running tasks or
bypass budgets, leases, pauses, tests, or review requirements.

Run `uv run ruff check .`, the relevant tests and required CI, and
`git diff --check`. The complete test suite is `uv run pytest -q`.
