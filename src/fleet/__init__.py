"""fleet — the Corner agent control plane.

Five Postgres tables are the machine-facing ledger; Gitea is the human-facing
one. `store.py` is the only module that speaks SQL.
"""

__version__ = "0.1.0"
