"""Shared scaffolding for the WP2 tests (sentinel, loop, kill/resume, API).

Kept out of `conftest.py` on purpose: that file belongs to WP1, and these
helpers are only meaningful to the four WP2 test modules.
"""

from __future__ import annotations

import subprocess
from datetime import UTC, datetime
from functools import wraps
from pathlib import Path
from typing import Any

from fleet.config import Config
from fleet.model import ModelRef, State, Tier
from fleet.store import Store

REPO = "cornerstone/bugfix-testbed"


def git(*args: str, cwd: Path) -> str:
    """Run git in tests, loudly."""
    proc = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise AssertionError(f"git {' '.join(args)} failed: {proc.stderr}")
    return proc.stdout


def make_origin(tmp_path: Path, repo: str = REPO, *, branch: str | None = None) -> Path:
    """A bare repo with one commit on `master`, usable as a clone origin.

    `branch`, when given, is also created on the origin — that is how the
    "continue an existing branch" path is exercised.
    """
    origin = tmp_path / "origins" / f"{repo}.git"
    origin.parent.mkdir(parents=True, exist_ok=True)
    git("init", "--bare", "-b", "master", str(origin), cwd=tmp_path)

    seed = tmp_path / "seed"
    seed.mkdir()
    git("init", "-b", "master", ".", cwd=seed)
    git("config", "user.email", "seed@fleet.test", cwd=seed)
    git("config", "user.name", "seed", cwd=seed)
    (seed / "README.md").write_text("# testbed\n", encoding="utf-8")
    (seed / "src").mkdir()
    (seed / "src" / "thing.py").write_text("VALUE = 1\n", encoding="utf-8")
    git("add", "-A", cwd=seed)
    git("commit", "-m", "seed", cwd=seed)
    git("remote", "add", "origin", str(origin), cwd=seed)
    git("push", "-u", "origin", "master", cwd=seed)
    if branch:
        git("checkout", "-b", branch, cwd=seed)
        (seed / "src" / "earlier.py").write_text("EARLIER = True\n", encoding="utf-8")
        git("add", "-A", cwd=seed)
        git("commit", "-m", "earlier attempt", cwd=seed)
        git("push", "-u", "origin", branch, cwd=seed)
    return origin


def origin_for(tmp_path: Path):
    """An `origin_for` callable pointing at the local bare repos."""

    def resolve(repo: str) -> str:
        return str(tmp_path / "origins" / f"{repo}.git")

    return resolve


def make_config(tmp_path: Path, pg_url: str = "", **overrides: Any) -> Config:
    """A config shaped like `config.example.yaml` but pointed at a tmp workdir."""
    data: dict[str, Any] = {
        "pg_url": pg_url or "postgresql://fleet@localhost:5432/fleet",
        "tick_s": 1,
        "node": {"name": "test-node", "disk_max": 1.0, "workdir": str(tmp_path / "work"), "keep_workspaces": 3},
        "gitea": {"url": "https://gitea.test", "token_env": "FLEET_TEST_NO_TOKEN", "bot_login": "fleet-bot"},
        "repos": [REPO],
        "model_plane": {
            "kv_pool_tokens": {},
            "max_seqs": 256,
            "ctx_reserve": {"triage": 1000, "fix": 2000, "review": 2000},
            "subagent_headroom": 4,
            "probe_interval_s": 86400,
        },
        "models": {"ic": "test-ic", "review": "test-review"},
        "harness": {"ic": "fake"},
        "fences": [".env*", "onto/migrations/", ".gitea/workflows/", "fleet/"],
        "labels": {
            "trigger": ["bug"],
            "skip": ["status:icebox", "blocked", "needs-human", "wontfix"],
            "risk": [
                "area:ui",
                "external-api",
                "geometry",
                "invariant",
                "precedence",
                "migration",
                "security",
                "money",
                "pii",
            ],
        },
        "change_classes": {
            "code-shaped": {"evidence": ["tests-red-green"]},
            "risky-diff": {"evidence": ["tests-red-green", "review-rationale"]},
            "ui": {"evidence": ["screenshot", "tests-red-green"], "owner": "agent"},
            "human-only": {"risk": ["migration", "security", "money", "pii"], "owner": "human"},
        },
        "budgets": {
            "day": {"ic_tokens": 1_000_000, "review_tokens": 100_000},
            "per_run": {"tokens": 1_000_000, "wall_s": 60, "attempts": 3},
        },
        "questions": {"human_ttl_s": 5, "fallback": "park"},
        "lease": {"ttl_s": 30},
        "api": {"port": 0, "host": "127.0.0.1", "token_env": "FLEET_TEST_ADMIN_TOKEN"},
        "ntfy": {"enabled": False},
    }
    for key, value in overrides.items():
        if isinstance(value, dict) and isinstance(data.get(key), dict):
            data[key] = {**data[key], **value}
        else:
            data[key] = value
    return Config.model_validate(data)


async def seed_model(
    store: Store,
    name: str = "test-ic",
    *,
    tier: Tier = Tier.IC,
    group_name: str | None = None,
    endpoint: str = "http://model.test:8000/v1",
) -> ModelRef:
    """A model row that admission's cached probe accepts without an HTTP call.

    `endpoint` exists for tests that want the *real* probe path exercised
    (the cache going stale) against a local stand-in instead of `model.test`.
    """
    return await store.upsert_model(
        ModelRef(
            name=name,
            group_name=group_name,
            endpoint=endpoint,
            tier=tier,
            ctx_tokens=262_144,
            probe_ok=True,
            probed_at=datetime.now(UTC),
        )
    )


async def seed_route(store: Store, repo: str = REPO, issue: int = 1, **kw: Any) -> Any:
    payload: dict[str, Any] = {
        "repo": repo,
        "issue": issue,
        "labels_seen": ["bug"],
        "workflow": "bugfix",
        "change_class": "code-shaped",
        "risk": [],
        "owner": "agent",
        "required_evidence": [],
        "decided_by": "triage:rules",
    }
    payload.update(kw)
    return await store.upsert_route(payload)


async def make_attempt(
    store: Store,
    *,
    repo: str = REPO,
    issue: int = 1,
    title: str = "dead package report button",
    branch: str | None = None,
    state: State = State.QUEUED,
    harness: str = "fake",
) -> tuple[Any, Any]:
    """A run plus its first attempt, ready to lease."""
    run = await store.create_run(repo, issue, "bugfix", title=title)
    attempt = await store.create_attempt(
        run.id,
        1,
        branch=branch or f"fix/issue-{issue}-{run.name}",
        harness=harness,
        node="test-node",
        state=state,
    )
    return run, attempt


def make_reconcile(
    store: Store,
    cfg: Config,
    gitea: Any,
    tmp_path: Path,
    harness_factory: Any = None,
    critic_factory: Any = None,
    workflows_dir: Any = None,
) -> Any:
    """A `Reconcile` wired to the local bare origins, with no retry backoff."""
    from fleet.harness.fake import FakeHarness
    from fleet.reconcile import Reconcile

    if hasattr(gitea, "bot_login"):
        gitea.bot_login = cfg.gitea.bot_login

    if hasattr(gitea, "head_for_branch"):

        def actual_head(repo: str, branch: str) -> str | None:
            origin = tmp_path / "origins" / f"{repo}.git"
            if not origin.is_dir():
                return None
            try:
                return git("rev-parse", "--verify", f"refs/heads/{branch}", cwd=origin).strip()
            except AssertionError:
                return None

        gitea.head_for_branch = actual_head

    original_factory = harness_factory or (lambda attempt: FakeHarness([("exit", "done", "nothing to do")]))

    def planned_factory(attempt):
        return with_acceptance_plan(original_factory(attempt), store, attempt)

    return Reconcile(
        store,
        cfg,
        gitea=gitea,
        node=cfg.node.name,
        origin_for=origin_for(tmp_path),
        harness_factory=planned_factory,
        critic_factory=critic_factory or (lambda attempt, pod: critic_harness("advisory", "no critic wired")),
        workflows_dir=workflows_dir,
        retry_backoff=0,
    )


def critic_harness(verdict: str = "approved", reasons: str = "Fixes the reported issue; the test asserts it.") -> Any:
    """A scripted critic pod: reasons, then the single verdict line."""
    from fleet.harness.fake import FakeHarness

    return FakeHarness([("exit", "done", f"{reasons}\n\nVERDICT: {verdict}")])


def fixing_harness(*, message: str = "fix the thing", evidence: tuple[str, ...] = ("tests-red-green",)) -> Any:
    """A harness that does the smallest believable good job: edit, commit, evidence."""
    from fleet.harness.fake import FakeHarness

    steps: list[tuple[Any, ...]] = [
        ("touch", "src/thing.py", "VALUE = 2\n"),
        ("commit", message),
        ("tokens", 1000, 250),
    ]
    steps += [("evidence", name, True, f"/tmp/{name}.txt") for name in evidence]
    steps.append(("exit", "done", "changed the constant"))
    return FakeHarness(steps)


def with_acceptance_plan(harness, store, attempt):
    # The scripted implementer now obeys the same pre-commit contract as a
    # real pod, through the real tool handler. Regression/build evidence
    # remains entirely the caller's script; a plan cannot supply it.
    original_run = harness.run

    @wraps(original_run)
    async def run_with_plan(**kwargs):
        from fleet.mcp_tools import HANDLERS, ToolContext

        policy = await store.get_policy(attempt.id)
        if "task.plan" in policy.tools:
            ctx = ToolContext(store=store, attempt_id=attempt.id, workdir=kwargs["workdir"], handlers=HANDLERS)
            await ctx.call(
                "task.plan",
                {
                    "expected_behavior": "The reported constant is corrected to VALUE = 2.",
                    "reproduction": "Read src/thing.py; VALUE is currently 1.",
                    "checks": ["Run the scripted regression checks"],
                    "scope": ["src/thing.py"],
                    "risks": "Preserve fenced paths and unrelated behavior.",
                },
            )
        return await original_run(**kwargs)

    harness.run = run_with_plan
    return harness
