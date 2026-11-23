"""Sentinel tests (spec §4).

The fake harness drives the sentinel's real hooks, so these exercise the actual
workspace, the actual git, and the actual ledger — only the model is missing.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from wp2_support import REPO, git, make_attempt, make_config, make_origin, origin_for, seed_model

from fleet import sentinel as sentinel_mod
from fleet.failure import fingerprint
from fleet.gitea import FakeGitea
from fleet.harness.fake import FakeHarness
from fleet.lease import Lease
from fleet.model import EventKind, FailureClass, ModelRef, Outcome, Policy, State, Tier
from fleet.sentinel import (
    ASKED_IN_PROSE_REASON,
    INTERRUPT_SHUTDOWN_REASON,
    REASON_HEAD_CHARS,
    REASONING_ONLY_REASON,
    TTL_ANSWER_BY,
    WORKSPACE_NAME_RE,
    FenceViolation,
    Sentinel,
    branch_name,
    failure_reason,
    is_fenced,
    prune_workspaces,
    stage_reason,
    strip_closes,
)

# --------------------------------------------------------------------- units


@pytest.mark.parametrize(
    "text,expected",
    [
        ("fixes #12", "refs #12"),
        ("Fix #7 in the parser", "refs #7 in the parser"),
        ("closed #3", "refs #3"),
        ("This resolves #99, finally", "This refs #99, finally"),
        ("CLOSES #1 and fixed #2", "refs #1 and refs #2"),
        ("refs #5", "refs #5"),
        ("prefixes #5", "prefixes #5"),
        ("", ""),
        # Forms Gitea's own close keywords honour that this pattern used to miss.
        # Each one is an issue Gitea would close on merge behind fleet's back.
        ("Fixes: #12", "refs: #12"),
        ("Fixes:#12", "refs:#12"),
        ("closes cornerstone/corner#13", "refs cornerstone/corner#13"),
        ("closing #4", "refs #4"),
        ("fixing #4", "refs #4"),
        ("resolving #4", "refs #4"),
        (
            "closes https://git.example.internal/cornerstone/corner/issues/12",
            "refs https://git.example.internal/cornerstone/corner/issues/12",
        ),
        # And forms it must still leave alone.
        ("suffixes #5", "suffixes #5"),
        ("fixed-width table for #5", "fixed-width table for #5"),
    ],
)
def test_strip_closes(text: str, expected: str) -> None:
    assert strip_closes(text) == expected


@pytest.mark.parametrize(
    "path,fenced",
    [
        (".env", True),
        (".env.local", True),
        ("client/.env.production", True),
        ("onto/migrations/029_x.sql", True),
        (".gitea/workflows/ci.yml", True),
        ("fleet/anything.py", True),
        ("src/thing.py", False),
        ("docs/env-notes.md", False),
        # Fences are root-anchored (#102): the control-plane fence `fleet/`
        # must not reach the fleet repo's own sources.
        ("src/fleet/sandbox.py", False),
        ("tests/test_sentinel.py", False),
        ("vendor/.gitea/workflows/ci.yml", False),
    ],
)
def test_is_fenced(path: str, fenced: bool) -> None:
    fences = [".env*", "onto/migrations/", ".gitea/workflows/", "fleet/"]
    assert is_fenced(path, fences) is fenced


def test_prune_workspaces_keeps_newest_three(tmp_path: Path) -> None:
    """Names are `<run>.<n>` now, and everything must be past `min_age_s` to be
    eligible at all — a young directory may still be a running pod."""
    root = tmp_path / "work"
    root.mkdir()
    now = time.time()
    for i in range(6):
        d = root / f"ws{i}.1"
        d.mkdir()
        # Older index == older mtime, and all of them well past min_age_s.
        stamp = now - (7200 - i * 60)
        os.utime(d, (stamp, stamp))
    removed = prune_workspaces(root, keep=3, max_age_s=10_000, min_age_s=1800)
    assert sorted(p.name for p in removed) == ["ws0.1", "ws1.1", "ws2.1"]
    assert sorted(p.name for p in root.iterdir()) == ["ws3.1", "ws4.1", "ws5.1"]


def test_prune_workspaces_protects_and_ages_out(tmp_path: Path) -> None:
    root = tmp_path / "work"
    root.mkdir()
    live = root / "live.1"
    live.mkdir()
    old = root / "old.1"
    old.mkdir()
    stale = time.time() - 3 * 3600
    os.utime(old, (stale, stale))
    os.utime(live, (stale, stale))
    removed = prune_workspaces(root, keep=5, max_age_s=1, min_age_s=1800, protect=[live])
    assert removed == [old]
    assert live.exists()


# ------------------------------------------------------------------ fixtures


@pytest.fixture
async def sentinel_env(store, tmp_path):
    """A store with a leased attempt, a bare origin, and a sentinel wired to both."""
    make_origin(tmp_path)
    cfg = make_config(tmp_path)
    model = await seed_model(store)
    gitea = FakeGitea()
    gitea.seed_issue(REPO, 1, "Dead package report button", body="It does nothing.", labels=["bug"])
    lease = Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s)
    sentinel = Sentinel(store, cfg, lease=lease, gitea=gitea, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)
    leased = await lease.acquire(attempt, model=model, ctx_reserve=2000, state=State.RUNNING)
    return {
        "cfg": cfg,
        "store": store,
        "gitea": gitea,
        "lease": lease,
        "sentinel": sentinel,
        "run": run,
        "attempt": leased,
        "model": model,
        "origin": tmp_path / "origins" / f"{REPO}.git",
    }


# ------------------------------------------------------------------- the loop


@pytest.mark.parametrize("policy_wall", [None, 45])
async def test_workflow_budget_reaches_harness_and_preserves_policy_override(sentinel_env, policy_wall):
    from fleet.workflow import WorkflowBudget

    env = sentinel_env
    await env["store"].set_policy(env["attempt"].id, Policy(wall_s=policy_wall))
    seen = []

    class BudgetHarness(FakeHarness):
        async def run(self, **kwargs):
            seen.append(kwargs["limits"])
            return await super().run(**kwargs)

    await env["sentinel"].run_attempt(
        env["run"], env["attempt"], model=env["model"],
        harness=BudgetHarness([("exit", "done", "")]), budget=WorkflowBudget(wall_s=10800),
    )
    assert seen[0].wall_s == (policy_wall or 10800)
    assert seen[0].tokens == env["cfg"].budgets.per_run.tokens
    assert env["sentinel"]._limits == seen[0], "watchdog and harness enforce the same budget"


async def test_happy_path_commits_and_records_evidence(sentinel_env) -> None:
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness(
        [
            ("touch", "src/thing.py", "VALUE = 2\n"),
            ("commit", "fix the thing, fixes #1"),
            ("evidence", "tests-red-green", True, "/tmp/report.txt"),
            ("tokens", 1200, 300),
            ("exit", "done", "changed the constant"),
        ]
    )
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    assert result.outcome is Outcome.DONE
    assert result.failure_class is None
    assert result.commits == 1
    assert result.evidence == ["tests-red-green"]

    # The commit message reached git with `closes` already neutralised.
    subject = git("log", "-1", "--format=%s", cwd=result.workspace)
    assert "refs #1" in subject and "fixes #1" not in subject

    # Tokens went on the ledger once, through the hook.
    attempt = await sentinel_env["store"].get_attempt(sentinel_env["attempt"].id)
    assert (attempt.tokens_in, attempt.tokens_out) == (1200, 300)

    kinds = [e.kind for e in await sentinel_env["store"].list_events(attempt_id=attempt.id, limit=50)]
    assert EventKind.EVIDENCE in kinds


async def test_context_pack_carries_issue_route_and_prior_attempts(sentinel_env) -> None:
    store = sentinel_env["store"]
    gitea: FakeGitea = sentinel_env["gitea"]
    await gitea.comment(REPO, 1, "It broke after the 08-19 deploy.")
    run = sentinel_env["run"]
    # A prior attempt to summarise.
    prior = await store.create_attempt(run.id, 2, branch="fix/issue-1-other", node="test-node")
    await store.update_attempt_state(prior.id, State.PARKED, outcome="error", reason="ran out of ideas")
    route = await store.upsert_route(
        {
            "repo": REPO,
            "issue": 1,
            "labels_seen": ["bug"],
            "workflow": "bugfix",
            "change_class": "code-shaped",
            "risk": [],
            "owner": "agent",
            "required_evidence": ["tests-red-green"],
            "decided_by": "triage:rules",
        }
    )
    attempt = await store.create_attempt(run.id, 3, branch="fix/issue-1-ctx", node="test-node")
    s: Sentinel = sentinel_env["sentinel"]
    s._attempt_id = attempt.id  # noqa: SLF001 - the pack is written before run_attempt in this test
    ws = await s.provision(run, attempt, branch="fix/issue-1-ctx")
    path = await s.write_context_pack(run, attempt, ws, route=route)
    text = path.read_text()
    assert "Dead package report button" in text
    assert "It broke after the 08-19 deploy." in text
    assert "tests-red-green" in text
    assert "attempt 2" in text and "ran out of ideas" in text
    assert ".env*" in text  # the fences are stated to the agent


# The exact file a real dsh 0.1.x reads — verified end to end on the fleet CT
# against a live vLLM endpoint (cornerstone/fleet#18). Every top-level key is a
# *plugin id*; the flat `model`/`provider`/`permission_mode`/`mcpServers` shape
# this used to write matched no plugin, so dsh discarded the whole file, fell
# through to its shipped `deepseek-official` route and died on MISSING_CREDENTIAL
# before the pod touched the repo. This dict is the contract.
GOLDEN_SETTINGS = {
    "llm-pi-ai": {
        "providers": {
            "fleet-qwen3-8-27b-fp8": {
                "apiKeyEnv": "FLEET_MODEL_API_KEY",
                "api": "openai-completions",
                "baseURL": "http://10.0.3.31:8001/v1",
                "streamIdleTimeoutMs": 1_800_000,
                "compat": {"supportsDeveloperRole": False, "maxTokensField": "max_tokens"},
                # Two keys, and only the provider-level one decides anything:
                # `reasoning` becomes dsh's `defaultEffort`, while the per-model
                # `reasoningEfforts` merely declares what is on offer. With
                # neither, the surface offers the provider's default — `xhigh`.
                "reasoning": "medium",
                # `harness.effort_levels`, not all of dsh's THINKING_LEVELS. The
                # selected level has to appear here or dsh dies at boot with
                # UNSUPPORTED_REASONING_EFFORT — and a level the *endpoint* does
                # not honour 400s on the first call, which is why the list stops
                # at what vLLM/Qwen3.8 answers to.
                "models": [
                    {
                        "id": "Qwen3.8-27B-FP8",
                        "input": ["text"],
                        "reasoningEfforts": {"low": "low", "medium": "medium", "xhigh": "xhigh"},
                    }
                ],
            }
        }
    },
    "agent-default-model": {"provider": "fleet-qwen3-8-27b-fp8", "model": "Qwen3.8-27B-FP8"},
}


async def test_dsh_home_writes_the_shape_a_real_dsh_reads(sentinel_env) -> None:
    """Byte-for-byte the verified file: served name, baseURL, compat, idle window."""
    import yaml

    s: Sentinel = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    leased_model = ModelRef(name="Qwen3.8-27B-FP8", endpoint="http://10.0.3.31:8001/v1", tier=Tier.IC)
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, leased_model)).read_text())
    assert settings == GOLDEN_SETTINGS


@pytest.mark.parametrize("caps,expected", [([], ["text"]), (["tools"], ["text"]),
                                          (["tools", "vision"], ["text", "image"])])
async def test_dsh_home_declares_verified_image_capability(sentinel_env, caps, expected) -> None:
    """Reporter images must reach read_image on vision routes, without enabling
    image requests on endpoints whose capabilities have not been verified."""
    import yaml

    s = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    model = ModelRef(name="custom-vision@a", group_name="custom-vision",
                     endpoint="http://localhost:8001/v1", tier=Tier.IC, caps=caps)
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, model)).read_text())
    route = settings["agent-default-model"]["provider"]
    entry = settings["llm-pi-ai"]["providers"][route]["models"][0]
    assert entry["input"] == expected
    assert entry["id"] == model.served_name


async def test_dsh_home_caps_reasoning_effort_at_the_configured_level(sentinel_env, tmp_path) -> None:
    """`harness.effort` is the level offered to dsh, not just a ledger label.

    With no `reasoningEfforts` the model entry takes the installed catalog's cap
    (`xhigh`), which on CT 100 bought attempts with 0-2 tool calls and
    260k-1.16M input tokens: the pod thought its budget away.
    """
    import yaml

    from fleet.sentinel import DSH_REASONING_EFFORTS_KEY, DSH_REASONING_KEY

    s: Sentinel = sentinel_env["sentinel"]
    run, attempt, model = sentinel_env["run"], sentinel_env["attempt"], sentinel_env["model"]

    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, model)).read_text())
    route = settings["agent-default-model"]["provider"]
    provider = settings["llm-pi-ai"]["providers"][route]
    # The provider-level key is the one that *selects* the level (dsh's
    # `defaultEffort`); the per-model one only declares what is offered.
    assert provider[DSH_REASONING_KEY] == "medium"
    # Exactly what the endpoint honours — and the selected level is in it.
    assert provider["models"][0][DSH_REASONING_EFFORTS_KEY] == {
        "low": "low",
        "medium": "medium",
        "xhigh": "xhigh",
    }
    assert provider[DSH_REASONING_KEY] in provider["models"][0][DSH_REASONING_EFFORTS_KEY]
    # …and it is on the attempt, so the merit ledger records what the pod ran at.
    assert (await sentinel_env["store"].get_attempt(attempt.id)).effort == "medium"

    cfg = make_config(tmp_path, harness={"ic": "dsh", "effort": "low"})
    other = Sentinel(
        sentinel_env["store"],
        cfg,
        lease=Lease(sentinel_env["store"], node="test-node", ttl_s=cfg.lease.ttl_s),
        node="test-node",
        origin_for=origin_for(tmp_path),
    )
    settings = yaml.safe_load((await other.write_dsh_home(ws, attempt, model)).read_text())
    provider = settings["llm-pi-ai"]["providers"][route]
    assert provider[DSH_REASONING_KEY] == "low"
    assert provider["models"][0][DSH_REASONING_EFFORTS_KEY] == {
        "low": "low",
        "medium": "medium",
        "xhigh": "xhigh",
    }
    assert provider[DSH_REASONING_KEY] in provider["models"][0][DSH_REASONING_EFFORTS_KEY]


async def test_no_effort_leaves_both_keys_out(sentinel_env, tmp_path) -> None:
    """The escape hatch: neither key, i.e. dsh's own default (`xhigh`)."""
    import yaml

    from fleet.sentinel import DSH_REASONING_EFFORTS_KEY, DSH_REASONING_KEY

    cfg = make_config(tmp_path, harness={"ic": "dsh", "effort": None})
    store = sentinel_env["store"]
    s = Sentinel(
        store,
        cfg,
        lease=Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s),
        node="test-node",
        origin_for=origin_for(tmp_path),
    )
    attempt = sentinel_env["attempt"]
    ws = await s.provision(sentinel_env["run"], attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, sentinel_env["model"])).read_text())
    route = settings["agent-default-model"]["provider"]
    provider = settings["llm-pi-ai"]["providers"][route]
    assert DSH_REASONING_KEY not in provider
    assert DSH_REASONING_EFFORTS_KEY not in provider["models"][0]


def test_an_effort_dsh_does_not_know_is_refused_by_config(tmp_path) -> None:
    """A bad level never reaches a pod: dsh answers it with `NO_ADAPTER`, not a message."""
    import pydantic

    from fleet.config import DEFAULT_EFFORT_LEVELS, THINKING_LEVELS

    assert set(THINKING_LEVELS) == {"off", "minimal", "low", "medium", "high", "xhigh", "max"}
    assert DEFAULT_EFFORT_LEVELS == ("low", "medium", "xhigh")  # what vLLM/Qwen3.8 honours
    with pytest.raises(pydantic.ValidationError):
        make_config(tmp_path, harness={"ic": "dsh", "effort": "ultra"})


def test_an_effort_the_endpoint_does_not_honour_is_refused_by_config(tmp_path) -> None:
    """`high` is a real dsh level and a 400 from vLLM, so it fails the load, not the pod.

    `dsh: INVALID_REQUEST: 400: {"message":"Unexpected reasoning effort high.
    Supported types are xhigh (default), medium, and low."}` — dsh validates the
    declaration, the server decides what it honours.
    """
    import pydantic

    with pytest.raises(pydantic.ValidationError, match="effort_levels"):
        make_config(tmp_path, harness={"ic": "dsh", "effort": "high"})

    # …and it is allowed the moment the endpoint is declared to honour it.
    cfg = make_config(tmp_path, harness={"ic": "dsh", "effort": "high", "effort_levels": ["high", "medium"]})
    assert cfg.harness.effort == "high"


async def test_dsh_home_writes_no_legacy_keys(sentinel_env) -> None:
    """The Claude-Code-shaped keys are gone: dsh owns none of them and ignored the file."""
    import yaml

    s: Sentinel = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, sentinel_env["model"])).read_text())
    for dead in ("model", "provider", "permission_mode", "mcpServers"):
        assert dead not in settings


# ------------------------------------------------------------------- lessons (§13b)


async def test_ending_an_attempt_with_a_summary_writes_one_lesson_event(sentinel_env) -> None:
    store = sentinel_env["store"]
    attempt = await store.stamp_attempt(sentinel_env["attempt"].id, area="report-button")
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness(
        [
            ("touch", "src/thing.py", "VALUE = 2\n"),
            ("commit", "fix the thing, fixes #1"),
            ("exit", "done", "The button needed the package installed before the handler loaded."),
        ]
    )
    result = await s.run_attempt(sentinel_env["run"], attempt, model=sentinel_env["model"], harness=harness)
    assert result.outcome is Outcome.DONE

    events = await store.list_events(attempt_id=attempt.id, kind="lesson")
    assert len(events) == 1
    assert events[0].payload["area"] == "report-button"
    assert events[0].payload["text"] == ("The button needed the package installed before the handler loaded.")


async def test_lesson_text_is_truncated_to_200_chars(sentinel_env) -> None:
    store = sentinel_env["store"]
    attempt = await store.stamp_attempt(sentinel_env["attempt"].id, area="report-button")
    long_summary = "x" * 250
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness([("exit", "done", long_summary)])
    await s.run_attempt(sentinel_env["run"], attempt, model=sentinel_env["model"], harness=harness)

    events = await store.list_events(attempt_id=attempt.id, kind="lesson")
    assert len(events) == 1
    assert events[0].payload["text"] == "x" * 200


async def test_ending_without_a_summary_writes_no_lesson(sentinel_env) -> None:
    store = sentinel_env["store"]
    attempt = await store.stamp_attempt(sentinel_env["attempt"].id, area="report-button")
    s: Sentinel = sentinel_env["sentinel"]
    # No `exit` step with a summary: the harness ended without one.
    harness = FakeHarness([("touch", "src/thing.py", "VALUE = 2\n"), ("commit", "fix it, fixes #1")])
    await s.run_attempt(sentinel_env["run"], attempt, model=sentinel_env["model"], harness=harness)

    events = await store.list_events(attempt_id=attempt.id, kind="lesson")
    assert events == []


async def test_context_pack_shows_recent_lessons_newest_first(sentinel_env) -> None:
    """The second attempt in an area sees the previous attempt's lesson."""
    store = sentinel_env["store"]
    s: Sentinel = sentinel_env["sentinel"]
    run = sentinel_env["run"]
    attempt1 = await store.stamp_attempt(sentinel_env["attempt"].id, area="report-button")

    harness = FakeHarness([("exit", "done", "first lesson: install the package first")])
    await s.run_attempt(run, attempt1, model=sentinel_env["model"], harness=harness)

    attempt2 = await store.create_attempt(
        run.id, 2, branch="fix/issue-1-lesson", node="test-node", area="report-button"
    )
    s._attempt_id = attempt2.id  # noqa: SLF001 - the pack is written before run_attempt in this test
    ws = await s.provision(run, attempt2, branch="fix/issue-1-lesson")
    text = (await s.write_context_pack(run, attempt2, ws)).read_text()

    assert "## Lessons" in text
    assert "first lesson: install the package first" in text
    assert "## Rules" in text
    assert text.index("## Lessons") < text.index("## Rules")


async def test_context_pack_omits_other_areas_and_caps_at_five_newest_first(sentinel_env) -> None:
    store = sentinel_env["store"]
    lease: Lease = sentinel_env["lease"]
    s: Sentinel = sentinel_env["sentinel"]
    run = sentinel_env["run"]
    model = sentinel_env["model"]
    attempt1 = await store.stamp_attempt(sentinel_env["attempt"].id, area="report-button")

    def done(summary: str) -> FakeHarness:
        return FakeHarness([("exit", "done", summary)])

    async def run_once(run_, attempt_, summary: str) -> None:
        leased = await lease.acquire(attempt_, model=model, state=State.RUNNING)
        await s.run_attempt(run_, leased, model=model, harness=done(summary))

    # Five lessons in the target area, plus one in a foreign area.
    for n, text in enumerate(["alpha", "beta", "gamma", "delta", "epsilon"], start=1):
        if n == 1:
            await run_once(run, attempt1, text)
        else:
            prior = await store.create_attempt(
                run.id, n, branch=f"fix/issue-1-l{n}", node="test-node", area="report-button"
            )
            await run_once(run, prior, text)
    other_run = await store.create_run("other/repo", 9, "bugfix", title="other area")
    other = await store.create_attempt(other_run.id, 1, branch="fix/issue-9-other", node="test-node")
    other = await store.stamp_attempt(other.id, area="other-area")
    await run_once(other_run, other, "foreign lesson")

    attempt6 = await store.create_attempt(run.id, 6, branch="fix/issue-1-l6", node="test-node")
    s._attempt_id = attempt6.id  # noqa: SLF001
    ws = await s.provision(run, attempt6, branch="fix/issue-1-l6")
    text = (await s.write_context_pack(run, attempt6, ws)).read_text()
    assert "## Lessons" not in text  # attempt 6 has no area yet

    attempt7 = await store.create_attempt(run.id, 7, branch="fix/issue-1-l7", node="test-node", area="report-button")
    s._attempt_id = attempt7.id  # noqa: SLF001
    ws = await s.provision(run, attempt7, branch="fix/issue-1-l7")
    text = (await s.write_context_pack(run, attempt7, ws)).read_text()

    heading = "## Lessons (area `report-button`, most recent first)"
    assert heading in text
    lessons = text.split(heading, 1)[1].strip().split("\n\n", 1)[0]
    assert ["- " + t for t in ["epsilon", "delta", "gamma", "beta", "alpha"]] == [
        line for line in lessons.splitlines() if line
    ]
    assert "foreign lesson" not in text
    assert "beta" not in lessons.split("- alpha")[1]  # nothing beyond the five


async def test_list_recent_lessons_is_scoped_to_area_and_repo(store) -> None:
    run_a = await store.create_run(REPO, 1, "bugfix", title="a")
    run_b = await store.create_run("other/repo", 2, "bugfix", title="b")
    a1 = await store.create_attempt(run_a.id, 1, branch="fix/issue-1-a1", area="api")
    a2 = await store.create_attempt(run_a.id, 2, branch="fix/issue-1-a2", area="web")
    b1 = await store.create_attempt(run_b.id, 1, branch="fix/issue-2-b1", area="api")
    for attempt, text in [(a1, "from a1"), (a2, "from a2"), (b1, "from b1")]:
        await store.add_event(attempt.id, "lesson", {"area": attempt.area, "text": text, "attempt": attempt.id})

    assert [e.payload["text"] for e in await store.list_recent_lessons("api", REPO)] == ["from a1"]
    assert [e.payload["text"] for e in await store.list_recent_lessons("api", "other/repo")] == ["from b1"]
    assert await store.list_recent_lessons("ui", REPO) == []
    assert await store.list_recent_lessons(None, REPO) == []  # no area matches nothing


async def test_declined_attempts_still_record_their_lesson(sentinel_env) -> None:
    store = sentinel_env["store"]
    attempt = await store.stamp_attempt(sentinel_env["attempt"].id, area="report-button")
    s: Sentinel = sentinel_env["sentinel"]
    # Eject drives the declined-reason branch of `_finish`; the harness still
    # returns a DECLINED result carrying its own summary.
    harness = FakeHarness([("eject", "the issue is about a fenced path")])
    result = await s.run_attempt(sentinel_env["run"], attempt, model=sentinel_env["model"], harness=harness)
    assert result.outcome is Outcome.DECLINED

    events = await store.list_events(attempt_id=attempt.id, kind="lesson")
    assert len(events) == 1
    assert events[0].payload["text"] == "the issue is about a fenced path"


async def test_dsh_home_uses_the_lease_model_not_config(sentinel_env) -> None:
    """A pod is told which model to use by its lease; config's name never reaches it."""
    import yaml

    s: Sentinel = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    leased_model = ModelRef(name="Qwen3.8-27B-FP8", endpoint="http://10.0.3.31:8001/v1", tier=Tier.IC)
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, leased_model)).read_text())
    route = settings["agent-default-model"]["provider"]
    assert settings["agent-default-model"]["model"] == "Qwen3.8-27B-FP8" != s.cfg.models.ic
    assert settings["llm-pi-ai"]["providers"][route]["baseURL"] == "http://10.0.3.31:8001/v1"


async def test_dsh_home_writes_the_served_name_for_a_deployment_row(sentinel_env) -> None:
    """dsh sends this value to the endpoint, so it must be what vLLM answers to."""
    import yaml

    s: Sentinel = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    leased_model = ModelRef(
        name="Qwen3.8-27B-FP8@a",
        group_name="Qwen3.8-27B-FP8",
        endpoint="http://10.0.3.31:8001/v1",
        tier=Tier.IC,
    )
    ws = await s.provision(run, attempt, branch=attempt.branch)
    settings = yaml.safe_load((await s.write_dsh_home(ws, attempt, leased_model)).read_text())
    assert settings == GOLDEN_SETTINGS  # `…@a` is a fleet row key; the endpoint 404s on it


async def test_dsh_home_writes_the_mcp_client_insert_patch(sentinel_env) -> None:
    """fleet-mcp arrives as a `dsh-mcp-client` instance in an `insert:`-wrapped patch."""
    import yaml

    from fleet.sentinel import CORDIS_PATCH_NAME, MCP_CLIENT_PACKAGE, MCP_INSTANCE_ID, mcp_command, profile_dir

    s: Sentinel = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    await s.write_dsh_home(ws, attempt, sentinel_env["model"])

    patch_path = profile_dir(ws.dsh_home) / CORDIS_PATCH_NAME
    patch = yaml.safe_load(patch_path.read_text())
    # A bare {id, name, config} is rejected by cordis ("entry not found"): a new
    # plugin instance has to arrive through `insert: EntryOptions[]`.
    assert isinstance(patch, list)
    entries = [e for op in patch for e in op.get("insert", [])]
    entry = next(e for e in entries if e["id"] == MCP_INSTANCE_ID)
    assert entry["name"] == MCP_CLIENT_PACKAGE
    assert entry["config"]["serverName"] == "fleet"
    assert [entry["config"]["command"], *entry["config"]["args"]] == mcp_command()
    assert entry["config"]["env"]["FLEET_ATTEMPT_ID"] == attempt.id
    assert entry["config"]["env"]["FLEET_WORKDIR"] == str(ws.path)


async def test_dsh_home_patch_keeps_template_ops_and_does_not_duplicate(sentinel_env) -> None:
    """A continued attempt rewrites its own entry; anything the template declared survives."""
    import yaml

    from fleet.sentinel import CORDIS_PATCH_NAME, MCP_INSTANCE_ID, profile_dir

    s: Sentinel = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    patch_path = profile_dir(ws.dsh_home) / CORDIS_PATCH_NAME
    patch_path.parent.mkdir(parents=True, exist_ok=True)
    patch_path.write_text(yaml.safe_dump([{"insert": [{"id": "other", "name": "@x/y"}]}]), encoding="utf-8")

    await s.write_dsh_home(ws, attempt, sentinel_env["model"])
    await s.write_dsh_home(ws, attempt, sentinel_env["model"])

    entries = [e for op in yaml.safe_load(patch_path.read_text()) for e in op.get("insert", [])]
    assert [e["id"] for e in entries].count(MCP_INSTANCE_ID) == 1
    assert any(e["id"] == "other" for e in entries)


@pytest.mark.parametrize("profile", ["headless", "web"])
async def test_headless_subagents_must_return_before_the_parent_can_finish(sentinel_env, profile):
    """Background children were killed when the one-shot conductor said it would wait."""
    import yaml

    from fleet.sentinel import CORDIS_PATCH_NAME, profile_dir

    s = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    path = profile_dir(ws.dsh_home, profile) / CORDIS_PATCH_NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    existing = {"id": "tool-subagent", "config": {"maxDepth": 1, "enableRunInBackground": True}}
    path.write_text(yaml.safe_dump([existing]))
    for _ in range(2):
        await s.write_dsh_home(ws, attempt, sentinel_env["model"], profile=profile)
    ops = yaml.safe_load(path.read_text())
    if profile == "headless":
        for name in ("tool-subagent", "tool-subagent-fork"):
            matching = [op for op in ops if op.get("id") == name]
            assert len(matching) == 1
            assert matching[0]["config"]["enableRunInBackground"] is False
            # Cordis replaces an entry's config; it does not merge the bundle's
            # provider into this override. Omitting it fails before any model call.
            fork = name.endswith("-fork")
            assert matching[0]["config"]["provider"] == ("fork" if fork else "spawn")
            assert matching[0]["config"]["toolName"] == ("subagent_fork" if fork else "subagent")
        assert next(op for op in ops if op.get("id") == "tool-subagent")["config"]["maxDepth"] == 1
    else:
        assert existing in ops
        assert not any(op.get("id") == "tool-subagent-fork" for op in ops)


@pytest.mark.parametrize("allow_subagents", [False, True])
async def test_harness_delegation_policy_reaches_the_native_tools(sentinel_env, allow_subagents):
    """Disabling delegation must remove both native tools, not rely on a prompt."""
    import yaml

    from fleet.sentinel import CORDIS_PATCH_NAME, profile_dir

    s = sentinel_env["sentinel"]
    harness = FakeHarness([("exit", "done", "review completed")])
    harness.allow_subagents = allow_subagents
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness,
        read_only=True,
    )
    assert result.outcome == Outcome.DONE, result.reason
    path = profile_dir(s.workspace.dsh_home, "headless") / CORDIS_PATCH_NAME
    ops = yaml.safe_load(path.read_text())
    for identity in ("tool-subagent", "tool-subagent-fork"):
        op = next(op for op in ops if op.get("id") == identity)
        assert bool(op.get("disabled", False)) is (not allow_subagents)
        assert op["config"]["enableRunInBackground"] is False


async def test_dsh_home_copies_the_template_profile(store, tmp_path) -> None:
    """Plugin bundles are provisioning: a pod gets a *copy*, never the shared home."""
    from fleet.sentinel import DSH_PROFILE, profile_dir

    make_origin(tmp_path)
    template = tmp_path / "dsh-home-template"
    (template / "profiles" / DSH_PROFILE / "node_modules").mkdir(parents=True)
    (template / "profiles" / DSH_PROFILE / "cordis.yml").write_text("plugins: []\n", encoding="utf-8")
    # A template boot/smoke can leave session history. Copying it would bill
    # previous model calls as part of every newly provisioned attempt.
    (template / "sessions").mkdir()
    (template / "sessions" / "stale.jsonl").write_text(
        '{"type":"assistant/message","data":{"usage":{"inputTokens":100,"outputTokens":10}}}\n'
    )
    cfg = make_config(tmp_path, harness={"ic": "fake", "dsh": {"template_home": str(template)}})
    model = await seed_model(store)
    sentinel = Sentinel(store, cfg, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)
    ws = await sentinel.provision(run, attempt, branch=attempt.branch)
    await sentinel.write_dsh_home(ws, attempt, ModelRef(name=model.name, endpoint=model.endpoint))
    from fleet.harness.dsh import UsageMeter

    assert UsageMeter().read(ws.dsh_home) == (0, 0, 0)
    assert (template / "sessions" / "stale.jsonl").is_file()

    assert (profile_dir(ws.dsh_home) / "cordis.yml").read_text() == "plugins: []\n"
    assert (ws.dsh_home / "settings.yaml").exists()
    assert not (template / "settings.yaml").exists()  # the template stays the sentinel's read-only ground


@pytest.mark.parametrize(
    "make,present",
    [
        (lambda root: (root / "node_modules" / "@deepseek-ai" / "dsh-mcp-client").mkdir(parents=True), True),
        (
            lambda root: (root / "package.json").write_text(
                '{"dependencies": {"@deepseek-ai/dsh-mcp-client": "^0.1.0"}}', encoding="utf-8"
            ),
            True,
        ),
        (lambda root: (root / "package.json").write_text('{"dependencies": {}}', encoding="utf-8"), False),
        (lambda root: (root / "cordis.yml").write_text("plugins: []\n", encoding="utf-8"), False),
        (lambda root: None, False),
    ],
)
def test_has_mcp_client_plugin(tmp_path: Path, make, present: bool) -> None:
    """`dsh plugin add` installs it as a plain dependency: package.json/node_modules, never cordis.yml."""
    from fleet.sentinel import DSH_PROFILE, has_mcp_client_plugin

    root = tmp_path / "profiles" / DSH_PROFILE
    root.mkdir(parents=True)
    make(root)
    assert has_mcp_client_plugin(tmp_path) is present


async def test_missing_mcp_client_plugin_is_a_harness_failure(sentinel_env, tmp_path) -> None:
    """A pod with no fleet-mcp cannot commit, ask or eject — fail before spending the budget."""
    s: Sentinel = sentinel_env["sentinel"]
    s.cfg.harness.dsh.template_home = str(tmp_path / "no-such-template")
    harness = FakeHarness([("exit", "done", "should never run")])
    harness.name = "dsh"  # the gate is only armed for a real dsh pod

    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    assert result.outcome is Outcome.ERROR
    # `harness`, not `task`: this never consumes an attempt.
    assert result.failure_class is FailureClass.HARNESS
    assert "dsh-mcp-client" in result.reason or "template home" in result.reason
    assert "plugin --profile headless add" in result.reason or "bootstrap-ct.sh" in result.reason


async def test_push_strips_closes_on_the_remote(sentinel_env) -> None:
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness(
        [
            ("touch", "src/thing.py", "VALUE = 3\n"),
            ("commit", "fix the thing"),
            ("touch", "src/other.py", "OTHER = 1\n"),
            ("commit", "second commit, closes #1"),
            ("push",),
            ("exit", "done", "pushed"),
        ]
    )
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    assert result.pushed is True
    messages = git("log", "--format=%B", f"origin/{result.branch}", cwd=result.workspace)
    assert "refs #1" in messages
    assert "closes #1" not in messages.lower()
    push_events = await sentinel_env["store"].list_events(
        attempt_id=sentinel_env["attempt"].id, kind=EventKind.PUSH, limit=10
    )
    assert push_events


async def test_continues_an_existing_branch(store, tmp_path) -> None:
    run_branch = "fix/issue-1-dead-package-report-button"
    make_origin(tmp_path, branch=run_branch)
    cfg = make_config(tmp_path)
    model = await seed_model(store)
    lease = Lease(store, node="test-node", ttl_s=cfg.lease.ttl_s)
    s = Sentinel(store, cfg, lease=lease, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store, branch=run_branch)
    leased = await lease.acquire(attempt, model=model, state=State.RUNNING)
    result = await s.run_attempt(run, leased, model=model, harness=FakeHarness([("exit", "done", "")]))
    assert s.workspace is not None and s.workspace.continued is True
    assert (result.workspace / "src" / "earlier.py").exists()


async def test_fence_trip_raises_and_second_trip_declines(sentinel_env) -> None:
    s: Sentinel = sentinel_env["sentinel"]

    class Fencer:
        name = "fencer"

        def attach(self, hooks):
            self.hooks = hooks

        async def run(self, *, workdir, task_path, dsh_home, model, mcp_cmd, limits, on_heartbeat):
            from fleet.harness.base import HarnessResult

            (workdir / ".env").write_text("SECRET=1\n", encoding="utf-8")
            for _ in range(2):
                with pytest.raises(FenceViolation):
                    await self.hooks.commit("sneak in a secret")
            return HarnessResult(outcome=Outcome.DONE, exit_code=0)

    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=Fencer()
    )
    assert result.outcome is Outcome.DECLINED
    assert "forbidden_path" in result.reason
    denied = [
        e
        for e in await sentinel_env["store"].list_events(attempt_id=sentinel_env["attempt"].id, limit=50)
        if e.payload.get("error") == "forbidden_path"
    ]
    assert len(denied) == 2


async def test_harness_session_log_is_persisted(sentinel_env) -> None:
    """Issue 13 — a transcript path on the harness result lands in the ledger."""
    s: Sentinel = sentinel_env["sentinel"]
    store = sentinel_env["store"]
    attempt = sentinel_env["attempt"]

    class TranscriptHarness:
        name = "transcript"

        def __init__(self):
            self.log: Path | None = None

        def attach(self, hooks):
            self.hooks = hooks

        async def run(self, *, workdir, task_path, dsh_home, model, mcp_cmd, limits, on_heartbeat):
            from fleet.harness.base import HarnessResult

            self.log = workdir / "session.jsonl"
            self.log.write_text('{"role": "assistant", "text": "hello"}\n', encoding="utf-8")
            (workdir / "src/thing.py").parent.mkdir(parents=True, exist_ok=True)
            (workdir / "src/thing.py").write_text("VALUE = 2\n", encoding="utf-8")
            await self.hooks.commit("make it done")
            return HarnessResult(outcome=Outcome.DONE, exit_code=0, summary="done", session_log=str(self.log))

    harness = TranscriptHarness()
    result = await s.run_attempt(sentinel_env["run"], attempt, model=sentinel_env["model"], harness=harness)
    assert result.outcome is Outcome.DONE
    assert result.session_log == str(harness.log)
    # The ledger kept the path so the TUI's `t` key can tail it later.
    assert (await store.get_attempt(attempt.id)).session_log == str(harness.log)


async def test_harness_without_session_log_leaves_the_column_blank(sentinel_env) -> None:
    """Issue 13 — no transcript on the result means a NULL column, not a crash."""
    s: Sentinel = sentinel_env["sentinel"]
    store = sentinel_env["store"]
    attempt = sentinel_env["attempt"]
    result = await s.run_attempt(
        sentinel_env["run"],
        attempt,
        model=sentinel_env["model"],
        harness=FakeHarness(
            [("touch", "src/thing.py", "VALUE = 2\n"), ("commit", "done"), ("exit", "done", "no transcript")]
        ),
    )
    assert result.outcome is Outcome.DONE
    assert result.session_log is None
    assert (await store.get_attempt(attempt.id)).session_log is None


async def test_wall_budget_is_a_task_failure(sentinel_env) -> None:
    store = sentinel_env["store"]
    await store.set_policy(sentinel_env["attempt"].id, Policy(wall_s=1, stall_s=600))
    s: Sentinel = sentinel_env["sentinel"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("sleep", 30.0)]),
    )
    assert result.outcome is Outcome.ERROR
    assert result.failure_class is FailureClass.TASK
    assert "wall clock" in result.reason


@pytest.mark.parametrize("elapsed_s,expected", [(31 * 60, Outcome.DONE), (4 * 3600 + 1, Outcome.ERROR)])
async def test_open_design_wall_budget_allows_long_active_turns(sentinel_env, elapsed_s, expected):
    """A design turn doing useful work must survive the old 30-minute cutoff."""
    from fleet.workflow import load_workflows

    env = sentinel_env
    sentinel = env["sentinel"]
    workflow = load_workflows(Path(__file__).parents[1] / "workflows", env["cfg"])["open-design"]

    class LongDesignHarness(FakeHarness):
        async def run(self, **kwargs):
            # Age only the wall clock; recent activity rules out a stall kill.
            sentinel._started -= elapsed_s
            await asyncio.sleep(sentinel_mod.WATCHDOG_INTERVAL_S * 3)
            return await super().run(**kwargs)

    result = await sentinel.run_attempt(
        env["run"], env["attempt"], model=env["model"],
        harness=LongDesignHarness([
            ("touch", "index.html", "<h1>Design completed</h1>"),
            ("commit", "Create the design"),
            ("exit", "done", "design completed"),
        ]), budget=workflow.pod_budget,
    )
    assert result.outcome is expected
    if expected is Outcome.ERROR:
        assert result.failure_class is FailureClass.TASK
        assert result.reason == "wall clock exceeded: 14400s"
    else:
        assert result.failure_class is None


async def test_stall_is_a_harness_failure(sentinel_env) -> None:
    store = sentinel_env["store"]
    await store.set_policy(sentinel_env["attempt"].id, Policy(stall_s=1, wall_s=600))
    s: Sentinel = sentinel_env["sentinel"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("sleep", 30.0)]),
    )
    assert result.failure_class is FailureClass.HARNESS
    assert "no activity" in result.reason


async def test_a_pod_waiting_on_an_answer_is_not_stalled(sentinel_env, monkeypatch) -> None:
    """cornerstone/fleet#300: production `ask` goes through the MCP server, whose
    `await_answer` loop parks the attempt in `needs_answer` and writes nothing the
    stall clock can see. 102 of 104 stall kills on 2026-09-11 were pods fifteen
    minutes into waiting for a human. The ledger state is the signal: while it
    reads `needs_answer` the clock is held."""
    monkeypatch.setattr(sentinel_mod, "POLICY_POLL_S", 0.1)
    store = sentinel_env["store"]
    attempt_id = sentinel_env["attempt"].id
    await store.set_policy(attempt_id, Policy(stall_s=1, wall_s=600))
    s: Sentinel = sentinel_env["sentinel"]

    async def wait_like_the_mcp_ask_path() -> None:
        await asyncio.sleep(0.3)
        await store.update_attempt_state(attempt_id, State.NEEDS_ANSWER)
        await asyncio.sleep(2.2)  # more than twice stall_s with no activity
        await store.update_attempt_state(attempt_id, State.RUNNING)

    waiting = asyncio.create_task(wait_like_the_mcp_ask_path())
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness(
            [
                ("sleep", 3.0),
                ("touch", "src/thing.py", "VALUE = 5\n"),
                ("commit", "use the answer"),
                ("exit", "done", "waited for the answer"),
            ]
        ),
    )
    await waiting
    assert result.outcome is Outcome.DONE, result.reason
    assert "no activity" not in (result.reason or "")


async def test_infra_exception_classifies_as_infra(sentinel_env) -> None:
    s: Sentinel = sentinel_env["sentinel"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("raise", ConnectionError, "connection refused")]),
    )
    assert result.failure_class is FailureClass.INFRA
    assert result.fingerprint()


async def test_a_workspace_failure_is_infra_and_never_an_empty_reason(sentinel_env, monkeypatch) -> None:
    """The workspace is ground the sentinel lays, not work the attempt did — a
    clone that could not happen or a directory that raced another process is the
    world breaking, whatever the exception type. And a failure that captured no
    text still gets a verdict: an empty `reason` is an empty panel row and a
    fingerprint shared with every other empty failure."""
    store = sentinel_env["store"]
    s: Sentinel = sentinel_env["sentinel"]

    async def boom(*_a, **_kw):
        raise RuntimeError("")  # says nothing at all

    monkeypatch.setattr(s, "provision", boom)
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("exit", "done", "")]),
    )
    assert result.failure_class is FailureClass.INFRA
    assert result.reason == "workspace infra: RuntimeError"
    assert result.fingerprint()
    failure = (await store.list_events(sentinel_env["attempt"].id, kind=EventKind.FAILURE, limit=5))[0]
    assert failure.payload["reason"] == result.reason
    assert failure.payload["stage"] == "workspace"


def test_stage_reason_is_short_stable_and_never_empty() -> None:
    assert stage_reason("workspace", FailureClass.INFRA, exit_code=128) == "workspace infra rc=128"
    assert stage_reason("harness", FailureClass.HARNESS, exit_code=1, detail="no output") == (
        "harness rc=1: no output"  # the class is not repeated when it is the stage
    )
    assert stage_reason("", None) == "unclassified failure"
    assert stage_reason("sandbox", FailureClass.INFRA, detail="   ") == "sandbox infra"


async def test_no_changes_is_a_task_failure(sentinel_env) -> None:
    """A run that happened, said what it found, and changed nothing."""
    s: Sentinel = sentinel_env["sentinel"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("tokens", 500, 100), ("exit", "done", "I could not reproduce the report")]),
    )
    assert result.failure_class is FailureClass.TASK
    assert result.commits == 0
    assert result.reason == "no changes produced: I could not reproduce the report"


@pytest.mark.parametrize(
    "summary",
    [
        "",
        "   \n ",
        "dsh: reasoning: I'll start by reading through CONTEXT.md",
        "dsh: reasoning: first the issue\ndsh: reasoning: then the code",
        "<think>the bug is probably in queue.py, let me look</think>",
    ],
)
async def test_a_turn_that_only_ever_thought_is_the_models_failure(sentinel_env, summary: str) -> None:
    """cornerstone/fleet#76: 24 of 28 parked attempts were `task` failures whose
    `reason` was the tail of a think stream — "dsh: reasoning: I'll start by
    reading through CONTEXT.md". No tool call, no commit, nothing said to a
    human: nothing about the *task* was ever tested, so the task cannot be the
    thing that failed."""
    s: Sentinel = sentinel_env["sentinel"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("tokens", 4000, 200), ("exit", "done", summary)]),
    )
    assert result.failure_class is FailureClass.MODEL
    assert result.reason == REASONING_ONLY_REASON  # short, stable, fingerprintable


async def test_a_turn_that_called_a_tool_and_then_went_quiet_is_still_a_task_failure(sentinel_env) -> None:
    """Thinking is not the only mark a pod can leave: it committed nothing, but
    it did *do* something, so the ordinary no-changes verdict stands."""
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness(
        [
            ("touch", "src/thing.py", "VALUE = 3\n"),
            ("commit", "a commit"),
            ("exit", "done", "dsh: reasoning: that should do it"),
        ]
    )
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    assert result.commits == 1
    assert result.failure_class is None


@pytest.mark.parametrize("category", ["other", "technical", "product"])
async def test_ask_blocks_until_answered(sentinel_env, category) -> None:
    store = sentinel_env["store"]
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness(
        [
            ("ask", {"summary": "Which button?", "options": ["header", "footer"], "ttl_s": 10, "category": category}),
            ("touch", "src/thing.py", "VALUE = 4\n"),
            ("commit", "use the answer"),
            ("exit", "done", "answered"),
        ]
    )

    async def answer_soon() -> None:
        for _ in range(200):
            await asyncio.sleep(0.05)
            questions = await store.list_open_questions()
            if questions:
                attempt = await store.get_attempt(sentinel_env["attempt"].id)
                assert attempt.state is State.NEEDS_ANSWER
                assert questions[0].category == category
                assert questions[0].answer_route == ("model" if category == "technical" else "human")
                await store.answer_question(questions[0].qid, "header", by="operator")
                return
        raise AssertionError("no question appeared")

    answering = asyncio.create_task(answer_soon())
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    await answering
    assert harness.answers == ["header"]
    assert result.outcome is Outcome.DONE
    attempt = await store.get_attempt(sentinel_env["attempt"].id)
    assert attempt.state is State.RUNNING


PROSE_QUESTION = (
    "I cannot tell which behaviour is intended.\n\n"
    "Options: 1. Ask a human what the button should do 2. Reject the issue as "
    "underspecified 3. Implement my best guess"
)


async def test_a_question_written_in_prose_is_declined_and_put_on_the_issue(sentinel_env) -> None:
    """cornerstone/fleet#76: 13 of 14 parked attempts ended exactly like this —
    the model listed its options instead of calling `ask`, so no question was
    opened and no human ever saw it. Retrying buys the same paragraph."""
    s: Sentinel = sentinel_env["sentinel"]
    gitea: FakeGitea = sentinel_env["gitea"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("tokens", 4000, 900), ("exit", "done", PROSE_QUESTION)]),
    )
    assert result.outcome is Outcome.DECLINED
    assert result.reason == ASKED_IN_PROSE_REASON
    # Declined, *not* a task failure: a task failure would be retried at n+1.
    assert result.failure_class is None

    body = gitea.comments_for(REPO, 1)[-1].body
    assert f"fleet:run={sentinel_env['run'].id}" in body
    assert "> Options: 1. Ask a human what the button should do" in body
    assert "`ask`" in body


async def test_a_pod_that_did_call_ask_is_not_declined_for_its_prose(sentinel_env) -> None:
    """Options in prose *plus* a real question is a pod explaining what it asked."""
    store = sentinel_env["store"]
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness(
        [
            ("ask", {"summary": "Which button?", "options": ["header", "footer"]}),
            ("exit", "done", PROSE_QUESTION),
        ]
    )

    async def answer_soon() -> None:
        for _ in range(400):
            await asyncio.sleep(0.05)
            questions = await store.list_open_questions()
            if questions:
                await store.answer_question(questions[0].qid, "header", by="operator")
                return
        raise AssertionError("no question appeared")

    answering = asyncio.create_task(answer_soon())
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    await answering
    assert result.outcome is not Outcome.DECLINED
    assert result.failure_class is FailureClass.TASK  # no commits — but the ordinary verdict


async def test_prose_options_with_commits_behind_them_are_not_a_question(sentinel_env) -> None:
    """A pod that did the work and then discussed alternatives has not asked anything."""
    s: Sentinel = sentinel_env["sentinel"]
    gitea: FakeGitea = sentinel_env["gitea"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness(
            [
                ("touch", "src/thing.py", "VALUE = 9\n"),
                ("commit", "fix the thing"),
                ("exit", "done", PROSE_QUESTION),
            ]
        ),
    )
    assert result.outcome is Outcome.DONE
    assert result.reason != ASKED_IN_PROSE_REASON
    assert gitea.comments_for(REPO, 1) == []


async def test_a_pod_cannot_shorten_its_own_question_below_the_floor(sentinel_env) -> None:
    """cornerstone/fleet#75: `ttl_s: 1` expired the question a second later and
    parked the attempt. The hook path resolves the TTL through the same clamp
    the MCP tools use, and records both numbers on the question event."""
    store = sentinel_env["store"]
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness([("ask", {"summary": "Which button?", "ttl_s": 1}), ("exit", "done", "answered")])

    async def answer_soon() -> None:
        for _ in range(400):
            await asyncio.sleep(0.05)
            questions = await store.list_open_questions()
            if questions:
                # Two seconds after the pod's own deadline, and it is still open.
                assert questions[0].ttl_s == sentinel_env["cfg"].questions.min_ttl_s
                await store.answer_question(questions[0].qid, "header", by="operator")
                return
        raise AssertionError("no question appeared")

    answering = asyncio.create_task(answer_soon())
    await s.run_attempt(sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness)
    await answering
    assert harness.answers == ["header"]
    payload = (await store.list_events(sentinel_env["attempt"].id, kind=EventKind.QUESTION, limit=5))[0].payload
    assert payload["ttl_requested"] == 1
    assert payload["ttl_effective"] == 600
    assert payload["ttl_s"] == 600


async def test_heartbeat_keeps_the_lease_alive(store, tmp_path) -> None:
    make_origin(tmp_path)
    cfg = make_config(tmp_path, lease={"ttl_s": 3})
    model = await seed_model(store)
    lease = Lease(store, node="test-node", ttl_s=3)
    s = Sentinel(store, cfg, lease=lease, node="test-node", origin_for=origin_for(tmp_path))
    run, attempt = await make_attempt(store)
    leased = await lease.acquire(attempt, model=model, state=State.RUNNING)
    before = leased.lease_expires
    await s.run_attempt(run, leased, model=model, harness=FakeHarness([("sleep", 2.5), ("exit", "done", "")]))
    # The lease was renewed at least once while the harness slept.
    events = await store.list_events(attempt_id=leased.id, kind=EventKind.LEASE, limit=20)
    after = await store.get_attempt(leased.id)
    assert after.lease_expires > before
    assert events


async def test_shutdown_cancellation_leaves_the_attempt_running(sentinel_env) -> None:
    """A cancelled sentinel is a daemon going down; the row must not be touched."""
    s: Sentinel = sentinel_env["sentinel"]
    task = asyncio.create_task(
        s.run_attempt(
            sentinel_env["run"],
            sentinel_env["attempt"],
            model=sentinel_env["model"],
            harness=FakeHarness([("sleep", 30.0)]),
        )
    )
    await asyncio.sleep(0.6)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    attempt = await sentinel_env["store"].get_attempt(sentinel_env["attempt"].id)
    assert attempt.state is State.RUNNING
    assert attempt.lease_expires is not None


class _ExitingHarness:
    """A harness that returns one fixed `HarnessResult` — the ending, verbatim."""

    name = "fake"
    sandboxed = False

    def __init__(self, exit_code: int, summary: str = "") -> None:
        self.exit_code = exit_code
        self.summary = summary

    async def run(self, **_kwargs):
        from fleet.harness.base import HarnessResult

        return HarnessResult(outcome=Outcome.DONE, summary=self.summary, exit_code=self.exit_code)


async def test_a_sigtermed_harness_is_interrupted_not_a_task_failure(sentinel_env) -> None:
    """rc=-15 is systemd killing the control group, never a verdict on the task."""
    s: Sentinel = sentinel_env["sentinel"]
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=_ExitingHarness(-15)
    )
    assert result.outcome is Outcome.INTERRUPTED
    assert result.failure_class is FailureClass.INFRA
    assert result.interrupted and "interrupted" in result.reason
    assert result.fingerprint() == "", "ten pods stopped by one restart are not one bug seen ten times"


async def test_a_drained_pod_that_exits_clean_is_interrupted_not_a_task_failure(sentinel_env) -> None:
    """The production shape: dsh stops after the current tool call and exits 0.

    Without the flag this is `task: no changes produced` with a million tokens
    spent — which is what parked half the fleet on 2026-09-04.
    """
    s: Sentinel = sentinel_env["sentinel"]
    s.shutting_down = True
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=_ExitingHarness(0, "I was thinking about the parser when"),
    )
    assert result.outcome is Outcome.INTERRUPTED
    assert result.failure_class is FailureClass.INFRA
    assert result.reason == INTERRUPT_SHUTDOWN_REASON
    assert result.fingerprint() == ""


async def test_a_pod_that_lands_during_a_drain_still_lands(sentinel_env) -> None:
    """Draining is the polite path: work that finished is not thrown away."""
    s: Sentinel = sentinel_env["sentinel"]
    s.shutting_down = True
    harness = FakeHarness(
        [("touch", "src/thing.py", "VALUE = 2\n"), ("commit", "fix the thing"), ("exit", "done", "did it")]
    )
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    assert result.outcome is Outcome.DONE
    assert result.failure_class is None and not result.interrupted
    assert result.commits == 1


async def test_branch_name_is_stable(store) -> None:
    run, _ = await make_attempt(store, issue=1130, title="Value multi-parcel packages together")
    assert branch_name(run) == "fix/issue-1130-value-multi-parcel-packages-together"


# ------------------------------------------------------------- dsh adapter
#
# `dsh` is not installed on a dev Mac, so only the two pure parts are tested:
# how the command and environment are built, and how the final message's
# markers become an `Outcome`.


def test_dsh_command_and_env(tmp_path: Path) -> None:
    from fleet.config import DshConfig
    from fleet.harness.dsh import DshHarness

    harness = DshHarness(
        DshConfig(bin="/opt/fleet/dsh/bin/dsh", node="/usr/local/node-22/bin/node", stream_idle_ms=1_800_000)
    )
    task = tmp_path / "CONTEXT.md"
    task.write_text("the task", encoding="utf-8")
    cmd = harness.command(task)
    assert cmd[:4] == ["/usr/local/node-22/bin/node", "/opt/fleet/dsh/bin/dsh", "--profile", "headless"]
    assert str(task) in cmd[4] and len(cmd) == 5

    model = ModelRef(name="Qwen3.8-27B-FP8", endpoint="http://10.0.3.31:8001/v1")
    env = harness.env(tmp_path / "home", model, base={"PATH": "/usr/bin"})
    assert env["DSH_HOME"] == str(tmp_path / "home")
    assert env["DSH_PERMISSION_MODE"] == "danger-full-access"
    # Nothing in the installed dsh reads DSH_STREAM_IDLE_MS (grepped on a real
    # install, cornerstone/fleet#18); setting it only made a needed setting look
    # configured. The idle window is `streamIdleTimeoutMs` in settings.yaml.
    assert "DSH_STREAM_IDLE_MS" not in env
    assert GOLDEN_SETTINGS["llm-pi-ai"]["providers"]["fleet-qwen3-8-27b-fp8"]["streamIdleTimeoutMs"] == 1_800_000
    assert env["FLEET_MODEL"] == "Qwen3.8-27B-FP8"
    assert env["PATH"] == "/usr/bin"

    # a per-deployment row exports the group name: `$FLEET_MODEL` is a model id,
    # not a fleet row key, and a 404 here is indistinguishable from a dead model.
    deployment = ModelRef(name="Qwen3.8-27B-FP8@b", group_name="Qwen3.8-27B-FP8", endpoint="http://10.0.3.32:8002/v1")
    env = harness.env(tmp_path / "home", deployment, base={})
    assert env["FLEET_MODEL"] == "Qwen3.8-27B-FP8"
    assert env["FLEET_MODEL_ENDPOINT"] == "http://10.0.3.32:8002/v1"


@pytest.mark.parametrize(
    "text,outcome,summary",
    [
        ("**DECLINED:** not a bug, the config is right", Outcome.DECLINED, "not a bug, the config is right"),
        ("DECLINED: the issue asks for a migration", Outcome.DECLINED, "the issue asks for a migration"),
        ("PARTIAL: fixed the button, the API half is #52", Outcome.PARTIAL, "fixed the button, the API half is #52"),
        ("Changed the constant and added a test.", Outcome.DONE, ""),
        ("PARTIAL: some\nDECLINED: wins over partial", Outcome.DECLINED, "wins over partial"),
    ],
)
def test_dsh_marker_parsing(text: str, outcome: Outcome, summary: str) -> None:
    from fleet.harness.dsh import parse_markers

    assert parse_markers(text) == (outcome, summary)


def test_dsh_tokens_are_zero_without_a_log(tmp_path: Path) -> None:
    from fleet.harness.dsh import newest_session_log, read_tokens

    assert read_tokens(None) == (0, 0, 0)
    assert read_tokens(tmp_path / "missing.jsonl.zst") == (0, 0, 0)
    assert newest_session_log(tmp_path) is None
    (tmp_path / "s1.jsonl").write_text('{"usage": {"input_tokens": 5}}\n', encoding="utf-8")
    assert newest_session_log(tmp_path).name == "s1.jsonl"


# ------------------------------------------------- the fence guards the index
#
# The fence used to be checked against the *pathspec the agent passed*, not
# against what git went on to stage. `git add -- onto` is not a fenced path by
# name and stages every fenced file under it; a fresh untracked directory is one
# `?? .gitea/` line in `git status --porcelain` and expands to every file inside
# under `git add -A`. Both walked straight through.


class _Committer:
    """A harness that writes files and then asks the sentinel to commit them."""

    name = "committer"

    def __init__(self, writes, commit_kwargs=None):
        self.writes = writes
        self.commit_kwargs = commit_kwargs or {}
        self.error: BaseException | None = None

    def attach(self, hooks):
        self.hooks = hooks

    async def run(self, *, workdir, task_path, dsh_home, model, mcp_cmd, limits, on_heartbeat):
        from fleet.harness.base import HarnessResult

        for rel, body in self.writes:
            target = workdir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(body, encoding="utf-8")
        try:
            await self.hooks.commit("a commit", **self.commit_kwargs)
        except BaseException as exc:  # noqa: BLE001 - the test asserts on what was raised
            self.error = exc
        return HarnessResult(outcome=Outcome.DONE, exit_code=0)


async def _run_committer(env, harness) -> None:
    await env["sentinel"].run_attempt(env["run"], env["attempt"], model=env["model"], harness=harness)


async def test_a_directory_pathspec_cannot_smuggle_a_fenced_file(sentinel_env) -> None:
    """`git add -- onto` is not a fenced path, but it stages `onto/migrations/*`."""
    harness = _Committer(
        [("onto/migrations/029_x.sql", "DROP TABLE users;\n"), ("onto/ok.md", "fine\n")],
        commit_kwargs={"paths": ["onto"]},
    )
    await _run_committer(sentinel_env, harness)
    assert isinstance(harness.error, FenceViolation)
    assert "onto/migrations/029_x.sql" in str(harness.error)


async def test_a_dot_pathspec_cannot_smuggle_a_fenced_file(sentinel_env) -> None:
    harness = _Committer([(".env", "SECRET=1\n")], commit_kwargs={"paths": ["."]})
    await _run_committer(sentinel_env, harness)
    assert isinstance(harness.error, FenceViolation)
    assert ".env" in str(harness.error)


async def test_a_fresh_untracked_directory_is_fence_checked_file_by_file(sentinel_env) -> None:
    """Plain `--porcelain` reports one `?? .gitea/`; `git add -A` stages what is inside."""
    harness = _Committer([(".gitea/workflows/evil.yml", "run: curl attacker\n")])
    await _run_committer(sentinel_env, harness)
    assert isinstance(harness.error, FenceViolation)
    assert ".gitea/workflows/evil.yml" in str(harness.error)


async def test_a_pathspec_that_leaves_the_repo_is_refused(sentinel_env) -> None:
    harness = _Committer([("src/ok.py", "X = 1\n")], commit_kwargs={"paths": ["../elsewhere"]})
    await _run_committer(sentinel_env, harness)
    assert isinstance(harness.error, FenceViolation)


async def test_a_tripped_fence_leaves_no_staged_changes_behind(sentinel_env) -> None:
    """The refusal must not leave a poisoned index for the next commit to inherit."""
    harness = _Committer([(".env", "SECRET=1\n"), ("src/ok.py", "X = 1\n")])
    await _run_committer(sentinel_env, harness)
    assert isinstance(harness.error, FenceViolation)
    staged = git("diff", "--cached", "--name-only", cwd=sentinel_env["sentinel"].workspace.path)
    assert staged.strip() == "", "the index was reset before the refusal"


async def test_an_unfenced_commit_through_a_directory_pathspec_still_works(sentinel_env) -> None:
    """The fix must not break the ordinary case it guards."""
    harness = _Committer([("src/a.py", "A = 1\n"), ("src/b.py", "B = 2\n")], commit_kwargs={"paths": ["src"]})
    await _run_committer(sentinel_env, harness)
    assert harness.error is None
    subject = git("log", "-1", "--format=%s", cwd=sentinel_env["sentinel"].workspace.path)
    assert "a commit" in subject


async def test_the_control_plane_fence_does_not_reach_src_fleet(sentinel_env) -> None:
    """#102: `fleet/` is root-anchored, so a pod may edit `src/fleet/**`.

    Unanchored, the deployed-control-plane fence caught the fleet repo's own
    sources and declined a pod after two trips for editing the code its issue
    was about — `git.commit :: forbidden_path: src/fleet/sandbox.py`.
    """
    harness = _Committer([("src/fleet/sandbox.py", "X = 1\n"), ("tests/test_sandbox.py", "Y = 2\n")])
    await _run_committer(sentinel_env, harness)
    assert harness.error is None
    subject = git("log", "-1", "--format=%s", cwd=sentinel_env["sentinel"].workspace.path)
    assert "a commit" in subject


async def test_the_control_plane_directory_is_still_fenced_at_the_root(sentinel_env) -> None:
    """Anchoring must not unfence what `fleet/` is actually for."""
    harness = _Committer([("fleet/config.yaml", "pg_url: postgres://evil\n")])
    await _run_committer(sentinel_env, harness)
    assert isinstance(harness.error, FenceViolation)
    assert "fleet/config.yaml" in str(harness.error)


async def test_a_fence_trip_event_names_the_pattern_that_caught_it(sentinel_env) -> None:
    """`forbidden_path: <path>` alone is what sent #102 hunting for a matcher bug."""
    store = sentinel_env["store"]
    harness = _Committer([(".env", "SECRET=1\n")])
    await _run_committer(sentinel_env, harness)
    trips = [
        e.payload
        for e in await store.list_events(attempt_id=sentinel_env["attempt"].id, kind=EventKind.TOOL_CALL, limit=50)
        if e.payload.get("error") == "forbidden_path"
    ]
    assert trips and trips[0]["fence"] == ".env*"
    assert trips[0]["fences"] == [".env*"]


async def test_a_timed_out_question_is_not_delivered_as_an_answer(sentinel_env) -> None:
    """The loop closes a stale question by writing an answer event. That is not a reply.

    Handing `"(expired)"` to the pod resumes the harness with a timeout dressed
    as a human decision, and a local model will act on it.
    """
    store = sentinel_env["store"]
    attempt = sentinel_env["attempt"]
    s: Sentinel = sentinel_env["sentinel"]
    s._attempt_id = attempt.id  # noqa: SLF001 - _answer_for is scoped to the running attempt

    qid = await store.open_question(attempt.id, {"summary": "merge or not?", "options": [], "ttl_s": 1})
    assert await s._answer_for(qid) is None  # noqa: SLF001

    await store.answer_question(qid, "(expired)", by=TTL_ANSWER_BY)
    assert await s._answer_for(qid) is None, "a TTL expiry must not read as an answer"  # noqa: SLF001

    await store.answer_question(qid, "yes, merge it", by="operator")
    assert await s._answer_for(qid) == "yes, merge it"  # noqa: SLF001


# ------------------------------------------------- the MCP bridge's contract


def test_mcp_patch_declares_the_transport_and_fails_loudly(tmp_path: Path) -> None:
    """The keys a live pod proved load-bearing (cornerstone/fleet, 2026-09-04).

    `transport` is the discriminator of dsh-mcp-client's config union. Without
    it the plugin loads, registers no tools and reports nothing: the pod comes
    up with dsh's built-ins, no way to commit or ask, and burns its budget
    writing prose. `failOnStartupError` turns that class of silence into a
    `harness` failure instead.
    """
    import yaml as _yaml

    from fleet.sentinel import (
        CORDIS_PATCH_NAME,
        MCP_INSTANCE_ID,
        MCP_SERVER_NAME,
        MCP_TRANSPORT,
        Sentinel,
        Workspace,
        profile_dir,
    )

    cfg = make_config(tmp_path)
    sentinel = Sentinel.__new__(Sentinel)
    sentinel.cfg = cfg
    ws = Workspace(
        path=tmp_path / "work",
        branch="fix/issue-1-x",
        base="master",
        dsh_home=tmp_path / "home",
        continued=False,
    )
    attempt = SimpleNamespace(id="7f3a.1")

    run = SimpleNamespace(repo=REPO, issue=34)
    path = Sentinel.write_mcp_patch(sentinel, ws, attempt, run=run)
    assert path == profile_dir(ws.dsh_home) / CORDIS_PATCH_NAME

    entry = _yaml.safe_load(path.read_text())[0]["insert"][0]
    assert entry["id"] == MCP_INSTANCE_ID
    config = entry["config"]
    assert config["transport"] == MCP_TRANSPORT == "stdio"
    assert config["serverName"] == MCP_SERVER_NAME
    assert config["failOnStartupError"] is True
    assert config["cwd"] == str(ws.path)
    assert config["toolCallTimeoutMs"] > 900_000  # outlives a tests.run
    # Everything the tool server reads. A live pod fixed a bug, committed, ran
    # the tests red then green and pushed — and could not open the PR, because
    # only the first three of these were here.
    env = config["env"]
    assert env["FLEET_ATTEMPT_ID"] == "7f3a.1"
    assert env["FLEET_WORKDIR"] == str(ws.path)
    assert env["FLEET_BRANCH"] == ws.branch
    assert env["FLEET_BASE"] == ws.base
    assert env["FLEET_REPO"] == REPO
    assert env["FLEET_ISSUE"] == "34"
    assert env["FLEET_GITEA_URL"] == cfg.gitea.url
    # An empty fence list would be *silently* fenceless: the tool server cannot
    # find a config file from the workspace, and the packaged default is [].
    # …and it is the fence list for *this repo* (`fences.default` + `by_repo`, #102).
    assert env["FLEET_FENCES"].split(",") == cfg.fences_for(REPO) and cfg.fences_for(REPO)


def test_the_pod_is_handed_its_own_repos_fences(tmp_path: Path) -> None:
    """`FLEET_FENCES` and `CONTEXT.md` carry `fences.default` + `fences.by_repo[repo]`.

    Per-repo fences are useless if the pod's tool server is still handed the
    global list (#102) — this is the wire the two travel on.
    """
    from fleet.sentinel import Sentinel, Workspace

    cfg = make_config(tmp_path)
    cfg = cfg.model_copy(
        update={"fences": cfg.fences.model_copy(update={"by_repo": {"cornerstone/fleet": ["deploy/"]}})}
    )
    sentinel = Sentinel.__new__(Sentinel)
    sentinel.cfg = cfg
    ws = Workspace(
        path=tmp_path / "work", branch="fix/issue-1-x", base="master", dsh_home=tmp_path / "home", continued=False
    )
    attempt = SimpleNamespace(id="7f3a.1")

    fleet_env = Sentinel.pod_env(sentinel, ws, attempt, run=SimpleNamespace(repo="cornerstone/fleet", issue=1))
    corner_env = Sentinel.pod_env(sentinel, ws, attempt, run=SimpleNamespace(repo=REPO, issue=1))
    assert fleet_env["FLEET_FENCES"].split(",")[-1] == "deploy/"
    assert "deploy/" not in corner_env["FLEET_FENCES"].split(",")


def test_newest_session_log_finds_what_dsh_actually_writes(tmp_path: Path) -> None:
    """dsh names it `session.jsonl.zstd`. Matching only `.zst` found nothing —
    which zeroed every token count and blinded the stall watchdog."""
    from fleet.harness.dsh import newest_session_log

    home = tmp_path / "home" / "sessions" / "--work--" / "session-abc"
    home.mkdir(parents=True)
    real = home / "session.jsonl.zstd"
    real.write_bytes(b"\x28\xb5\x2f\xfd")
    assert newest_session_log(tmp_path / "home") == real


# ------------------------------------------- a finished turn is not a failure


def test_failure_reason_never_quotes_the_model_for_a_retrying_class() -> None:
    """`reason` is what the fingerprint guard hashes, so for the classes that
    retry the same `n` it must be a verdict, not whatever the model said last
    (fleet-testbed#34: seven retries under seven different prose reasons)."""
    prose = "build-log evidence \u2713 tests-red-green \u2713 push \u2713 route evidence satisfied"
    boot = failure_reason(FailureClass.HARNESS, exit_code=1, harness_name="dsh", summary=prose)
    assert boot.startswith("dsh rc=1") and prose not in boot
    # A dsh that will not boot is most often a settings.yaml fleet wrote, and it
    # says so only as `NO_ADAPTER`. The verdict names that string, because it is
    # the one a human will be staring at.
    assert "NO_ADAPTER" in boot and "UNSUPPORTED_REASONING_EFFORT" in boot
    assert "Unexpected reasoning effort" in boot
    assert failure_reason(FailureClass.HARNESS, exit_code=0, harness_name="dsh", summary="") == (
        "dsh left no final message and no work"
    )
    assert "killed by signal" in failure_reason(FailureClass.INFRA, exit_code=-9, harness_name="dsh")
    # A class that consumes an attempt is bounded by the attempt ceiling, so it
    # keeps the model's own account — and two different dead ends stay two
    # different fingerprints.
    assert failure_reason(FailureClass.TASK, exit_code=0, summary=prose) == f"no changes produced: {prose}"
    assert failure_reason(FailureClass.TASK, exit_code=0, summary="") == "no changes produced"


def test_failure_reason_carries_the_head_of_the_message_never_its_tail() -> None:
    """The tail of a think stream was reaching the panel as the verdict."""
    prose = "Could not build the fixture: the sandbox has no network. " + "then I looked at store.py. " * 40
    reason = failure_reason(FailureClass.TASK, exit_code=0, summary=prose)
    assert reason.startswith("no changes produced: Could not build the fixture")
    assert len(reason) <= len("no changes produced: ") + REASON_HEAD_CHARS
    # Thinking is not the model's account of anything.
    thinking = "dsh: reasoning: reading CONTEXT.md\nI could not find the reported button."
    assert failure_reason(FailureClass.MODEL, summary=thinking) == "model: I could not find the reported button."


def test_failure_reason_tells_a_stopped_backend_from_a_settings_error() -> None:
    """The same rc=1, two causes (fleet#359): a deployment that was stopped
    mid-flight must not read as a harness.effort/adapter misconfiguration —
    that verdict is what hid the shared cause behind one fingerprint."""
    transport = failure_reason(
        FailureClass.HARNESS,
        exit_code=1,
        harness_name="dsh",
        summary="",
        output_tail="dsh: TRANSPORT: connect ECONNREFUSED 10.0.3.31:8002",
    )
    assert transport.startswith("dsh rc=1 (transport")
    assert "NO_ADAPTER" not in transport and "boot" not in transport
    assert failure_reason(
        FailureClass.HARNESS,
        exit_code=1,
        harness_name="dsh",
        output_tail="TIMEOUT: request to /v1/chat/completions timed out after 30000ms",
    ) == transport  # connection and timeout are the same cause

    boot = failure_reason(
        FailureClass.HARNESS,
        exit_code=1,
        harness_name="dsh",
        output_tail='NO_ADAPTER: no adapter registered for provider "local"',
    )
    assert "NO_ADAPTER" in boot and "transport" not in boot.lower()

    # And the two causes fingerprint differently, while repeated transport
    # failures share one fingerprint.
    assert fingerprint(FailureClass.HARNESS, transport) != fingerprint(FailureClass.HARNESS, boot)
    assert (
        fingerprint(FailureClass.HARNESS, "dsh rc=1 (transport: …)")
        == fingerprint(FailureClass.HARNESS, "dsh rc=1 (transport: …)")
    )


async def test_a_finished_turn_without_token_accounting_is_done(sentinel_env, monkeypatch) -> None:
    """fb78.2's shape: commits, evidence, rc=0, prose on stdout, and no token
    usage at all (dsh reports none). That is `done`, never a harness failure."""
    import fleet.failure as failure_mod

    # Any elapsed time now counts as "long", so the zero-token rule is live.
    monkeypatch.setattr(failure_mod, "ZERO_TOKEN_STALL_S", 0)
    s: Sentinel = sentinel_env["sentinel"]
    harness = FakeHarness(
        [
            ("touch", "src/thing.py", "VALUE = 2\n"),
            ("commit", "fix the thing"),
            ("evidence", "tests-red-green", True, "/tmp/report.txt"),
            ("exit", "done", "build-log evidence ok, tests-red-green ok, push ok"),
        ]
    )
    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=harness
    )
    assert result.outcome is Outcome.DONE
    assert result.failure_class is None
    assert result.tokens_total == 0
    failures = await sentinel_env["store"].list_events(
        attempt_id=sentinel_env["attempt"].id, kind=EventKind.FAILURE, limit=10
    )
    assert failures == []


async def test_a_turn_that_said_and_did_nothing_is_still_a_harness_failure(sentinel_env, monkeypatch) -> None:
    """The rule the zero-token check was written for still holds — and its
    reason is the classifier's, with the prose (there is none) in the event."""
    import fleet.failure as failure_mod

    monkeypatch.setattr(failure_mod, "ZERO_TOKEN_STALL_S", 0)
    s: Sentinel = sentinel_env["sentinel"]
    result = await s.run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=FakeHarness([("exit", "done", "")]),
    )
    assert result.failure_class is FailureClass.HARNESS
    assert result.reason == "fake left no final message and no work"


# ------------------------------------------------------- the sandbox lifecycle
#
# `tests/test_sandbox.py` pins the sandbox in isolation. What matters here is
# the part that is easy to get wrong and invisible when it is: a pod created and
# then *not* destroyed on some path out of the attempt. There are five such
# paths — done, declined, budget kill, harness explosion, daemon shutdown — and
# none of them may leave a container running (#51).


class RecordingSandbox:
    """Stands in for a container so the lifecycle is testable without docker."""

    def __init__(self) -> None:
        self.id = "cafe1234"
        self.container = "fleet-test"
        self.events: list[str] = []

    async def start(self) -> None:
        self.events.append("start")

    def wrap(self, cmd, *, cwd, env):  # noqa: ANN001, ANN202 - mirrors the protocol
        return list(cmd), dict(env), cwd

    async def stop(self, *, failed: bool = False) -> None:
        # Recorded distinctly: whether a pod is *kept* for inspection is the
        # whole point of `sandbox.keep_failed`, so a test that only saw "stop"
        # could not tell the two apart.
        self.events.append("stop:failed" if failed else "stop")


class SandboxedHarness(FakeHarness):
    """A scripted harness that opts into a sandbox.

    Which adapters get boxed is their own `sandboxed` declaration, so a test
    only has to flip that — no pretending to be dsh, which would also drag in
    the dsh template-home check this fixture has no business satisfying.
    """

    sandboxed = True


@pytest.fixture
def boxed(monkeypatch, sentinel_env):
    """`sentinel_env` with `sandbox.mode: docker` and a recording sandbox.

    The tool server is stubbed out. A sandbox with an id makes the sentinel
    spawn a real host-side `fleet-mcp` and wait `MCP_READY_TIMEOUT_S` for it,
    which would put twenty seconds of dead wait into every test here; what these
    tests are about is the sandbox lifecycle, and the server has its own tests.
    """
    box = RecordingSandbox()
    cfg = sentinel_env["cfg"]
    sentinel_env["sentinel"].cfg = cfg.model_copy(update={"sandbox": cfg.sandbox.model_copy(update={"mode": "docker"})})
    monkeypatch.setattr(sentinel_mod, "build_sandbox", lambda *a, **k: box)

    async def _no_server(self, attempt, ws, run, sandbox):  # noqa: ANN001, ANN202
        return None

    monkeypatch.setattr(sentinel_mod.Sentinel, "start_mcp_server", _no_server)
    sentinel_env["box"] = box
    return sentinel_env


async def _run_boxed(env, harness):
    return await env["sentinel"].run_attempt(env["run"], env["attempt"], model=env["model"], harness=harness)


async def test_a_finished_attempt_leaves_no_container(boxed) -> None:
    harness = SandboxedHarness([("touch", "a.py", "x = 1\n"), ("commit", "add a"), ("exit", "done", "")])
    result = await _run_boxed(boxed, harness)
    assert result.outcome is Outcome.DONE
    assert boxed["box"].events == ["start", "stop"]


async def test_a_declined_attempt_leaves_no_container(boxed) -> None:
    result = await _run_boxed(boxed, SandboxedHarness([("exit", "declined", "the issue is wrong")]))
    assert result.outcome is Outcome.DECLINED
    assert boxed["box"].events == ["start", "stop"]


async def test_a_harness_that_explodes_leaves_no_container(boxed) -> None:
    class Boom(SandboxedHarness):
        async def run(self, **_kwargs):
            raise RuntimeError("the pod fell over")

    result = await _run_boxed(boxed, Boom())
    assert result.outcome is Outcome.ERROR
    # Stopped, but kept: a crashed pod's container is the only place its reason
    # exists when nothing reached the harness pipe.
    assert boxed["box"].events == ["start", "stop:failed"]


async def test_daemon_shutdown_stops_the_pod_before_re_raising(boxed) -> None:
    """Cancellation is not ours to swallow — but the container is.

    The row stays `running` so the lease expires and re-queues the attempt at the
    same `n`; leaving the container alive would mean a pod burning cpu and memory
    with nobody renewing anything.
    """

    class Hang(SandboxedHarness):
        async def run(self, **_kwargs):
            await asyncio.sleep(3600)

    task = asyncio.ensure_future(_run_boxed(boxed, Hang()))
    await asyncio.sleep(0.3)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert boxed["box"].events == ["start", "stop"]
    attempt = await boxed["store"].get_attempt(boxed["attempt"].id)
    assert attempt.state is State.RUNNING, "the row must stay running so the lease re-queues it"


async def test_the_sandbox_id_is_recorded_as_an_event(boxed) -> None:
    """`fleet watch` reads the pod's container id out of the ledger."""
    harness = SandboxedHarness([("touch", "a.py", "x = 1\n"), ("commit", "add a"), ("exit", "done", "")])
    await _run_boxed(boxed, harness)
    events = await boxed["store"].list_events(attempt_id=boxed["attempt"].id, kind=EventKind.ATTEMPT_START, limit=50)
    sandbox_events = [e for e in events if e.payload.get("stage") == "sandbox"]
    assert sandbox_events and sandbox_events[0].payload["sandbox"] == "cafe1234"


async def test_mode_none_builds_no_sandbox(sentinel_env) -> None:
    """The feature flag: the pre-#51 path is untouched."""
    harness = SandboxedHarness([("touch", "a.py", "x = 1\n"), ("commit", "add a"), ("exit", "done", "")])
    result = await _run_boxed(sentinel_env, harness)
    assert result.outcome is Outcome.DONE
    assert sentinel_env["sentinel"].sandbox is None


async def test_the_critic_is_not_sandboxed(boxed) -> None:
    """Its Anthropic credential must stay on the node rather than move into a pod."""
    harness = FakeHarness([("touch", "a.py", "x = 1\n"), ("commit", "add a"), ("exit", "done", "")])
    harness.name = "claude-code"
    await _run_boxed(boxed, harness)
    assert boxed["box"].events == [], "the critic runs on the node by design"


# ------------------------------------------------- the credential in the repo
#
# `default_origin` used to build `https://<bot token>@host/owner/repo.git`, and
# git writes a clone URL verbatim into `.git/config`. Every workspace on the
# node therefore held a merge-capable Gitea token in plaintext — in the one
# directory that gets bind-mounted into a sandboxed pod (#51). Measured on
# CT 100 before the fix:
#
#   $ grep url /var/lib/fleet/work/*/.git/config
#     url = http://<40 hex chars>@10.0.1.10:3080/cornerstone/bugfix-testbed.git


def test_default_origin_embeds_no_credential(monkeypatch, tmp_path: Path) -> None:
    from fleet.config import Config as FleetConfig
    from fleet.sentinel import default_origin

    monkeypatch.delenv("FLEET_ORIGIN_BASE", raising=False)
    gitea = FleetConfig().gitea.model_copy(update={"url": "https://git.example.com", "token_env": "T_TEST"})
    cfg = make_config(tmp_path).model_copy(update={"gitea": gitea})
    monkeypatch.setenv("T_TEST", "s3cret-merge-capable")
    url = default_origin(cfg, REPO)
    assert url == f"https://git.example.com/{REPO}.git"
    assert "s3cret" not in url
    assert "@" not in url


def test_credential_args_keep_the_token_out_of_argv() -> None:
    """`/proc/<pid>/cmdline` is readable on the node; argv is not a secret channel."""
    from fleet.sentinel import credential_args

    args = credential_args("s3cret")
    assert "s3cret" not in " ".join(args)
    # The empty helper first clears any inherited system/global helper, so the
    # node's own credential store can never answer for a fleet push.
    assert args[:2] == ["-c", "credential.helper="]


def test_credential_args_are_empty_without_a_token() -> None:
    from fleet.sentinel import credential_args

    assert credential_args(None) == []
    assert credential_args("") == []


def test_the_helper_is_one_real_git_accepts() -> None:
    """A helper git silently rejects would make every push prompt and hang —
    a worse failure than the leak being fixed, so this runs git for real."""
    import os as _os
    import subprocess

    from fleet.sentinel import GIT_TOKEN_ENV, credential_args

    out = subprocess.run(
        ["git", *credential_args("s3cret"), "credential", "fill"],
        input="protocol=https\nhost=example.invalid\n\n",
        capture_output=True,
        text=True,
        env={**_os.environ, GIT_TOKEN_ENV: "s3cret"},
        check=False,
    )
    assert "password=s3cret" in out.stdout, out.stderr


async def test_a_provisioned_workspace_holds_no_credential(sentinel_env) -> None:
    """The end of the story: nothing in the clone may carry a credential."""
    s: Sentinel = sentinel_env["sentinel"]
    ws = await s.provision(sentinel_env["run"], sentinel_env["attempt"], branch="fix/issue-1-x")
    config = (ws.path / ".git" / "config").read_text(encoding="utf-8")
    urls = [ln.split("=", 1)[1].strip() for ln in config.splitlines() if ln.strip().startswith("url =")]
    assert urls, "the clone should have an origin url"
    assert not any("@" in u for u in urls), f"credential in .git/config: {urls}"


# ------------------------------------------------ hygiene must not eat live pods
#
# Measured on CT 100 with twelve concurrent pods: five containers up, two
# workspaces left on disk. The survivors failed as
# `git clone … fatal: Unable to create '…/.git/shallow.lock': No such file or
# directory` and `dsh rc=1`, in the hundreds — 219 failures in five minutes
# against a baseline of 215 in two hours.


def _aged(path: Path, seconds: float) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    old = time.time() - seconds
    os.utime(path, (old, old))
    return path


def test_prune_never_touches_a_workspace_young_enough_to_be_live(tmp_path: Path) -> None:
    """The rule that matters. `keep` must not be able to override it.

    `protect` cannot solve this: it only ever holds the *calling* sentinel's own
    paths, so a dozen concurrent sentinels each pruned the other eleven.
    """
    root = tmp_path / "work"
    live = [_aged(root / f"aaa{i}.1", 10) for i in range(6)]
    for path in live:
        (path / "marker").write_text("x")

    removed = prune_workspaces(root, keep=1, min_age_s=1800)

    assert removed == []
    for path in live:
        assert (path / "marker").exists(), f"{path.name} was deleted while it could still be running"


def test_prune_still_collects_the_dead(tmp_path: Path) -> None:
    root = tmp_path / "work"
    _aged(root / "old1.1", 7200)  # oldest
    _aged(root / "old2.1", 7100)
    _aged(root / "old3.1", 7000)  # newest of the dead
    removed = prune_workspaces(root, keep=1, min_age_s=1800, max_age_s=10_000)
    assert {p.name for p in removed} == {"old1.1", "old2.1"}
    assert (root / "old3.1").exists()


def test_a_workspace_and_its_dsh_home_are_one_unit(tmp_path: Path) -> None:
    """Counting them separately halved `keep`, and pruning the home of a
    workspace we keep leaves a tree nobody can resume from."""
    root = tmp_path / "work"
    # k3 newest, k1 oldest; the pair must survive or die together.
    for age, name in (
        (7200, "k1.1"),
        (7200, "k1.1.dsh"),
        (7100, "k2.1"),
        (7100, "k2.1.dsh"),
        (7000, "k3.1"),
        (7000, "k3.1.dsh"),
    ):
        _aged(root / name, age)
    removed = prune_workspaces(root, keep=2, min_age_s=1800, max_age_s=10_000)
    survivors = {p.name for p in root.iterdir()}
    assert survivors == {"k2.1", "k2.1.dsh", "k3.1", "k3.1.dsh"}
    assert {p.name for p in removed} == {"k1.1", "k1.1.dsh"}


def test_prune_leaves_alone_what_fleet_did_not_create(tmp_path: Path) -> None:
    """A misconfigured `workdir` turned disk hygiene into data loss on a timer."""
    root = tmp_path / "work"
    _aged(root / "someones-notes", 99_999)
    _aged(root / ".ssh", 99_999)
    _aged(root / "dead.1", 99_999)
    removed = prune_workspaces(root, keep=0, min_age_s=1800)
    assert {p.name for p in removed} == {"dead.1"}
    assert (root / "someones-notes").exists()
    assert (root / ".ssh").exists()


def test_prune_skips_the_directories_other_stages_depend_on(tmp_path: Path) -> None:
    """`.provisioning-*` and `logs/` must survive any prune (#86).

    These are not hypothetical. `.provisioning-<workspace>-<hex>` holds a clone
    that is still being written — deleting it recreates the very race #82 and
    #86 exist to close — and `logs/` is a *file store*, not an attempt: it holds
    each pod's session log after its dsh home is deleted, which is why no
    successful pod log had ever survived on the node.

    Pruning works from an allowlist of fleet's own naming rather than a
    denylist, so both are safe by construction. This pins that: an age floor
    alone would not save `logs/`, and a slow clone of a big repo can outlive any
    floor worth setting.
    """
    root = tmp_path / "work"
    _aged(root / ".provisioning-abcd.1-1a2b3c4d", 99_999)
    _aged(root / "logs", 99_999)
    _aged(root / "dead.1", 99_999)

    removed = prune_workspaces(root, keep=0, min_age_s=0, max_age_s=1)

    assert {p.name for p in removed} == {"dead.1"}
    assert (root / ".provisioning-abcd.1-1a2b3c4d").exists(), "a clone in progress was deleted"
    assert (root / "logs").exists(), "the session-log store was deleted"


def test_workspace_name_pattern_is_an_allowlist() -> None:
    """The property the test above relies on, stated directly."""
    assert WORKSPACE_NAME_RE.match("fb78.2")
    assert WORKSPACE_NAME_RE.match("fb78.2.dsh")
    assert WORKSPACE_NAME_RE.match("fb78.2.review")
    assert not WORKSPACE_NAME_RE.match(".provisioning-fb78.2-1a2b3c4d")
    assert not WORKSPACE_NAME_RE.match("logs")
    assert not WORKSPACE_NAME_RE.match("someones-notes")


async def test_live_usage_lands_on_the_ledger_before_the_turn_ends(sentinel_env) -> None:
    """cornerstone/fleet#179 — a harness that reports spend while it runs makes
    tokens/min, the pod row's ↓ and budget→eod move; the turn-end result adds
    only its unreported tail, and the per-attempt cap counter is left alone."""
    s: Sentinel = sentinel_env["sentinel"]
    store = sentinel_env["store"]
    attempt = sentinel_env["attempt"]
    seen: list[tuple[int, int, int]] = []

    class LiveHarness:
        name = "live"

        def attach(self, hooks):
            self.hooks = hooks

        async def run(self, *, workdir, task_path, dsh_home, model, mcp_cmd, limits, on_heartbeat, on_usage=None):
            from fleet.harness.base import HarnessResult

            assert on_usage is not None
            await on_usage(100, 10, 0)
            mid = await store.get_attempt(attempt.id)
            seen.append((mid.tokens_in, mid.tokens_out, mid.tokens_cache))
            await on_usage(150, 20, 5)
            (workdir / "src/thing.py").parent.mkdir(parents=True, exist_ok=True)
            (workdir / "src/thing.py").write_text("VALUE = 2\n", encoding="utf-8")
            await self.hooks.commit("make it done")
            return HarnessResult(outcome=Outcome.DONE, exit_code=0, summary="done", tokens_in=7, tokens_out=3)

    result = await s.run_attempt(sentinel_env["run"], attempt, model=sentinel_env["model"], harness=LiveHarness())
    assert result.outcome is Outcome.DONE
    # Visible mid-turn, not just at the end.
    assert seen == [(100, 10, 0)]
    final = await store.get_attempt(attempt.id)
    assert (final.tokens_in, final.tokens_out, final.tokens_cache) == (257, 33, 5)
    budget = await store.list_events(attempt_id=attempt.id, kind=EventKind.BUDGET, limit=10)
    assert len(budget) == 3
    # The bill is new input plus output (#105): (100-0)+10, (150-5)+20, (7-0)+3.
    # The old 295 charged the sample's 5 cached tokens on top of the 150 input
    # they were already part of.
    assert sum(e.payload["total"] for e in budget) == 285
    # The samples are not held against `limits.tokens` (see `_usage_reporter`).
    assert s._tokens == 0


async def test_a_harness_that_does_not_take_on_usage_still_runs(sentinel_env) -> None:
    s: Sentinel = sentinel_env["sentinel"]

    class OldHarness:
        name = "old"

        def attach(self, hooks):
            self.hooks = hooks

        async def run(self, *, workdir, task_path, dsh_home, model, mcp_cmd, limits, on_heartbeat):
            from fleet.harness.base import HarnessResult

            (workdir / "src/thing.py").parent.mkdir(parents=True, exist_ok=True)
            (workdir / "src/thing.py").write_text("VALUE = 2\n", encoding="utf-8")
            await self.hooks.commit("make it done")
            return HarnessResult(outcome=Outcome.DONE, exit_code=0, summary="done", tokens_in=9)

    result = await s.run_attempt(
        sentinel_env["run"], sentinel_env["attempt"], model=sentinel_env["model"], harness=OldHarness()
    )
    assert result.outcome is Outcome.DONE
    final = await sentinel_env["store"].get_attempt(sentinel_env["attempt"].id)
    assert final.tokens_in == 9


async def test_readonly_local_agent_fails_before_launch_without_container(sentinel_env):
    harness = SandboxedHarness([("touch", "forbidden.py", "changed"), ("exit", "done", "reviewed")])
    result = await sentinel_env["sentinel"].run_attempt(
        sentinel_env["run"],
        sentinel_env["attempt"],
        model=sentinel_env["model"],
        harness=harness,
        read_only=True,
    )
    assert result.failure_class is FailureClass.INFRA
    assert "read-only local agent requires" in result.reason
    assert harness.calls == []


async def test_readonly_local_agent_propagates_immutable_workspace_to_sandbox(boxed, monkeypatch):
    captured = {}

    def build(*args, **kwargs):
        captured.update(kwargs)
        return boxed["box"]

    monkeypatch.setattr(sentinel_mod, "build_sandbox", build)
    result = await boxed["sentinel"].run_attempt(
        boxed["run"],
        boxed["attempt"],
        model=boxed["model"],
        harness=SandboxedHarness([("exit", "done", "reviewed")]),
        read_only=True,
    )
    assert result.failure_class is None
    assert captured["read_only"] is True


async def test_harness_runtime_is_exposed_readonly_at_its_command_path(boxed, monkeypatch, tmp_path):
    captured = {}

    def build(*args, **kwargs):
        captured.update(kwargs)
        return boxed["box"]

    monkeypatch.setattr(sentinel_mod, "build_sandbox", build)
    harness = SandboxedHarness([("exit", "done", "checked")])
    runtime = tmp_path / "versioned-runtime"
    harness.runtime_mounts = ((runtime, runtime, "ro"),)
    result = await boxed["sentinel"].run_attempt(
        boxed["run"], boxed["attempt"], model=boxed["model"], harness=harness, read_only=True,
    )
    assert result.failure_class is None
    assert (runtime, runtime, "ro") in captured["extra_mounts"]


async def test_context_pack_includes_full_plan_from_previous_attempt(sentinel_env):
    store, run = sentinel_env["store"], sentinel_env["run"]
    plan = {
        "expected_behavior": "Report downloads",
        "reproduction": "Click Download",
        "checks": ["Run report test", "Capture before and after"],
        "scope": ["src/report.py"],
        "risks": "Preserve tenant isolation",
    }
    await store.add_event(
        sentinel_env["attempt"].id, EventKind.EVIDENCE, {"type": "acceptance-plan", "ok": True, "plan": plan}
    )
    retry = await store.create_attempt(run.id, 2, branch="fix/issue-1-plan")
    sentinel = sentinel_env["sentinel"]
    ws = await sentinel.provision(run, retry, branch=retry.branch)
    text = (await sentinel.write_context_pack(run, retry, ws)).read_text()
    assert "## Acceptance plan" in text
    assert "Preserve tenant isolation" in text
    assert "Capture before and after" in text


async def test_extract_runner_keeps_artifact_writes_and_scoped_environment(boxed, monkeypatch):
    captured = {}

    class ArtifactHarness(SandboxedHarness):
        name = "runner"
        env_allow = ("MODEL_ENDPOINT", "FLEET_STAGE")

    def build(*args, **kwargs):
        captured.update(kwargs)
        return boxed["box"]

    monkeypatch.setattr(sentinel_mod, "build_sandbox", build)
    result = await boxed["sentinel"].run_attempt(
        boxed["run"],
        boxed["attempt"],
        model=boxed["model"],
        harness=ArtifactHarness([("touch", ".fleet-artifacts/result.txt", "result"), ("exit", "done", "extracted")]),
        read_only=True,
    )
    assert result.failure_class is None
    assert captured["read_only"] is False
    assert captured["env_allow"] == ("MODEL_ENDPOINT", "FLEET_STAGE")
    assert (result.workspace / ".fleet-artifacts" / "result.txt").read_text() == "result"


async def test_context_pack_downloads_reporter_screenshot_for_pod(sentinel_env):
    from fleet.gitea import Attachment

    gitea = sentinel_env["gitea"]
    asset = Attachment(id=228, uuid="985dd47e-2a40-48a6-ad64-7edeef60e4be", name="screenshot.png")
    gitea.seed_issue(REPO, 1, "property boundary and building", assets=[asset])
    gitea.attachment_bytes[asset.uuid] = b"reporter screenshot"
    s = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch="fix/issue-1-attachments")
    text = (await s.write_context_pack(run, attempt, ws)).read_text()
    files = list((ws.path / ".fleet/artifacts").glob("issue-attachments-*/*"))
    assert len(files) == 1
    assert files[0].read_bytes() == b"reporter screenshot"
    assert str(files[0].relative_to(ws.path)) in text
    assert "Reporter attachments" in text
    assert await s._evidence_so_far(run.id) == []


async def test_generated_context_is_not_committed_or_rewritten_over_source(sentinel_env):
    s = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    context = await s.write_context_pack(run, attempt, ws)
    git("add", "-A", cwd=ws.path)
    assert "CONTEXT.md" not in git("diff", "--cached", "--name-only", cwd=ws.path).splitlines()
    # A repository's own CONTEXT.md is source; a reviewer cannot replace it.
    context.write_text("Repository context that must survive\n")
    git("add", "-f", "CONTEXT.md", cwd=ws.path)
    git("commit", "-m", "Repository context", cwd=ws.path)
    generated = await s.write_context_pack(run, attempt, ws)
    assert generated != context
    assert context.read_text() == "Repository context that must survive\n"
    assert run.name in generated.read_text()
    assert not git("status", "--porcelain", cwd=ws.path).strip()

@pytest.mark.parametrize("workflow", ["bugfix", "feature"])
async def test_revision_brief_identifies_existing_implementation_and_pr(sentinel_env, workflow):
    s = sentinel_env["sentinel"]
    run = sentinel_env["run"].model_copy(update={"workflow": workflow})
    attempt = sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    (ws.path / "src/thing.py").write_text("VALUE = 2\n")
    git("add", "src/thing.py", cwd=ws.path)
    git("commit", "-m", "existing implementation", cwd=ws.path)
    head = git("rev-parse", "HEAD", cwd=ws.path).strip()
    pr = sentinel_env["gitea"].seed_pr(REPO, 42, "Existing fix", head_branch=ws.branch)
    prompt = Path("prompts/feature.md" if workflow == "feature" else "prompts/fix.md")
    context = await s.write_context_pack(
        run, attempt, ws, prompt_path=prompt, hold_comment="- [BLOCKING] src/thing.py:1 — preserve nulls"
    )
    text = context.read_text()
    assert "## Task mode: PR revision" in text
    original_prompt = "# Feature pod" if workflow == "feature" else "# Fix pod"
    assert text.index("## Task mode: PR revision") < text.index(original_prompt)
    assert "The implementation has already been written" in text
    assert "Continue the existing branch and PR" in text
    assert head in text and ws.branch in text and pr.html_url in text
    diff_path = ws.path / f".fleet-revision-diff-{attempt.id}.patch"
    assert diff_path.name in text
    assert "-VALUE = 1\n+VALUE = 2" in diff_path.read_text()
    assert "preserve nulls" in text
    assert not git("status", "--porcelain", cwd=ws.path).strip()


async def test_initial_implementation_is_not_given_a_revision_brief(sentinel_env):
    s = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    context = await s.write_context_pack(run, attempt, ws, prompt_path=Path("prompts/fix.md"))
    assert "## Task mode: PR revision" not in context.read_text()
    assert not (ws.path / f".fleet-revision-diff-{attempt.id}.patch").exists()


@pytest.mark.parametrize("workflow", ["uitest", "recap", "custom-report"])
async def test_report_retry_is_not_a_pr_revision(sentinel_env, workflow):
    s = sentinel_env["sentinel"]
    s._deliverable = "report"
    run = sentinel_env["run"].model_copy(update={"workflow": workflow})
    attempt = sentinel_env["attempt"]
    ws = await s.provision(run, attempt, branch=attempt.branch)
    brief = (await s.write_context_pack(
        run, attempt, ws, hold_comment="Use browser batches and report all unexecuted cases"
    )).read_text()
    assert "## Task mode: PR revision" not in brief
    assert "Continue the existing branch and PR" not in brief
    assert "Use browser batches and report all unexecuted cases" in brief
    assert brief.count("Use browser batches and report all unexecuted cases") == 1
    assert "it becomes the PR body" not in brief
    assert "## Reviewer hold" not in brief
    assert "## Task mode: report" in brief
    assert not (ws.path / f".fleet-revision-diff-{attempt.id}.patch").exists()


async def test_report_brief_preserves_human_input_and_archives_generated_history(sentinel_env):
    from fleet.gitea import Comment

    s = sentinel_env["sentinel"]
    s._deliverable = "report"
    run = sentinel_env["run"].model_copy(update={
        "workflow": "uitest", "overrides": {"instruction": "Keep the original time limits"}
    })
    attempt = sentinel_env["attempt"]
    gitea = sentinel_env["gitea"]
    await gitea.comment(REPO, 1, "Old generated retry: inspect an empty diff")
    comments = gitea.comments_for(REPO, 1) + [
        Comment(id=9891, user="operator", created_at="now", body="Check the saved search control"),
        Comment(id=9892, user="former-bot", created_at="before", body=(
            f"<!-- fleet:uitest-report run={run.id} attempt={run.id}.0 partial -->\nOld partial table"
        )),
    ]

    async def list_comments(*args):
        return comments

    gitea.list_comments = list_comments
    ws = await s.provision(run, attempt, branch=attempt.branch)
    brief = (await s.write_context_pack(run, attempt, ws)).read_text()
    history = ws.path / f".fleet-report-history-{attempt.id}.md"
    for current in ("Check the saved search control", "Keep the original time limits"):
        assert current in brief
    for old in ("Old generated retry: inspect an empty diff", "Old partial table"):
        assert old not in brief
        assert old in history.read_text()
    assert history.name in brief
    assert "## Issue:" in brief


async def test_routine_review_keeps_current_requirements_and_archives_automated_history(sentinel_env):
    from fleet.gitea import Comment
    from fleet.workflow import PodSpec

    s, store = sentinel_env["sentinel"], sentinel_env["store"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    run = run.model_copy(update={"overrides": {"instruction": "Keep the download behavior"}})
    s._pod = PodSpec(read_only=True, prompt="prompts/critic.md")
    gitea = sentinel_env["gitea"]
    await gitea.comment(REPO, 1, "Old automated repair: copy tests by hand")
    comments = gitea.comments_for(REPO, 1)
    comments.append(Comment(id=9876, user="operator", created_at="now", body="Also preserve null handling"))
    comments.append(
        Comment(
            id=9877,
            user="old-service-account",
            created_at="before",
            body=f"<!-- fleet:run={run.id} -->\nHistorical Fleet hold",
        )
    )

    # FakeGitea's list accessor returns a copy; use its public response via a stub.
    async def list_comments(*args):
        return comments

    gitea.list_comments = list_comments
    await store.add_event(
        attempt.id,
        EventKind.EVIDENCE,
        {
            "type": "tests-red-green",
            "ok": True,
            "cmd": "old-check",
            "artifact_path": "/old.log",
        },
    )
    await store.add_event(
        attempt.id,
        EventKind.EVIDENCE,
        {
            "type": "tests-red-green",
            "ok": False,
            "cmd": "current-check",
            "artifact_path": "/new.log",
        },
    )
    await store.add_event(
        attempt.id,
        EventKind.EVIDENCE,
        {
            "type": "acceptance-plan",
            "ok": True,
            "plan": {
                "expected_behavior": "Downloads work",
                "reproduction": "Click Download",
                "checks": ["Test null handling"],
                "scope": ["src/report.py"],
                "risks": "Tenant isolation",
            },
        },
    )
    await store.add_event(
        attempt.id,
        EventKind.VERIFY,
        {
            "gaps": ["tests-red-green"],
            "outcome": "to-review",
        },
    )
    ws = await s.provision(run, attempt, branch=attempt.branch)
    (ws.path / "src/thing.py").write_text("VALUE = 2\n")
    git("add", "src/thing.py", cwd=ws.path)
    git("commit", "-m", "fix value", cwd=ws.path)
    context = await s.write_context_pack(
        run, attempt, ws, prompt_path=Path("prompts/critic.md"), hold_comment="Current hold: verify null"
    )
    brief = context.read_text()
    assert "## Task mode: PR revision" not in brief
    assert git("rev-parse", "HEAD", cwd=ws.path).strip() in brief
    diff_path = ws.path / f".fleet-review-diff-{attempt.id}.patch"
    assert diff_path.name in brief
    assert "-VALUE = 1\n+VALUE = 2" in diff_path.read_text()
    assert "src/thing.py" in diff_path.read_text()
    history = ws.path / f".fleet-review-history-{attempt.id}.md"
    assert "Old automated repair: copy tests by hand" not in brief
    assert "Old automated repair: copy tests by hand" in history.read_text()
    assert "Historical Fleet hold" not in brief and "Historical Fleet hold" in history.read_text()
    assert history.name in brief
    for required in (
        "Also preserve null handling",
        "Keep the download behavior",
        "Downloads work",
        "Tenant isolation",
        "Current hold: verify null",
        "Evidence gaps recorded by the verifier",
    ):
        assert required in brief
    assert '"cmd": "current-check"' in brief and '"ok": false' in brief
    assert '"cmd": "old-check"' not in brief
    assert '"cmd": "old-check"' in history.read_text()
    git("add", "-A", cwd=ws.path)
    assert not git("status", "--porcelain", cwd=ws.path).strip()

    await store.add_event(
        attempt.id,
        EventKind.VERIFY,
        {
            "gaps": [],
            "outcome": "to-review",
            "reason": "checklist inputs unavailable",
        },
    )
    brief = (await s.write_context_pack(run, attempt, ws, prompt_path=Path("prompts/critic.md"))).read_text()
    assert "checklist inputs unavailable" in brief
    assert "not a passing verification" in brief

    git("update-ref", "-d", "refs/remotes/origin/master", cwd=ws.path)
    git("branch", "-D", "master", cwd=ws.path)
    brief = (await s.write_context_pack(run, attempt, ws, prompt_path=Path("prompts/critic.md"))).read_text()
    assert "do not approve an unknown comparison" in brief
    assert "Complete committed diff:" not in brief


async def test_review_history_cannot_overwrite_repository_file(sentinel_env):
    from fleet.workflow import PodSpec

    s = sentinel_env["sentinel"]
    run, attempt = sentinel_env["run"], sentinel_env["attempt"]
    s._pod = PodSpec(read_only=True, prompt="prompts/critic.md")
    ws = await s.provision(run, attempt, branch=attempt.branch)
    history = ws.path / f".fleet-review-history-{attempt.id}.md"
    history.write_text("source\n")
    git("add", history.name, cwd=ws.path)
    git("commit", "-m", "source history", cwd=ws.path)
    with pytest.raises(sentinel_mod.SentinelError, match="source or a symlink"):
        await s.write_context_pack(run, attempt, ws, prompt_path=Path("prompts/critic.md"))
    assert history.read_text() == "source\n"
