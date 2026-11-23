"""`fleet demo --seed` — a believable scene in an empty ledger.

`fleet watch` against a fresh database is an empty box, which is useless both
for development and for the screenshots the PR needs.  This module writes one
plausible afternoon: six runs in mixed states (including a `needs_answer` pod
and a parked attempt whose failure class is `infra`), two hours of events so the
tokens/min graph and the 24h heat strips have something to draw, two open
questions, a held/advisory pair, and a contested claim between two active pods
with the `announce` that goes with it (spec §6a).

It is a *fixture*, not part of the daemon: it is the only module outside
`store.py` that issues SQL, and only to backdate what it just wrote — the events
table stamps `now()` and the store has no ts parameter by design (recorded in
docs/DECISIONS.md).
"""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from fleet.cli.client import HEARTBEAT_KEY
from fleet.mcp_tools.coord_ops import ANNOUNCE_KIND
from fleet.model import TERMINAL_STATES, EventKind, FailureClass, ModelRef, Outcome, Route, State
from fleet.store import RunConflict, Store

#: kv row that says a demo scene was seeded (and which runs it created).
DEMO_KEY = "demo_seed"

REPO = "cornerstone/corner"
NODE = "fleet-1"
#: Lease TTL for the seeded pods (the real one is `lease.ttl_s`, 90s).
DEMO_LEASE_TTL_S = 900

IC_MODEL = ModelRef(
    name="Qwen3.8-27B-FP8",
    endpoint="http://10.0.3.31:8000/v1",
    tier="ic",
    ctx_tokens=262_144,
    caps=["tools", "vision"],
    probe_ok=True,
)
REVIEW_MODEL = ModelRef(
    name="claude-opus-5",
    endpoint="http://10.0.3.30:4000",
    tier="review",
    ctx_tokens=200_000,
    caps=["tools"],
    probe_ok=True,
)

#: The scene. `age_s` is how long ago the attempt started.
SCENE: tuple[dict[str, Any], ...] = (
    {
        "issue": 1349,
        "title": "Dead package report button",
        "n": 2,
        "state": State.RUNNING,
        "model": IC_MODEL,
        "harness": "dsh",
        "tokens": (900_000, 200_000, 210_000),
        "age_s": 18 * 60,
        "leased": True,
        "change_class": "code-shaped",
        "merit": ("p1", "low", "client"),
    },
    {
        "issue": 1385,
        "title": "Campaign status board drops the second page",
        "n": 1,
        "state": State.CI_WAIT,
        "model": REVIEW_MODEL,
        "harness": "claude-code",
        "tokens": (300_000, 60_000, 40_000),
        "age_s": 41 * 60,
        "change_class": "code-shaped",
        "merit": ("p1", "high", "reports"),
    },
    {
        "issue": 1209,
        "title": "Broker listing price per SF is ambiguous",
        "n": 1,
        "state": State.NEEDS_ANSWER,
        "model": IC_MODEL,
        "harness": "dsh",
        "tokens": (300_000, 70_000, 50_000),
        "age_s": 9 * 60,
        "leased": True,
        "change_class": "ui",
        "merit": ("p1", "low", "listings"),
    },
    {
        "issue": 1402,
        "title": "Report review stage crashes on empty slots",
        "n": 3,
        "state": State.PARKED,
        "model": IC_MODEL,
        "harness": "dsh",
        "tokens": (1_400_000, 300_000, 300_000),
        "age_s": 95 * 60,
        "ended_s": 40 * 60,
        "failure_class": FailureClass.INFRA,
        "reason": "fingerprint seen twice: litellm 500 on the model plane",
        "change_class": "risky-diff",
        "merit": ("p1", "low", "reports"),
    },
    {
        "issue": 1420,
        "title": "Chat card has no Edit entry",
        "n": 1,
        "state": State.QUEUED,
        "model": IC_MODEL,
        "harness": "dsh",
        "tokens": (0, 0, 0),
        "age_s": None,
        "change_class": "ui",
        "merit": ("p1", "low", "client"),
    },
    {
        "issue": 1446,
        "title": "Cover asset fallback for property reports",
        "n": 1,
        "state": State.REVIEW,
        "model": IC_MODEL,
        "harness": "dsh",
        "tokens": (520_000, 120_000, 110_000),
        "age_s": 65 * 60,
        "change_class": "code-shaped",
        "merit": ("p1", "low", "reports"),
    },
)

QUESTIONS: tuple[dict[str, Any], ...] = (
    {
        "issue": 1209,
        "qid": "q41",
        "class": "clarify",
        "summary": "Take $/SF from the PropertyDrawer snapshot or from broker My Listings?",
        "options": ["drawer", "listings"],
        "ttl_s": 14_400,
        "age_s": 7 * 60,
    },
    {
        "issue": 1385,
        "qid": "q40",
        "class": "approve",
        "summary": "Deploy to prod after the staging smoke? Touches auth middleware.",
        "options": ["yes", "no", "staging-only"],
        "ttl_s": 14_400,
        "age_s": 48 * 60,
    },
)


async def _last_event_id(store: Store) -> int:
    events = await store.list_events(limit=1)
    return events[0].id if events else 0


async def _backdate(store: Store, stamps: Sequence[tuple[int, datetime]]) -> None:
    """Set explicit timestamps on events this module just wrote."""
    if not stamps:
        return
    async with store.pool.acquire() as conn:
        await conn.executemany("UPDATE fleet.events SET ts = $2 WHERE id = $1", list(stamps))


async def _backdate_attempt(store: Store, attempt_id: str, started: datetime | None, ended: datetime | None) -> None:
    async with store.pool.acquire() as conn:
        await conn.execute(
            "UPDATE fleet.attempts SET started_at = COALESCE($2, started_at), ended_at = COALESCE($3, ended_at) "
            "WHERE id = $1",
            attempt_id,
            started,
            ended,
        )


async def _spread_setup_events(store: Store, after_id: int, base: datetime) -> None:
    """Push the structural events (`attempt.start`, `lease`, …) back before the timeline."""
    async with store.pool.acquire() as conn:
        await conn.execute(
            "UPDATE fleet.events SET ts = $2::timestamptz + make_interval(secs => (id - $1) * 2) WHERE id > $1",
            after_id,
            base,
        )


async def check(store: Store) -> bool:
    """True when a demo scene is present: the marker exists and its runs still do."""
    marker = await store.kv_get(DEMO_KEY)
    if not isinstance(marker, Mapping):
        return False
    run_ids = list(marker.get("runs") or [])
    if not run_ids:
        return False
    for run_id in run_ids:
        if await store.get_run(run_id) is None:
            return False
    return True


async def clear(store: Store) -> int:
    """Close the runs a previous seed left open, so a re-seed does not collide."""
    marker = await store.kv_get(DEMO_KEY)
    run_ids = list(marker.get("runs") or []) if isinstance(marker, Mapping) else []
    closed = 0
    for run_id in run_ids:
        run = await store.get_run(run_id)
        if run is None or run.closed_at is not None:
            continue
        # An attempt still holding its branch keeps the partial unique index busy,
        # so a reseed would collide on `fix/issue-…`; decline it first.
        for attempt in await store.list_attempts(run_id=run_id):
            if attempt.state not in TERMINAL_STATES:
                await store.update_attempt_state(
                    attempt.id, State.DECLINED, outcome=Outcome.DECLINED, reason="demo scene reseeded"
                )
        await store.set_run_state(run_id, State.DECLINED, close=True)
        closed += 1
    await store.kv_set(DEMO_KEY, {"runs": [], "cleared_at": datetime.now(UTC).isoformat()})
    return closed


async def seed(store: Store, *, force: bool = False, seed_value: int = 7) -> dict[str, Any]:
    """Write the scene. Idempotent: an existing scene is kept unless `force`."""
    if await check(store):
        if not force:
            return {"seeded": False, "reason": "a demo scene already exists (use --force to reseed)"}
        await clear(store)

    rng = random.Random(seed_value)
    now = datetime.now(UTC)
    setup_from = await _last_event_id(store)

    await store.upsert_model(IC_MODEL)
    await store.upsert_model(REVIEW_MODEL)
    await store.record_probe(IC_MODEL.name, True, now - timedelta(seconds=40))
    await store.record_probe(REVIEW_MODEL.name, True, now - timedelta(minutes=3))

    run_ids: list[str] = []
    by_issue: dict[int, dict[str, Any]] = {}
    for item in SCENE:
        route = await store.upsert_route(
            Route(
                repo=REPO,
                issue=item["issue"],
                labels_seen=["bug"],
                workflow="bugfix",
                change_class=item["change_class"],
                risk=["ui"] if item["change_class"] == "ui" else [],
                owner="agent",
                required_evidence=["tests-red-green", "build-log"],
                decided_by="triage:rules",
            )
        )
        try:
            run = await store.create_run(REPO, item["issue"], "bugfix", title=item["title"], route_id=route.id)
        except RunConflict:
            continue
        run_ids.append(run.id)

        branch = f"fix/issue-{item['issue']}-{run.name}"[:80]
        attempt = await store.create_attempt(
            run.id,
            item["n"],
            branch=branch if item["state"] is not State.QUEUED else None,
            harness=item["harness"],
            node=NODE,
            model_name=item["model"].name,
            model_endpoint=item["model"].endpoint,
            ctx_reserve=262_144,
            policy={"tools": ["git.status", "git.diff", "git.commit", "git.push", "tests.run", "ask"]},
            prompt_version=item["merit"][0],
            effort=item["merit"][1],
            area=item["merit"][2],
        )
        started = now - timedelta(seconds=item["age_s"]) if item["age_s"] else None
        if item.get("leased"):
            # A fixture lease outlives the real 90s TTL so a seeded scene still
            # shows KV reservations when someone opens the panel minutes later.
            await store.set_lease(
                attempt.id, NODE, DEMO_LEASE_TTL_S, model=item["model"], ctx_reserve=262_144, state=None
            )
        if item["state"] is not State.QUEUED:
            await store.update_attempt_state(attempt.id, State.RUNNING)
        if item["state"] not in (State.QUEUED, State.RUNNING):
            await store.update_attempt_state(
                attempt.id,
                item["state"],
                failure_class=item.get("failure_class"),
                outcome=Outcome.ERROR if item.get("failure_class") else None,
                reason=item.get("reason"),
            )
        tokens_in, tokens_out, tokens_cache = item["tokens"]
        if tokens_in or tokens_out or tokens_cache:
            await store.add_tokens(attempt.id, tokens_in, tokens_out, tokens_cache)
        await _backdate_attempt(
            store,
            attempt.id,
            started,
            now - timedelta(seconds=item["ended_s"]) if item.get("ended_s") else None,
        )
        by_issue[item["issue"]] = {"run": run, "attempt": attempt, "item": item, "started": started}

    # A clean closed run from yesterday: the merit ledger's only positive
    # merged-clean signal (issue 1441, already in the heat strip above).
    hist = by_issue.get(1441)
    if hist is None:
        route = await store.upsert_route(
            Route(
                repo=REPO,
                issue=1441,
                labels_seen=["bug", "area:exports"],
                workflow="bugfix",
                change_class="code-shaped",
                risk=[],
                owner="agent",
                required_evidence=["tests-red-green", "build-log"],
                decided_by="triage:rules",
            )
        )
        run = await store.create_run(
            REPO, 1441, "bugfix", title="Report export drops the summary row", route_id=route.id
        )
        attempt = await store.create_attempt(
            run.id,
            1,
            branch="fix/issue-1441-report-export",
            harness="dsh",
            node=NODE,
            model_name=IC_MODEL.name,
            model_endpoint=IC_MODEL.endpoint,
            ctx_reserve=262_144,
            prompt_version="p1",
            effort="low",
            area="exports",
            policy={"tools": ["git.status", "git.diff", "git.commit", "git.push", "tests.run", "ask"]},
        )
        started = now - timedelta(hours=23)
        await store.update_attempt_state(attempt.id, State.RUNNING)
        await store.update_attempt_state(attempt.id, State.PUSHED)
        await store.update_attempt_state(attempt.id, State.CI_WAIT)
        await store.update_attempt_state(attempt.id, State.REVIEW)
        await store.update_attempt_state(attempt.id, State.MERGED)
        await store.update_attempt_state(attempt.id, State.DONE, outcome=Outcome.DONE)
        await _backdate_attempt(store, attempt.id, started, now - timedelta(hours=21))
        by_issue[1441] = {"run": run, "attempt": attempt, "item": {}, "started": started}
        run_ids.append(run.id)

    # Structural events first, so the hand-written timeline below is the newest by id.
    await _spread_setup_events(store, setup_from, now - timedelta(minutes=125))

    stamps: list[tuple[int, datetime]] = []

    async def event(attempt_id: str | None, kind: EventKind | str, payload: dict[str, Any], age_s: float) -> int:
        event_id = await store.add_event(attempt_id, kind, payload)
        stamps.append((event_id, now - timedelta(seconds=age_s)))
        return event_id

    # --- 24h of coarse history: merges and infra failures for the heat strips ---
    for hours, kind, payload in (
        (21.5, EventKind.FAILURE, {"failure_class": "infra", "reason": "litellm 500"}),
        (20.5, EventKind.FAILURE, {"failure_class": "infra", "reason": "litellm 500"}),
        (7.0, EventKind.MERGE, {"pr": 1441, "sha": "8c1c5b1"}),
        (5.5, EventKind.MERGE, {"pr": 1443, "sha": "b0d2e77"}),
        (3.0, EventKind.FAILURE, {"failure_class": "task", "reason": "no changes produced"}),
    ):
        await event(None, kind, payload, hours * 3600)

    # --- two hours of token spend, so the tokens/min graph has a shape ---
    ic_attempt = by_issue.get(1349, {}).get("attempt")
    for minute in range(118, 0, -1):
        if 55 <= minute <= 70:  # the GPU was borrowed for a while
            continue
        total = int(max(0.0, rng.gauss(42_000, 12_000)))
        await event(
            ic_attempt.id if ic_attempt else None,
            EventKind.BUDGET,
            {"tier": "ic", "model": IC_MODEL.name, "total": total, "in": total // 2, "out": total // 2},
            minute * 60,
        )

    # --- the visible timeline, oldest first so ids and clocks agree ---
    review = by_issue.get(1446)
    parked = by_issue.get(1402)
    ci = by_issue.get(1385)
    running = by_issue.get(1349)
    asked = by_issue.get(1209)

    if parked:
        await event(
            parked["attempt"].id,
            EventKind.FAILURE,
            {"failure_class": "infra", "reason": "litellm 500", "fingerprint": "a91f0c2"},
            75 * 60,
        )
    if review:
        await event(review["attempt"].id, EventKind.PUSH, {"branch": review["attempt"].branch, "commits": 3}, 62 * 60)
        await event(review["attempt"].id, EventKind.CI, {"status": "success", "checks": 5}, 55 * 60)
        await event(
            review["attempt"].id,
            EventKind.VERDICT,
            {"verdict": "advisory", "reason": "no reviewer configured in phase 1", "by": "fleetd"},
            50 * 60,
        )
    if ci:
        await event(ci["attempt"].id, EventKind.PUSH, {"branch": ci["attempt"].branch, "commits": 2}, 44 * 60)
        await event(ci["attempt"].id, EventKind.CI, {"status": "pending", "checks": 4}, 12 * 60)
    if parked:
        await event(
            parked["attempt"].id,
            EventKind.VERDICT,
            {"verdict": "held", "reason": "test asserts nothing (string grep)", "by": "review"},
            42 * 60,
        )
    if running:
        for age, payload in (
            (17 * 60, {"tool": "git.status", "ok": True, "ms": 41}),
            (15 * 60, {"tool": "tests.run", "ok": True, "ms": 51_000, "args": {"against": "base"}}),
            (12 * 60, {"tool": "git.commit", "ok": True, "ms": 120, "args": {"paths": ["client/src/a.tsx"]}}),
            (4 * 60, {"tool": "build.run", "ok": True, "ms": 38_000}),
            (95, {"tool": "tests.run", "ok": True, "ms": 44_000, "args": {"against": "branch"}}),
        ):
            await event(running["attempt"].id, EventKind.TOOL_CALL, payload, age)
        await event(
            running["attempt"].id,
            EventKind.EVIDENCE,
            {"type": "tests-red-green", "ok": True, "artifact_path": "/var/lib/fleet/work/7f3a/tests.log"},
            90,
        )
    if asked:
        await event(asked["attempt"].id, EventKind.TOOL_CALL, {"tool": "git.diff", "ok": True, "ms": 33}, 9 * 60)

    # --- the scene's credit movements (spec 13b) ---
    # The headroom seats the leased attempts booked (three: 262,144 = 65,536 x
    # 4), each re-attempt beyond the first, and the held verdict's burn. These
    # are `budget` events with `{credits, why}` and no token `total`/`tier`, so
    # the tokens/min graph is untouched while `fleet.credits` has a round trip
    # to show on the panel.
    for _issue, target in by_issue.items():
        item = target.get("item") or {}
        if not item.get("merit") or not item.get("model"):
            continue
        attempt = target["attempt"]
        pv, _effort, area = item["merit"]
        key = {"model": item["model"].name, "prompt_version": pv, "area": area}
        started_s = item.get("age_s")
        if item.get("leased") and started_s is not None:
            await event(
                attempt.id,
                EventKind.BUDGET,
                {"credits": -3, "why": "kv_reserve_above_default", "seats": 3, **key},
                max(60.0, started_s - 300),
            )
        for n in range(2, int(item.get("n") or 1) + 1):
            await event(
                attempt.id,
                EventKind.BUDGET,
                {"credits": -1, "why": "attempt_n", "attempt_n": n, **key},
                max(60.0, (started_s or 3600) - 300 * n),
            )
    if parked:
        pv, _effort, area = parked["item"]["merit"]
        await event(
            parked["attempt"].id,
            EventKind.BUDGET,
            {
                "credits": -1,
                "why": "held_verdict",
                "model": IC_MODEL.name,
                "prompt_version": pv,
                "area": area,
            },
            41 * 60,
        )
    if (hist := by_issue.get(1441)) is not None:
        await event(
            hist["attempt"].id,
            EventKind.BUDGET,
            {"credits": -3, "why": "kv_reserve_above_default", "seats": 3, "model": IC_MODEL.name,
             "prompt_version": "p1", "area": "exports"},
            22.5 * 3600,
        )

    # --- pod-to-pod claims (spec §6a): two active pods on overlapping paths ---
    # The first claim is uncontested; the second overlaps it and is recorded
    # `contested` the same way the `claim` tool would record it. A contested
    # pair is what lights up the panel's `⚑ contested` flag in `fleet watch`.
    if running and ci:
        await store.add_claim(running["attempt"].id, REPO, "client/src/**", note="reworking the report view")
        await store.add_claim(ci["attempt"].id, REPO, "client/src/campaign/**", note="the second page", contested=True)
        await event(
            running["attempt"].id,
            ANNOUNCE_KIND,
            {
                "attempt": running["attempt"].id,
                "run": running["run"].id,
                "name": running["run"].name,
                "repo": REPO,
                "kind": "changing",
                "text": "client/src/** — reworking the report view; the status-board pod is in client/src/campaign/**",
            },
            3 * 60,
        )

    # --- open questions (written last so they are the newest events) ---
    for q in QUESTIONS:
        target = by_issue.get(q["issue"])
        if not target:
            continue
        qid = await store.open_question(
            target["attempt"].id,
            {
                "qid": q["qid"],
                "class": q["class"],
                "summary": q["summary"],
                "options": q["options"],
                "ttl_s": q["ttl_s"],
            },
        )
        events = await store.list_events(attempt_id=target["attempt"].id, kind=EventKind.QUESTION, limit=1)
        if events:
            stamps.append((events[0].id, now - timedelta(seconds=q["age_s"])))
        by_issue[q["issue"]]["qid"] = qid

    await _backdate(store, stamps)
    await store.kv_set("paused", False)
    await store.kv_set(HEARTBEAT_KEY, {"ts": now.isoformat(), "node": NODE, "source": "fleet demo --seed"})
    await store.kv_set(DEMO_KEY, {"runs": run_ids, "seeded_at": now.isoformat()})
    return {
        "seeded": True,
        "runs": run_ids,
        "attempts": len(by_issue),
        "questions": [q["qid"] for q in QUESTIONS],
        "events": len(stamps),
    }


__all__ = ["DEMO_KEY", "DEMO_LEASE_TTL_S", "QUESTIONS", "REPO", "SCENE", "check", "clear", "seed"]
