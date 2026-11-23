"""Pod-to-pod coordination: `claim`, `release`, `claims`, `announce`, `inbox` (§6a).

Pods talk through the ledger, not through sockets. A claim is *advisory*: it
never blocks a write, it makes an overlap visible to both pods, so two runs
editing one config file at once shows up as a contested claim both agents can
read instead of as a merge conflict nobody saw coming.

Overlap is deliberately over-eager (see `globs_overlap`): a false "contested"
costs one note in a tool result, a missed one costs a conflict.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from fnmatch import fnmatch
from typing import Any

from fleet.mcp_tools.context import ToolContext, ToolError
from fleet.model import EventKind
from fleet.store import Claim

#: `fleet.events.kind` for a broadcast; alias kept for existing importers.
ANNOUNCE_KIND = EventKind.ANNOUNCE
#: What `announce` accepts (spec §6 table).
ANNOUNCE_KINDS = ("changing", "done", "blocked", "outcome")
#: Longest Gitea comment an `outcome` announce mirrors.
MIRROR_CHARS = 500
#: Where a glob stops being literal.
_WILDCARD_RE = re.compile(r"[*?\[]")


def _normalize(glob: str) -> str:
    """Repo-relative, posix, no leading `./`; a trailing `/` means 'everything under'."""
    g = str(glob).strip().replace("\\", "/")
    while g.startswith("./"):
        g = g[2:]
    return f"{g}*" if g.endswith("/") else g


def literal_prefix(glob: str) -> str:
    """The part of a glob before its first wildcard (`client/src/**` → `client/src/`)."""
    match = _WILDCARD_RE.search(glob)
    return glob if match is None else glob[: match.start()]


def _path_prefix_of(a: str, b: str) -> bool:
    """True when `a` is `b` or a parent directory of `b`."""
    if not a:
        return False
    return b == a or b.startswith(a if a.endswith("/") else a + "/")


def globs_overlap(a: str, b: str) -> bool:
    """Do two claim globs plausibly cover a common path?

    The rule (recorded in DECISIONS): fnmatch **either way** between one glob and
    the other's literal prefix, plus path-prefix containment of the two literal
    prefixes. Exact and cheap enough to run on every claim; over-eager by design.
    """
    ga, gb = _normalize(a), _normalize(b)
    if ga == gb:
        return True
    pa, pb = literal_prefix(ga), literal_prefix(gb)
    if not pa or not pb:
        # A wildcard-leading glob (`**/config.py`, `*.py`, `?rc/x.py`) has no
        # literal prefix to anchor on, and can match at any depth — `**/config.py`
        # really does cover `src/**`. With nothing to compare, the over-eager
        # answer is the correct one: a false `contested` costs one note, a missed
        # one costs the merge conflict §6a exists to prevent.
        return True
    if fnmatch(pa, gb) or fnmatch(pb, ga):
        return True
    return _path_prefix_of(pa, pb) or _path_prefix_of(pb, pa)


def _claim_view(claim: Claim, *, now: datetime | None = None) -> dict[str, Any]:
    at = claim.created_at
    moment = now or datetime.now(UTC)
    return {
        "attempt": claim.attempt_id,
        "run": claim.run_id,
        "name": claim.run_name,
        "path_glob": claim.path_glob,
        "note": claim.note,
        "contested": claim.contested,
        "age_s": int((moment - at).total_seconds()) if at else None,
        "created_at": at.isoformat() if at else None,
    }


def _parse_since(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError as exc:
        raise ToolError(f"since must be an ISO-8601 timestamp: {value!r}") from exc
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


async def _run_name(ctx: ToolContext) -> str:
    run = await ctx.store.get_run(ctx.run_id)
    return run.name if run else ctx.run_id


def _repo_filter(ctx: ToolContext, args: Mapping[str, Any]) -> str | None:
    """`repo` argument, then this attempt's repo, then 'every repo'."""
    asked = str(args.get("repo") or "").strip()
    if asked in ("*", "all"):
        return None
    return asked or (ctx.repo or None)


# ----------------------------------------------------------------------- tools


async def claim(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    paths: Sequence[str] = [str(p).strip() for p in (args.get("paths") or []) if str(p).strip()]
    if not paths:
        raise ToolError("claim needs at least one path glob")
    note = str(args.get("note") or "").strip() or None

    foreign = await ctx.store.active_claims(ctx.repo or None, exclude_attempt=ctx.attempt_id)
    now = datetime.now(UTC)
    conflicts: list[dict[str, Any]] = []
    recorded: list[dict[str, Any]] = []
    for glob in paths:
        overlapping = [c for c in foreign if globs_overlap(glob, c.path_glob)]
        for other in overlapping:
            view = _claim_view(other, now=now)
            view["overlaps"] = glob
            conflicts.append(view)
        row = await ctx.store.add_claim(ctx.attempt_id, ctx.repo, glob, note=note, contested=bool(overlapping))
        recorded.append({"path_glob": row.path_glob, "contested": row.contested})

    ctx.note(claims=len(recorded), contested=bool(conflicts))
    return {"ok": True, "claims": recorded, "conflicts": conflicts, "contested": bool(conflicts)}


async def release(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    paths = [str(p).strip() for p in (args.get("paths") or []) if str(p).strip()] or None
    released = await ctx.store.release_claims(ctx.attempt_id, paths)
    ctx.note(released=released)
    return {"ok": True, "released": released, "paths": paths}


async def claims(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    now = datetime.now(UTC)
    rows = await ctx.store.active_claims(_repo_filter(ctx, args))
    return {
        "ok": True,
        "claims": [{**_claim_view(c, now=now), "mine": c.attempt_id == ctx.attempt_id} for c in rows],
    }


async def announce(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    text = str(args.get("text") or "").strip()
    kind = str(args.get("kind") or "").strip()
    if not text:
        raise ToolError("announce needs text")
    if kind not in ANNOUNCE_KINDS:
        raise ToolError(f"announce kind must be one of {', '.join(ANNOUNCE_KINDS)}")

    name = await _run_name(ctx)
    await ctx.store.add_event(
        ctx.attempt_id,
        EventKind.ANNOUNCE,
        {"attempt": ctx.attempt_id, "run": ctx.run_id, "name": name, "repo": ctx.repo, "kind": kind, "text": text},
    )

    mirrored, mirror_error = False, None
    if kind == "outcome" and ctx.gitea is not None and ctx.issue:
        try:
            await ctx.gitea.comment(ctx.repo, ctx.issue, text[:MIRROR_CHARS], marker=ctx.marker)
            mirrored = True
        except Exception as exc:  # the broadcast already landed; the mirror is a courtesy
            mirror_error = f"{type(exc).__name__}: {exc}"
    ctx.note(kind=kind, mirrored=mirrored)
    return {"ok": True, "kind": kind, "mirrored": mirrored, "mirror_error": mirror_error}


async def inbox(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    """Announces, contested-claim notices and anything a human said, since a cursor.

    Human messages ignore `since`: they are delivered once, by cursor, and a
    pod polling its inbox with an old cursor must not be told twice.
    """
    since = _parse_since(args.get("since"))
    now = datetime.now(UTC)
    messages: list[dict[str, Any]] = []
    latest = since

    for said in await ctx.take_messages():
        messages.append({"type": "message", **said})

    for event in reversed(await ctx.store.list_events(kind=EventKind.ANNOUNCE, since=since, limit=200)):
        payload = event.payload
        if ctx.repo and payload.get("repo") != ctx.repo:
            continue
        if event.attempt_id == ctx.attempt_id or (since is not None and event.ts <= since):
            continue
        messages.append(
            {
                "type": "announce",
                "ts": event.ts.isoformat(),
                "attempt": event.attempt_id,
                "run": payload.get("run"),
                "name": payload.get("name"),
                "kind": payload.get("kind"),
                "text": payload.get("text"),
            }
        )
        latest = event.ts if latest is None or event.ts > latest else latest

    active = await ctx.store.active_claims(ctx.repo or None)
    mine = [c for c in active if c.attempt_id == ctx.attempt_id]
    for row in active:
        if not row.contested or (since is not None and (row.created_at is None or row.created_at <= since)):
            continue
        messages.append(
            {
                "type": "contested",
                "ts": row.created_at.isoformat() if row.created_at else None,
                **_claim_view(row, now=now),
                "mine": row.attempt_id == ctx.attempt_id,
                "overlaps_mine": any(globs_overlap(row.path_glob, m.path_glob) for m in mine),
            }
        )
        if row.created_at and (latest is None or row.created_at > latest):
            latest = row.created_at

    messages.sort(key=lambda m: m.get("ts") or "")
    return {
        "ok": True,
        "count": len(messages),
        "cursor": (latest or now).isoformat(),
        "messages": messages,
    }


HANDLERS = {
    "claim": claim,
    "release": release,
    "claims": claims,
    "announce": announce,
    "inbox": inbox,
}

__all__ = ["ANNOUNCE_KIND", "ANNOUNCE_KINDS", "HANDLERS", "globs_overlap", "literal_prefix"]


# Crew messages remain internal ledger operations. They grant no repository
# write, push, merge, or external-comment permission to a reviewer.
async def crew_send(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    recipient = str(args.get("recipient") or "").strip()
    if not recipient:
        raise ToolError("crew.send needs a recipient task, run, or attempt")
    return await _crew_send(ctx, args, recipient=recipient)


async def crew_broadcast(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    return await _crew_send(ctx, args)


async def _crew_send(
    ctx: ToolContext,
    args: Mapping[str, Any],
    *,
    recipient: str | None = None,
    kind: str = "message",
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    text = str(args.get("text") or "").strip()
    if not text or len(text) > 16000:
        raise ToolError("message text must contain 1..16000 characters")
    try:
        message = await ctx.store.send_crew_message(
            ctx.attempt_id,
            text,
            recipient=recipient,
            kind=kind,
            payload=payload,
            reply_to=int(args["reply_to"]) if args.get("reply_to") is not None else None,
            client_key=str(args.get("client_key") or "").strip() or None,
        )
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    return {"ok": True, "message": message}


async def crew_inbox(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    try:
        page = await ctx.store.crew_inbox(
            ctx.attempt_id,
            after=int(args.get("cursor") or 0),
            limit=int(args.get("limit", 20)),
            include_acknowledged=bool(args.get("include_acknowledged", False)),
        )
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    members = await ctx.store.crew_members(page["crew_id"])
    # Use a separate key from legacy human messages; the dispatcher cannot
    # overwrite a paginated crew inbox while delivering fleet say traffic.
    page["crew_messages"] = page.pop("messages")
    return {"ok": True, **page, "members": members}


async def crew_ack(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    return await _crew_respond(ctx, args, disposition="acknowledged")


async def crew_respond(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    disposition = str(args.get("decision") or "")
    if disposition not in ("accepted", "rejected"):
        raise ToolError("handoff decision must be accepted or rejected")
    return await _crew_respond(ctx, args, disposition=disposition)


async def _crew_respond(
    ctx: ToolContext,
    args: Mapping[str, Any],
    *,
    disposition: str,
) -> dict[str, Any]:
    try:
        receipt = await ctx.store.acknowledge_crew_message(
            ctx.attempt_id,
            int(args.get("message_id") or 0),
            disposition=disposition,
            reason=str(args.get("reason") or "").strip(),
        )
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    return {"ok": True, "receipt": receipt}


async def crew_handoff(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    recipient = str(args.get("recipient") or "").strip()
    sha = str(args.get("sha") or "").strip()
    artifacts = args.get("artifacts") or []
    conditions = args.get("acceptance_conditions") or []
    evidence = args.get("evidence") or []
    unresolved = args.get("unresolved_questions") or []
    if not recipient:
        raise ToolError("handoff needs a recipient")
    if not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", sha):
        raise ToolError("handoff needs a full revision SHA")
    if not isinstance(artifacts, list) or not artifacts or not all(isinstance(v, str) and v.strip() for v in artifacts):
        raise ToolError("handoff needs nonempty artifact references")
    if (
        not isinstance(conditions, list)
        or not conditions
        or not all(isinstance(v, str) and v.strip() for v in conditions)
    ):
        raise ToolError("handoff needs explicit acceptance conditions")
    if not isinstance(evidence, list) or not isinstance(unresolved, list):
        raise ToolError("evidence and unresolved_questions must be lists")
    return await _crew_send(
        ctx,
        {**args, "text": args.get("summary")},
        recipient=recipient,
        kind="handoff",
        payload={
            "sha": sha.lower(),
            "artifacts": artifacts,
            "evidence": evidence,
            "unresolved_questions": unresolved,
            "acceptance_conditions": conditions,
        },
    )


async def crew_status(ctx: ToolContext, args: Mapping[str, Any]) -> dict[str, Any]:
    try:
        status = await ctx.store.crew_message_status(ctx.run_id, int(args.get("message_id") or 0))
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    return {"ok": True, **status}


HANDLERS.update(
    {
        "crew.send": crew_send,
        "crew.broadcast": crew_broadcast,
        "crew.inbox": crew_inbox,
        "crew.ack": crew_ack,
        "crew.handoff": crew_handoff,
        "crew.respond": crew_respond,
        "crew.status": crew_status,
    }
)
