"""`@fleet` in a comment starts a run on that issue (docs/AUTOMATIONS.md §5.8).

Every other originator *files an issue* and lets the label scan pick it up.
This one has nothing to file: the issue already exists and a human just asked
for it in a comment, so it opens the run directly through `ctx.queue_run` and
acks on the issue. It is the only originator that writes to Gitea from
`produce`, and `Originator`'s docstring says so.

Three cases, in the order they are checked:

* **A run is already open on that issue** — the comment is delivered to the
  live pod as a `message` event (the `fleet say` path), because interrupting a
  pod mid-attempt to start a second one on the same branch is not a thing the
  ledger allows and not a thing a human means.
* **The comment is on a pull request** — PRs are numbered with issues in Gitea,
  so the comment arrives here with the PR's number. The run belongs on the
  *issue* the PR is for, resolved from `refs #N` / `closes #N` in the PR body,
  or from the `fix/issue-<N>-…` branch fleet itself named.
* **Otherwise** — a new run on that issue, with the comment text carried into
  `CONTEXT.md` as "Operator instruction" (`runs.overrides.instruction`).

Dedup is by comment id in `fleet.origins` (`comment:<id>`, `on_duplicate:
ignore`): `since` is a coarse filter that a clock skew or a re-fired schedule
can defeat, and acting twice on one comment means two acks and, worse, two
runs. A comment the trigger cannot act on is recorded too — retrying it every
60 seconds forever would be a log flood, not a recovery.
"""

from __future__ import annotations

import contextlib
import re
from typing import Any

from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

#: Marker on the ack comment, so a human (and this originator's own
#: bot-comment filter) can tell fleet's reply from a person's.
ACK_MARKER = "fleet:ack"

#: `fleet.origins.originator` for this trigger, and the prefix of its keys.
ORIGINATOR = "mention"

#: Logins whose comments are never triggers, whatever they contain. The bot's
#: own login is added from `cfg.gitea.bot_login` at scan time: fleet quoting a
#: rejection reason that itself said "@fleet" must not start a run, and neither
#: must its own ack.
BOT_LOGINS = frozenset({"fleet", "fleet-bot", "fleetd"})

#: `@fleet` as a whole word. Not a mention: `@fleeting` (the `\b`), an email
#: address like `ops@fleet.example.com` (the lookbehind — the `@` must not
#: follow a word character), or a dotted name like `@fleet.origins` (the
#: lookahead). Still a mention: `@fleet,` and `@fleet.` ending a sentence.
MENTION_TEMPLATE = r"(?<![\w./-])@{name}\b(?!\.\w)"

#: `refs #12` / `closes #12` / `fixes #12` in a PR body — how a PR says which
#: issue it is for. The sentinel writes `refs #N` into every PR it opens.
LINKED_ISSUE_RE = re.compile(r"\b(?:refs|ref|closes|close|fixes|fix|resolves|resolve)\s+#(\d+)\b", re.IGNORECASE)

#: `fix/issue-1234-slug` — the branch name the sentinel gives every run, and
#: the fallback when a PR body says nothing.
BRANCH_ISSUE_RE = re.compile(r"issue-(\d+)")


def mention_logins(bot_login: str | None) -> list[str]:
    """The handles that count as a mention: `@fleet` plus the bot's own login."""
    names = ["fleet"]
    login = (bot_login or "").strip()
    if login and login not in names:
        names.append(login)
    return names


def mentions_fleet(body: str, logins: list[str]) -> bool:
    """Does this comment address the fleet by name?"""
    text = body or ""
    return any(re.search(MENTION_TEMPLATE.format(name=re.escape(name)), text, re.IGNORECASE) for name in logins)


def linked_issue(*, body: str = "", branch: str = "") -> int | None:
    """The issue a PR is for: `refs #N` in its body, else its `issue-N` branch."""
    match = LINKED_ISSUE_RE.search(body or "")
    if match:
        return int(match.group(1))
    match = BRANCH_ISSUE_RE.search(branch or "")
    return int(match.group(1)) if match else None


def instruction_of(body: str, logins: list[str]) -> str:
    """The comment as the pod should read it: the `@handle` tokens taken out.

    The handle is addressing, not content — leaving it in a `CONTEXT.md`
    section called "Operator instruction" reads like a request to mention
    someone. Everything else, including newlines, is kept verbatim: a human who
    pasted a stack trace into the comment meant the stack trace.
    """
    text = body or ""
    for name in logins:
        text = re.sub(MENTION_TEMPLATE.format(name=re.escape(name)), "", text, flags=re.IGNORECASE)
    return text.strip()


@register("mention")
class MentionOriginator:
    """Opens runs from `@fleet` comments. Files nothing, so `produce` returns `[]`."""

    name = ORIGINATOR

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        """Act on every new mention, then propose nothing.

        One comment raising must not cost the rest of the firing: a PR whose
        body cannot be read, an issue that was deleted between the listing and
        the lookup, a pod that ended a millisecond ago. Each comment is handled
        inside its own guard, exactly as the loop guards each automation.
        """
        logins = mention_logins(getattr(ctx.cfg.gitea, "bot_login", None))
        bots = BOT_LOGINS | {name.lower() for name in logins[1:]}
        for repo in ctx.repos:
            try:
                comments = await ctx.gitea.list_repo_comments(repo, since=ctx.since)
            except Exception as exc:  # noqa: BLE001 - one unreachable repo must not stop the others
                ctx.log.warning("mention: listing comments in %s failed: %s", repo, exc)
                continue
            for comment in comments:
                if (comment.user or "").lower() in bots:
                    continue
                if not mentions_fleet(comment.body, logins):
                    continue
                try:
                    await self._handle(ctx, repo, comment, logins)
                except Exception as exc:  # noqa: BLE001 - one bad comment must not stop the firing
                    ctx.log.warning("mention: %s comment %s failed: %s", repo, comment.id, exc)
        return []

    async def _handle(self, ctx: OriginateContext, repo: str, comment: Any, logins: list[str]) -> None:
        key = f"comment:{comment.id}"
        if await ctx.store.get_origin(ORIGINATOR, key) is not None:
            return

        number = int(getattr(comment, "issue", 0) or 0)
        issue = await self._target_issue(ctx, repo, number)
        if issue is None:
            ctx.log.info("mention: %s#%s is a PR with no linked issue; ignoring comment %s", repo, number, comment.id)
            await ctx.store.record_origin(ORIGINATOR, key, repo, number)
            return

        by = f"mention:{comment.user or 'someone'}"
        instruction = instruction_of(comment.body, logins) or "(no instruction beyond the mention)"

        open_run = await ctx.store.get_open_run(repo, issue)
        if open_run is not None:
            await self._say(ctx, open_run, instruction, by)
            await ctx.store.record_origin(ORIGINATOR, key, repo, issue)
            await self._ack(ctx, repo, issue, f"Passed on to the running pod on `{open_run.id}`.")
            return

        if ctx.queue_run is None:  # pragma: no cover - the loop always binds it
            ctx.log.warning("mention: no queue_run bound; cannot open a run for %s#%s", repo, issue)
            return
        result = await ctx.queue_run(repo, issue, by=by, instruction=instruction)
        await ctx.store.record_origin(ORIGINATOR, key, repo, issue)
        ctx.log.info("mention: %s opened run %s on %s#%s", by, result.get("run"), repo, issue)
        await self._ack(ctx, repo, issue, f"Run `{result.get('run')}` queued.")

    async def _target_issue(self, ctx: OriginateContext, repo: str, number: int) -> int | None:
        """`number` itself for an issue; the issue a PR is for; `None` when unresolvable."""
        if number <= 0:
            return None
        pull = None
        with contextlib.suppress(Exception):
            pull = await ctx.gitea.get_pull(repo, number)
        if pull is None:
            return number
        return linked_issue(body=getattr(pull, "body", "") or "", branch=getattr(pull, "head_branch", "") or "")

    async def _say(self, ctx: OriginateContext, run: Any, text: str, by: str) -> None:
        """Deliver the comment to the pod that is already working (the `fleet say` path)."""
        attempt = await ctx.store.latest_attempt(run.id)
        if attempt is None:  # pragma: no cover - an open run always has an attempt
            return
        await ctx.store.add_message(attempt.id, text, by)

    async def _ack(self, ctx: OriginateContext, repo: str, issue: int, what: str) -> None:
        """Say what happened, on the issue. Best-effort: the run is already real."""
        with contextlib.suppress(Exception):
            await ctx.gitea.comment(repo, issue, what, marker=ACK_MARKER)


__all__ = [
    "ACK_MARKER",
    "BOT_LOGINS",
    "ORIGINATOR",
    "MentionOriginator",
    "instruction_of",
    "linked_issue",
    "mention_logins",
    "mentions_fleet",
]
