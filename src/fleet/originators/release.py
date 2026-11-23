"""The nightly prod release check (docs/AUTOMATIONS.md §5.5).

Files one issue a night. That issue is the run: the loop's label scan sees
`fleet:release`, opens a run on the `release` workflow, and the workflow's
host-side stages do the validating. Nothing here calls prod and nothing here
spends tokens — an originator only proposes.

The issue is also the durable state, which is why the sha being validated is
written into the title. Six weeks later, "Release check 2026-10-04 — prod
a1b2c3d" says what was on prod that night without anyone having to reconstruct
it from deploy logs that have since rotated.
"""

from __future__ import annotations

import contextlib
from typing import Any

from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

#: Where the sha in the title comes from. Prod deploys from master's head on
#: every merge, so master's head *is* what should be on prod — and when it is
#: not, that mismatch is itself worth seeing in the title.
DEFAULT_BRANCH = "master"

#: What the fleet's own configuration says it will do tonight. Read here only
#: to write it into the issue body: the arming decision belongs to
#: `fleet.actions.release.armed_mode`, which reads config directly, so nothing
#: downstream trusts this text.
MODE_NOTES = {
    "validate": "validate only — a failure opens this issue at priority:critical and stops there.",
    "validate-rollback": "validate, and on failure roll prod back automatically via corner's rollback.yml.",
    "train": "release train (designed, not built — see docs/RUNBOOK.md).",
}


@register("release")
class ReleaseOriginator:
    """One `fleet:release` issue per day, per `automations[].cron`."""

    name = "release"

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        date = ctx.now.date().isoformat()
        repo = ctx.repo
        sha = await self._head_sha(ctx, repo)
        short = sha[:7] if sha else "unknown"
        mode = str(ctx.params.get("mode") or "validate")
        label = ctx.automation.trigger_label or "fleet:release"

        body = "\n".join(
            [
                f"Nightly validation of **{repo}** production, {date}.",
                "",
                f"- **Prod commit (master head):** `{sha or 'unknown'}`",
                f"- **Mode:** `{mode}` — {MODE_NOTES.get(mode, 'unknown mode; treated as validate.')}",
                "",
                "Checks (host-side, no pod, no tokens):",
                "",
                "| stage | what it proves |",
                "|---|---|",
                "| `validate.http` | client `/api/health`, MCP `/health` + `/health/full`, "
                "and one authenticated chat round trip |",
                "| `validate.ui` | the `uitest` suite against prod's read-only scenarios |",
                "| `validate.telemetry` | no 5xx on a non-health route in the window, per Loki |",
                "",
                "The result is commented here. A clean run closes this issue; a failed one keeps it "
                "open at `priority:critical` with the failing stage's detail.",
            ]
        )

        return [
            Proposal(
                title=f"Release check {date} — prod {short}",
                body=body,
                labels=[label],
                key=f"release:{date}",
                repo=repo,
                # A second firing on the same day (a restart with
                # `fire_on_start`, a hand-run `fleet automations run release`)
                # must not open a second issue: one night, one check.
                on_duplicate="bump",
            )
        ]

    @staticmethod
    async def _head_sha(ctx: OriginateContext, repo: str) -> str:
        """Master's head, or `""`.

        A Gitea that will not answer is not a reason to skip the night's
        validation — the sha is a label on the work, not the work — so this
        degrades to an empty string and the title says `unknown`.
        """
        branch = str(ctx.params.get("branch") or DEFAULT_BRANCH)
        with contextlib.suppress(Exception):
            sha: Any = await ctx.gitea.head_sha(repo, branch)
            return str(sha or "")
        ctx.log.warning("release: could not read %s head of %s; filing with an unknown sha", branch, repo)
        return ""


__all__ = ["DEFAULT_BRANCH", "MODE_NOTES", "ReleaseOriginator"]
