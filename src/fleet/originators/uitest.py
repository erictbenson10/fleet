"""`uitest` — the nightly UI suite, filed as an issue (docs/AUTOMATIONS.md §5.4).

This originator does no testing. It reads `automations/ui-tests.yaml`, decides
which scenarios are allowed against tonight's target, and files **one** issue
carrying that suite. The `uitest` workflow's pod is what opens a browser and
walks it, because host-side code never spends tokens and never drives the app
(§2.4). The issue is the durable state: a restarted daemon re-reads it, a human
can read what was asked for, and the pass/fail table lands as a comment on it.

Two decisions live here rather than in the prompt, because a prompt is advice
and this is policy:

* **Prod runs read-only scenarios only.** `read_only: false` means the scenario
  leaves a row somebody would notice — a saved search, a sent campaign, a mail
  draft. Against `app.example.internal` those are skipped before the pod ever
  sees them, so a model cannot decide to be helpful.
* **No credentials, no pod.** A suite that cannot sign in fails fifteen
  scenarios in a row and files fifteen bugs about a missing password. If
  `UITEST_USERNAME` / `UITEST_PASSWORD` are not in fleetd's environment the
  issue is still filed — an invisible automation is worse than a noisy one — but
  it carries `needs-human`, which `labels.skip` keeps out of the label scan. It
  costs a Gitea issue and no GPU.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

from fleet.originators import register
from fleet.originators.base import OriginateContext, Proposal

#: Where the checked-in suite lives, relative to this repo's root.
DEFAULT_SUITE = "automations/ui-tests.yaml"
#: What `params.target` defaults to. Staging is cloned from prod and nobody's
#: workday runs on it, so a suite that writes is safe there.
DEFAULT_TARGET = "https://app.staging.example.internal"
#: Hosts treated as production: `read_only: false` scenarios never run there.
#: Overridable with `params.prod_hosts`, because "which host is prod" is
#: deployment truth and this file should not be the last word on it.
PROD_HOSTS = ("app.example.internal",)
#: Environment the pod is granted (`workflows/uitest.yaml` `pod.env`). Checked
#: here so a missing credential costs an issue rather than an attempt.
REQUIRED_ENV = ("UITEST_USERNAME", "UITEST_PASSWORD")
#: Default and ceiling for a scenario's own wall clock. The ceiling exists
#: because the pod's budget is per *attempt*: fifteen scenarios at an
#: unbounded timeout is one attempt that never ends.
DEFAULT_TIMEOUT_S = 180
MAX_TIMEOUT_S = 600
#: Label that keeps an issue out of the label scan (`labels.skip`).
NEEDS_HUMAN = "needs-human"


class SuiteError(ValueError):
    """The suite file is not usable. Loud, because the alternative is an empty run."""


@dataclass(frozen=True)
class Scenario:
    """One checked-in scenario."""

    id: str
    steps: list[str]
    expect: list[str] = field(default_factory=list)
    read_only: bool = True
    timeout_s: int = DEFAULT_TIMEOUT_S
    hints: dict[str, Any] = field(default_factory=dict)
    note: str = ""
    #: Scenario ids this one cannot run unless they passed. Data, not advice:
    #: `uitest.record` blocks a dependent's row the moment its dependency
    #: fails, so a failed `login` records the suite as blocked instead of
    #: letting a pod re-walk fourteen scenarios against a dead session
    #: (cornerstone/fleet#353).
    depends_on: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        """The scenario as it is embedded in the issue body."""
        out: dict[str, Any] = {
            "id": self.id,
            "read_only": self.read_only,
            "timeout_s": self.timeout_s,
            "steps": list(self.steps),
        }
        if self.expect:
            out["expect"] = list(self.expect)
        if self.hints:
            out["hints"] = dict(self.hints)
        if self.depends_on:
            out["depends_on"] = list(self.depends_on)
        if self.note:
            out["note"] = self.note
        return out


def suite_path(raw: str | Path | None = None) -> Path:
    """Resolve `params.suite` against the cwd first, then this repo's root.

    fleetd's working directory is not the checkout, so a relative path in
    config has to fall back to where the code actually lives — otherwise the
    automation works in a test and finds nothing in production.
    """
    candidate = Path(raw or DEFAULT_SUITE)
    if candidate.is_absolute() or candidate.exists():
        return candidate
    package = Path(__file__).resolve().parents[1]
    if (package / candidate).is_file():
        return package / candidate
    return package.parents[1] / candidate


def load_suite(path: str | Path | None = None) -> list[Scenario]:
    """Read and validate the suite. Every failure names the scenario.

    Accepts both shapes the spec sketch and the checked-in file use: a bare list
    of scenarios, or a mapping with `scenarios:` (which has room for a header).
    """
    resolved = suite_path(path)
    try:
        raw = yaml.safe_load(resolved.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise SuiteError(f"no UI suite at {resolved}") from exc
    except yaml.YAMLError as exc:
        raise SuiteError(f"{resolved} is not valid YAML: {exc}") from exc

    if isinstance(raw, dict):
        raw = raw.get("scenarios")
    if not isinstance(raw, list) or not raw:
        raise SuiteError(f"{resolved} must hold a non-empty list of scenarios (or a `scenarios:` key)")

    scenarios: list[Scenario] = []
    seen: set[str] = set()
    for index, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise SuiteError(f"{resolved}: scenario {index} is not a mapping")
        sid = str(entry.get("id") or "").strip()
        if not sid:
            raise SuiteError(f"{resolved}: scenario {index} has no id")
        if sid in seen:
            # The id is half of `uitest:<id>`, the dedup key a filed bug is
            # found by. Two scenarios sharing one would file under each other.
            raise SuiteError(f"{resolved}: duplicate scenario id {sid!r} — ids are the dedup key")
        seen.add(sid)
        steps = [str(s).strip() for s in (entry.get("steps") or []) if str(s).strip()]
        if not steps:
            raise SuiteError(f"{resolved}: scenario {sid!r} has no steps")
        timeout = int(entry.get("timeout_s") or DEFAULT_TIMEOUT_S)
        if not 0 < timeout <= MAX_TIMEOUT_S:
            raise SuiteError(f"{resolved}: scenario {sid!r} timeout_s must be 1..{MAX_TIMEOUT_S}, got {timeout}")
        deps = tuple(str(d).strip() for d in (entry.get("depends_on") or []) if str(d).strip())
        scenarios.append(
            Scenario(
                id=sid,
                steps=steps,
                expect=[str(e).strip() for e in (entry.get("expect") or []) if str(e).strip()],
                read_only=bool(entry.get("read_only", True)),
                timeout_s=timeout,
                hints=dict(entry.get("hints") or {}),
                note=str(entry.get("note") or "").strip(),
                depends_on=deps,
            )
        )

    # Dependency edges are policy, so they are checked like everything else
    # here: a scenario that blocks on a id that does not exist (a rename, a
    # typo) would silently unblock nothing — and a cycle would block the whole
    # suite on a row that never runs.
    by_id = {s.id: s for s in scenarios}
    for scenario in scenarios:
        for dep in scenario.depends_on:
            if dep == scenario.id:
                raise SuiteError(f"{resolved}: scenario {scenario.id!r} cannot depend on itself")
            if dep not in by_id:
                raise SuiteError(f"{resolved}: scenario {scenario.id!r} depends on unknown scenario {dep!r}")
    visiting: set[str] = set()

    def walk(sid: str) -> None:
        if sid in visiting:
            raise SuiteError(f"{resolved}: dependency cycle through {sid!r}")
        visiting.add(sid)
        for dep in by_id[sid].depends_on:
            walk(dep)
        visiting.discard(sid)

    for scenario in scenarios:
        walk(scenario.id)
    return scenarios


def is_prod(target: str, prod_hosts: tuple[str, ...] = PROD_HOSTS) -> bool:
    """Whether `target` is production, by host — never by substring on the URL."""
    host = (urlsplit(target).hostname or target).lower()
    return host in {h.lower() for h in prod_hosts}


def for_target(scenarios: list[Scenario], target: str, prod_hosts: tuple[str, ...] = PROD_HOSTS) -> list[Scenario]:
    """The scenarios allowed against `target`: everything, or read-only on prod."""
    if not is_prod(target, prod_hosts):
        return list(scenarios)
    return [s for s in scenarios if s.read_only]


def missing_env(environ: dict[str, str] | None = None) -> list[str]:
    """Which of `REQUIRED_ENV` fleetd does not have. Names only, never values."""
    env = os.environ if environ is None else environ
    return [name for name in REQUIRED_ENV if not env.get(name)]


def dedup_key(date: str, target: str) -> str:
    """`uitest:<date>:<host>` — one run per target per day, restart-proof.

    Keyed on the *host*, not the URL, so `https://app…/` and `https://app…`
    are one run rather than two.
    """
    return f"uitest:{date}:{(urlsplit(target).hostname or target).lower()}"


def render_body(
    *, target: str, date: str, scenarios: list[Scenario], skipped: list[Scenario], missing: list[str]
) -> str:
    """The issue body: what to run, against what, and what was left out and why."""
    embedded = yaml.safe_dump(
        [s.as_dict() for s in scenarios], sort_keys=False, allow_unicode=True, default_flow_style=False
    )
    lines = [
        f"Nightly UI test run for **{date}** against **{target}**.",
        "",
        f"{len(scenarios)} scenario(s) to walk, in order, in one browser session.",
    ]
    if skipped:
        lines += [
            "",
            f"Skipped because the target is production and these change state: "
            f"{', '.join('`' + s.id + '`' for s in skipped)}.",
        ]
    if missing:
        lines += [
            "",
            f"⚠️ **Blocked:** {', '.join('`' + n + '`' for n in missing)} not set on the fleet node. "
            "Set them in `/opt/fleet/.env` and restart fleetd; until then this issue carries "
            f"`{NEEDS_HUMAN}` so no pod is spent on a run that cannot sign in "
            "(see docs/RUNBOOK.md § The uitest user).",
        ]
    lines += [
        "",
        "```yaml",
        embedded.rstrip(),
        "```",
        "",
        "Credentials are `$UITEST_USERNAME` / `$UITEST_PASSWORD` — type them as those "
        "literal strings with `browser.type`; fleet substitutes the values host-side, "
        "so they never enter this issue, the transcript, or the model's context.",
    ]
    return "\n".join(lines)


@register("uitest")
class UiTestOriginator:
    """Files tonight's UI run. One issue per target per day."""

    name = "uitest"

    async def produce(self, ctx: OriginateContext) -> list[Proposal]:
        params = ctx.params
        target = str(params.get("target") or DEFAULT_TARGET).strip()
        prod_hosts = tuple(str(h) for h in (params.get("prod_hosts") or PROD_HOSTS))
        date = ctx.now.date().isoformat()

        scenarios = load_suite(params.get("suite"))
        allowed = for_target(scenarios, target, prod_hosts)
        skipped = [s for s in scenarios if s not in allowed]
        missing = missing_env()

        labels = [ctx.automation.trigger_label or "fleet:uitest"]
        if missing:
            ctx.log.warning("uitest: %s unset on this node; filing the run as %s", ", ".join(missing), NEEDS_HUMAN)
            labels.append(NEEDS_HUMAN)

        return [
            Proposal(
                title=f"UI test run {date} against {target}",
                body=render_body(target=target, date=date, scenarios=allowed, skipped=skipped, missing=missing),
                labels=labels,
                key=dedup_key(date, target),
                # A second firing on the same day is the daemon having restarted,
                # not a second run worth having: the first issue is still open and
                # still says what to do.
                on_duplicate="bump",
            )
        ]


__all__ = [
    "DEFAULT_SUITE",
    "DEFAULT_TARGET",
    "DEFAULT_TIMEOUT_S",
    "MAX_TIMEOUT_S",
    "NEEDS_HUMAN",
    "PROD_HOSTS",
    "REQUIRED_ENV",
    "Scenario",
    "SuiteError",
    "UiTestOriginator",
    "dedup_key",
    "for_target",
    "is_prod",
    "load_suite",
    "missing_env",
    "render_body",
    "suite_path",
]
