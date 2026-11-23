"""The fence matcher and the per-repo fence config (cornerstone/fleet#102).

The bug these are here for: `fences: [… "fleet/"]` was matched unanchored, so
`fleet/` also caught `src/fleet/**` and a pod working the fleet's own backlog
was declined — `git.commit :: forbidden_path: src/fleet/sandbox.py` — for
editing the code its issue was about.
"""

from __future__ import annotations

import pytest

from fleet.config import Config, FencesConfig
from fleet.fences import fence_hit, is_fenced

#: The shipped default list (`config.example.yaml`).
DEFAULTS = [".env*", "onto/migrations/", ".gitea/workflows/", "fleet/"]
#: What `fences.by_repo` adds for the fleet's own repo.
FLEET_EXTRA = ["deploy/", "config*.yaml"]

FLEET_REPO = "cornerstone/fleet"
CORNER_REPO = "cornerstone/corner"


# ---------------------------------------------------------------- the matcher


@pytest.mark.parametrize(
    "path,pattern",
    [
        # A `/` in the pattern — the trailing one counts — anchors it at the root.
        ("fleet/x.py", "fleet/"),
        ("fleet", "fleet/"),
        ("onto/migrations/029_x.sql", "onto/migrations/"),
        (".gitea/workflows/ci.yml", ".gitea/workflows/"),
        # No `/` at all: a basename glob, at any depth.
        (".env", ".env*"),
        ("client/.env.local", ".env*"),
        ("deploy/config.prod.yaml", "config*.yaml"),
        # `**/` opts a path pattern out of anchoring.
        ("client/node_modules/x.js", "**/node_modules/"),
        ("node_modules/x.js", "**/node_modules/"),
        # An explicit leading `/` is the anchored form spelled out.
        ("deploy/bootstrap-ct.sh", "/deploy/"),
    ],
)
def test_an_anchored_or_basename_pattern_catches_what_it_should(path: str, pattern: str) -> None:
    assert fence_hit(path, [pattern]) == pattern


@pytest.mark.parametrize(
    "path,pattern",
    [
        # #102 itself: the control-plane fence must not reach the fleet's sources.
        ("src/fleet/sandbox.py", "fleet/"),
        ("src/fleet/mcp_tools/git_ops.py", "fleet/"),
        ("tests/test_sentinel.py", "fleet/"),
        # …nor a nested copy of any other anchored path.
        ("vendor/onto/migrations/1.sql", "onto/migrations/"),
        ("client/.gitea/workflows/ci.yml", ".gitea/workflows/"),
        ("x/deploy/bootstrap-ct.sh", "/deploy/"),
        # A directory pattern fences a directory, not a same-named file.
        ("fleet", "fleet/x"),
        # Unrelated paths stay writable.
        ("docs/env-notes.md", ".env*"),
        ("ingest/lib/resolution.py", "onto/migrations/"),
    ],
)
def test_an_anchored_pattern_does_not_match_the_same_name_deeper(path: str, pattern: str) -> None:
    assert fence_hit(path, [pattern]) is None


def test_the_shipped_defaults_still_protect_corner() -> None:
    """Anchoring is not allowed to quietly unfence what the default list covers."""
    for path in (".env", "client/.env.local", "onto/migrations/029_x.sql", ".gitea/workflows/ci.yml", "fleet/x.py"):
        assert is_fenced(path, DEFAULTS), path
    for path in ("ingest/lib/resolution.py", "client/src/app/page.tsx", "docs/environment.md"):
        assert not is_fenced(path, DEFAULTS), path


def test_matching_ignores_case_because_the_filesystem_does() -> None:
    """On APFS/NTFS `.ENV` *is* `.env`; a case-sensitive fence protects nothing there."""
    assert fence_hit(".ENV", DEFAULTS) == ".env*"
    assert fence_hit("ONTO/Migrations/030_x.sql", DEFAULTS) == "onto/migrations/"
    assert fence_hit("Fleet/x.py", DEFAULTS) == "fleet/"


def test_the_reported_pattern_is_the_one_that_caught_it() -> None:
    """The event payload names the pattern; `forbidden_path: <path>` alone is what
    sent #102 looking for a matcher bug with nothing to go on."""
    assert fence_hit("client/.env.local", DEFAULTS) == ".env*"
    assert fence_hit("fleet/deploy.sh", DEFAULTS) == "fleet/"


def test_a_leading_dot_slash_and_backslashes_are_normalised() -> None:
    assert fence_hit("./onto/migrations/1.sql", DEFAULTS) == "onto/migrations/"
    assert fence_hit("onto\\migrations\\1.sql", DEFAULTS) == "onto/migrations/"


def test_empty_and_blank_patterns_fence_nothing() -> None:
    assert fence_hit("anything.py", ["", "  ", "/", "**/"]) is None
    assert not is_fenced("anything.py", [])


# ----------------------------------------------------------------- the config


def test_a_flat_list_still_loads_and_means_default() -> None:
    """Every config written before #102 keeps working unchanged."""
    cfg = Config.model_validate({"fences": DEFAULTS})
    assert cfg.fences.default == DEFAULTS
    assert cfg.fences.by_repo == {}
    assert cfg.fences_for(CORNER_REPO) == DEFAULTS
    assert cfg.fences_for("") == DEFAULTS


def test_per_repo_fences_are_added_to_the_default_not_swapped_for_it() -> None:
    cfg = Config.model_validate({"fences": {"default": DEFAULTS, "by_repo": {FLEET_REPO: FLEET_EXTRA}}})
    assert cfg.fences_for(FLEET_REPO) == DEFAULTS + FLEET_EXTRA
    # A repo with no entry of its own gets exactly the default list.
    assert cfg.fences_for(CORNER_REPO) == DEFAULTS


def test_a_repeated_pattern_is_not_listed_twice() -> None:
    cfg = Config.model_validate({"fences": {"default": DEFAULTS, "by_repo": {FLEET_REPO: [".env*", "deploy/"]}}})
    assert cfg.fences_for(FLEET_REPO) == [*DEFAULTS, "deploy/"]


def test_the_fleet_repo_can_edit_its_own_sources_and_tests() -> None:
    """The acceptance criterion of #102, stated as the effective list."""
    cfg = Config.model_validate({"fences": {"default": DEFAULTS, "by_repo": {FLEET_REPO: FLEET_EXTRA}}})
    fences = cfg.fences_for(FLEET_REPO)
    for path in ("src/fleet/sandbox.py", "src/fleet/fences.py", "tests/test_fences.py", "docs/RUNBOOK.md"):
        assert not is_fenced(path, fences), path
    # …while the control plane it deploys stays fenced.
    for path in (".env", "deploy/bootstrap-ct.sh", "config.example.yaml", ".gitea/workflows/ci.yml"):
        assert is_fenced(path, fences), path


def test_an_empty_config_is_fenceless_but_says_so_in_the_new_shape() -> None:
    assert Config().fences == FencesConfig()
    assert Config().fences_for(FLEET_REPO) == []
