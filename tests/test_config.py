"""Config keys (spec §8): the example file validates, and env-var overrides keep precedence.

`retry_backoff_s` and `origin_base` shipped as env vars only while config was
frozen (DECISIONS.md WP2); config is the primary source now.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from fleet.config import Config, load
from fleet.reconcile import retry_backoff_s
from fleet.sentinel import default_origin

EXAMPLE = Path(__file__).resolve().parents[1] / "config.example.yaml"
GITEA = "cornerstone/bugfix-testbed"


def test_config_example_validates_with_the_new_keys() -> None:
    cfg = load(EXAMPLE)
    assert cfg.retry_backoff_s == 30
    assert cfg.origin_base is None


def test_example_keeps_both_gpu_deployments_available_to_fleet() -> None:
    plane = load(EXAMPLE).model_plane
    for deployment in ("Qwen3.8-27B-FP8@a", "Qwen3.8-27B-FP8@b"):
        assert plane.pool_for(deployment) > 0
        assert not plane.reserved_for_interactive(deployment)


def test_new_keys_default_like_their_env_only_predecessors() -> None:
    cfg = Config()
    assert cfg.retry_backoff_s == 30  # was DEFAULT_RETRY_BACKOFF_S
    assert cfg.origin_base is None  # unset FLEET_ORIGIN_BASE meant "use Gitea"


def test_retry_backoff_function_prefers_env_over_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FLEET_RETRY_BACKOFF_S", raising=False)
    assert retry_backoff_s() == 30  # default when neither is set
    assert retry_backoff_s(7) == 7  # config value, env unset
    monkeypatch.setenv("FLEET_RETRY_BACKOFF_S", "12")
    assert retry_backoff_s(7) == 12  # env still wins over config


def test_default_origin_uses_config_when_env_unset(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("FLEET_ORIGIN_BASE", raising=False)
    base = tmp_path / "origins"
    (base / f"{GITEA}.git").mkdir(parents=True)
    cfg = Config(origin_base=str(base))
    assert default_origin(cfg, GITEA) == str(base / f"{GITEA}.git")


def test_default_origin_env_overrides_config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    env_base = tmp_path / "env-origins"
    (env_base / f"{GITEA}.git").mkdir(parents=True)
    cfg = Config(origin_base=str(tmp_path / "cfg-origins"))
    monkeypatch.setenv("FLEET_ORIGIN_BASE", str(env_base))
    assert default_origin(cfg, GITEA) == str(env_base / f"{GITEA}.git")


def test_default_origin_without_config_uses_gitea(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FLEET_ORIGIN_BASE", raising=False)
    cfg = Config()  # origin_base None, gitea.url from its default
    assert default_origin(cfg, GITEA) == f"https://git.example.internal/{GITEA}.git"


# ------------------------------------------------------------- repos: smoke_cmd


def test_repos_accepts_bare_strings_and_mappings() -> None:
    """A bare string means "no smoke command"; a mapping may name one (#15)."""
    cfg = Config.model_validate({"repos": ["a/b", {"name": "c/d", "smoke_cmd": "make check"}]})
    assert [r.name for r in cfg.repos] == ["a/b", "c/d"]
    assert cfg.repos[0].smoke_cmd is None
    assert cfg.repos[1].smoke_cmd == "make check"


def test_repos_bare_string_is_the_no_smoke_default() -> None:
    cfg = Config.model_validate({"repos": [GITEA]})
    assert cfg.repo_names == [GITEA]
    assert cfg.smoke_cmd_for(GITEA) is None


def test_smoke_cmd_for_resolves_per_repo() -> None:
    cfg = Config.model_validate({"repos": ["a/b", {"name": "c/d", "smoke_cmd": "make check"}]})
    assert cfg.smoke_cmd_for("a/b") is None
    assert cfg.smoke_cmd_for("c/d") == "make check"
    assert cfg.smoke_cmd_for("unknown/repo") is None


def test_repos_mapping_requires_name() -> None:
    with pytest.raises(ValidationError):
        Config.model_validate({"repos": [{"smoke_cmd": "make check"}]})


def test_config_example_validates_and_shows_the_smoke_shape() -> None:
    """The example must document the `{name, smoke_cmd}` shape for at least one
    repo while keeping the bare-string default, and still validate as a whole."""
    cfg = load(EXAMPLE)
    # cornerstone/fleet is the self-hosting entry (#26); it is a bare string.
    assert [r.name for r in cfg.repos] == ["cornerstone/corner", GITEA, "cornerstone/fleet"]
    assert "smoke_cmd" in EXAMPLE.read_text(encoding="utf-8"), (
        "config.example.yaml must show the new per-repo smoke_cmd shape"
    )


def test_config_path_falls_back_to_the_deploy_location(tmp_path: Path, monkeypatch) -> None:
    """`fleet watch` on a node runs from whatever cwd `pct exec` hands it, and a
    node whose `.env` predates the `FLEET_CONFIG` line drew every KV bar against
    a pool of 0 (`1.57M/—`). The deploy path is the last resort, never the first."""
    from fleet import config as config_module

    deploy = tmp_path / "opt" / "config.yaml"
    deploy.parent.mkdir(parents=True)
    deploy.write_text("node: {name: deployed}\n", encoding="utf-8")
    monkeypatch.setattr(config_module, "DEPLOY_CONFIG_PATH", deploy)
    monkeypatch.delenv(config_module.CONFIG_ENV, raising=False)
    cwd = tmp_path / "somewhere-else"
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    assert config_module.config_path() == deploy

    # A config in the cwd still wins, as it always did.
    (cwd / "config.yaml").write_text("node: {name: local}\n", encoding="utf-8")
    assert config_module.config_path() == cwd / "config.yaml"
    # And so does the env.
    monkeypatch.setenv(config_module.CONFIG_ENV, str(tmp_path / "env.yaml"))
    assert config_module.config_path() == tmp_path / "env.yaml"
