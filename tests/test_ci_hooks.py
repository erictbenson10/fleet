"""Dedicated CI hook provisioning keeps existing operator integrations intact."""

import stat

import pytest

from fleet.ci_hooks import env_values, hook_plan, prepare_secret


def test_secret_is_private_stable_and_preserves_existing_env(tmp_path):
    path = tmp_path / ".env"
    path.write_text('EXISTING=value\nQUOTED="two words"\n')
    assert prepare_secret(path, "FLEET_CI_WEBHOOK_SECRET") is True
    first = env_values(path)
    assert len(first["FLEET_CI_WEBHOOK_SECRET"]) == 64
    assert first["EXISTING"] == "value" and first["QUOTED"] == "two words"
    assert prepare_secret(path, "FLEET_CI_WEBHOOK_SECRET") is False
    assert env_values(path) == first
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_hook_plan_never_repurposes_existing_dispatcher_hook():
    prior = [
        {
            "id": 22,
            "type": "gitea",
            "events": ["status"],
            "config": {"url": "http://old-dispatcher/status", "secret": "keep"},
        }
    ]
    identity, payload = hook_plan(prior, "http://fleet/webhooks/gitea/ci", "new")
    assert identity is None and payload["events"] == ["status"]
    assert prior[0]["config"]["secret"] == "keep"
    prior.append({"id": 44, **payload})
    identity, payload2 = hook_plan(prior, "http://fleet/webhooks/gitea/ci", "new")
    assert identity == 44 and payload2 == payload


def test_duplicate_fleet_hooks_fail_visibly():
    item = {"id": 1, "type": "gitea", "config": {"url": "http://fleet/hook"}}
    with pytest.raises(ValueError, match="multiple hooks"):
        hook_plan([item, item], "http://fleet/hook", "secret")
