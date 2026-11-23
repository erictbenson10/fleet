"""corner-study-reasoning-v1: the buyer-reasoning profile (cornerstone/corner#3827).

The profile must admit only Corner's pinned REASONING_RESPONSE_FORMAT digest,
serve that fixed schema to the model, validate terminal output against it
(structure only; Corner applies its policy on the envelope), and carry the
profile through stored requests and retries — while the features and facts
profiles stay byte-compatible. Like the facts suite, this module reaches the
new names through the module object so a checkout without the registration
fails on behaviour, not on collection.
"""

import asyncio
import json

import httpx
import pytest
from application_support import (
    FACTS_DIGEST,
    FACTS_PROFILE,
    HYPOTHESIS,
    MODEL,
    REASONING_DIGEST,
    REASONING_PROFILE,
    REASONING_REASON,
    good_reasoning_stream,
    payload,
    queue,
    world,
)
from pydantic import ValidationError
from test_application_api import AUTH  # noqa: F401
from test_application_api import app_client as app_client

import fleet.application_profiles as profiles
from fleet.application_profiles import ApplicationRequest, StudyFeatures, schema_digest
from fleet.application_worker import stream_completion

FEATURES_DIGEST = "c2a5d513ef2ffa4100c43a6604e8bc6fb4994233707ad096a3356feaffab6169"
FEATURES_PROFILE = profiles.PROFILE
ENVELOPE = {"hypotheses": [HYPOTHESIS], "reason": REASONING_REASON}


# ------------------------------------------------------------- literal pins


def test_literal_schema_digests_are_pinned_to_corner_schemas():
    assert profiles.reasoning_schema_digest() == REASONING_DIGEST
    # the two earlier profiles stay byte-compatible
    assert schema_digest() == FEATURES_DIGEST
    assert profiles.facts_schema_digest() == FACTS_DIGEST
    assert len({REASONING_DIGEST, FEATURES_DIGEST, FACTS_DIGEST}) == 3


def test_response_format_and_output_model_follow_the_profile():
    assert REASONING_PROFILE in profiles.PROFILES
    assert profiles.response_format_for(REASONING_PROFILE) == profiles.reasoning_response_format()
    assert profiles.response_format_for(REASONING_PROFILE)["json_schema"]["name"] == "buyer_hypotheses"
    assert profiles.schema_digest_for(REASONING_PROFILE) == REASONING_DIGEST
    assert profiles.output_model_for(REASONING_PROFILE) is profiles.StudyHypotheses
    assert profiles.output_model_for(FEATURES_PROFILE) is StudyFeatures
    assert profiles.output_model_for(FACTS_PROFILE) is profiles.StudyFacts
    with pytest.raises(ValueError):
        profiles.response_format_for("corner-study-reasoning-v2")


# -------------------------------------------------- admission (request side)


@pytest.mark.parametrize("profile,digest,accepted", [
    (REASONING_PROFILE, REASONING_DIGEST, True),
    (REASONING_PROFILE, FEATURES_DIGEST, False),
    (REASONING_PROFILE, FACTS_DIGEST, False),
    (FEATURES_PROFILE, REASONING_DIGEST, False),
    (FACTS_PROFILE, REASONING_DIGEST, False),
    (REASONING_PROFILE, "0" * 64, False),
])
def test_profile_digest_admission_matrix(profile, digest, accepted):
    body = payload(request_id="matrix_0001", profile=profile, schema_digest=digest)
    if accepted:
        assert ApplicationRequest.model_validate(body).profile == profile
        return
    with pytest.raises(ValidationError) as excinfo:
        ApplicationRequest.model_validate(body)
    errors = json.dumps(excinfo.value.errors(include_input=False, include_context=False))
    assert "application response schema version does not match this profile" in errors


def test_unregistered_profile_name_is_refused():
    body = payload(request_id="matrix_0002", profile=REASONING_PROFILE)
    body["profile"] = "corner-study-reasoning-v2"
    with pytest.raises(ValidationError):
        ApplicationRequest.model_validate(body)


# ---------------------------------------------------------------- API level


async def test_reasoning_submission_is_admitted(app_client, store):
    client, _, _, app = app_client
    response = await client.post(
        "/api/application-runs",
        json=payload(request_id="reason_api_1", profile=REASONING_PROFILE), headers=AUTH)
    assert response.status == 201, await response.text()
    run_id = (await response.json())["run_id"]
    detail = await app.detail(run_id)
    assert detail["input"]["profile"] == REASONING_PROFILE
    assert detail["input"]["schema_digest"] == REASONING_DIGEST
    assert detail["input"]["prompt_version"] == "corner-study-reasoning-v1:0123456789abcdef"
    assert detail["attempts"][0]["harness"] == "application"


@pytest.mark.parametrize("changes", [
    {"profile": REASONING_PROFILE, "schema_digest": FEATURES_DIGEST},
    {"profile": REASONING_PROFILE, "schema_digest": FACTS_DIGEST},
    {"profile": FEATURES_PROFILE, "schema_digest": REASONING_DIGEST},
    {"profile": FACTS_PROFILE, "schema_digest": REASONING_DIGEST},
    {"profile": "corner-study-reasoning-v2", "schema_digest": REASONING_DIGEST},
])
async def test_cross_profile_and_unknown_profile_are_refused_at_admission(app_client, store, changes):
    client, _, _, _ = app_client
    body = payload(request_id="xprofile_1", profile=REASONING_PROFILE)
    for key, value in changes.items():
        body[key] = value  # may be an unregistered profile name
    response = await client.post("/api/application-runs", json=body, headers=AUTH)
    assert response.status == 400
    assert not await store.list_attempts()


# ------------------------------------------- real-schema output contracts


def test_reasoning_output_contract_accepts_schema_conformant_output():
    parsed = profiles.StudyHypotheses.model_validate_json(json.dumps(ENVELOPE))
    assert parsed.hypotheses[0].audience_role == "owner_user"
    assert parsed.reason == REASONING_REASON
    variants = [
        {"hypotheses": [], "reason": "no buyer is supported by the offering"},  # empty list
        {"hypotheses": [HYPOTHESIS] * profiles.MAX_HYPOTHESES, "reason": ""},
        {"hypotheses": [{**HYPOTHESIS, "audience_role": role} for role in profiles.AUDIENCE_ROLES],
         "reason": "x" * 160},
        {"hypotheses": [{**HYPOTHESIS, "headline": "h" * 120, "rationale": "r" * 300,
                         "assumptions": ["a" * 160] * 4, "cites": ["c"] * 6,
                         "business_categories": ["b"] * 6}], "reason": "bounds"},
        {"hypotheses": [{**HYPOTHESIS, "assumptions": [], "cites": [], "business_categories": []}],
         "reason": "empty lists"},
    ]
    for envelope in variants:
        profiles.StudyHypotheses.model_validate_json(json.dumps(envelope))


def _without(mapping, key):
    return {k: v for k, v in mapping.items() if k != key}


@pytest.mark.parametrize("bad", [
    {**ENVELOPE, "hypotheses": [HYPOTHESIS] * 9},                       # a ninth hypothesis
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "headline": "h" * 121}]},  # 121-char headline
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "audience_role": "broker"}]},  # unknown role
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "confidence": 0.9}]},    # extra hypothesis field
    {**ENVELOPE, "score": 1},                                           # extra envelope field
    _without(ENVELOPE, "reason"),                                       # missing reason
    _without(ENVELOPE, "hypotheses"),                                   # missing hypotheses
    {**ENVELOPE, "reason": "x" * 161},                                  # reason over bound
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "rationale": "r" * 301}]},
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "assumptions": ["a"] * 5}]},
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "assumptions": ["a" * 161]}]},
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "cites": ["c"] * 7}]},
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "business_categories": ["b"] * 7}]},
    {**ENVELOPE, "hypotheses": [{**HYPOTHESIS, "cites": [1]}]},          # non-string cite
    {**ENVELOPE, "hypotheses": [_without(HYPOTHESIS, "cites")]},        # missing hypothesis field
    {**ENVELOPE, "reason": None},                                       # reason is not nullable
])
def test_reasoning_output_contract_rejects_schema_violations(bad):
    with pytest.raises(ValidationError):
        profiles.StudyHypotheses.model_validate_json(json.dumps(bad))


# ------------------------------------------------ completion and retry path


async def test_reasoning_completion_serves_and_validates_its_fixed_schema(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, _ = await queue(app, cfg, request_id="reason_0001", profile=REASONING_PROFILE)
    seen = {}

    async def stream(leased_model, messages, *, profile):
        seen["profile"] = profile
        async for chunk in good_reasoning_stream(leased_model, messages):
            yield chunk

    loop.application_stream = stream
    assert len(await loop.admit_queued()) == 1
    await asyncio.wait_for(loop.wait_idle(), 5)
    detail = await app.detail(run.id)
    saved = detail["attempts"][0]
    assert saved["state"] == "done", saved["execution"]
    assert seen["profile"] == REASONING_PROFILE
    assert saved["execution"]["result"]["output"] == ENVELOPE
    assert detail["input"]["profile"] == REASONING_PROFILE
    assert detail["input"]["schema_digest"] == REASONING_DIGEST
    assert not await store.leased_attempts()


async def test_failed_reasoning_attempt_retries_on_the_same_fixed_schema(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg, request_id="reason_0002", profile=REASONING_PROFILE)
    calls = {"n": 0}

    async def stream(leased_model, messages, *, profile):
        calls["n"] += 1
        assert profile == REASONING_PROFILE
        if calls["n"] == 1:
            # structurally invalid: the required `reason` is missing
            raw = json.dumps({"hypotheses": [HYPOTHESIS]})
            yield {"model": MODEL, "choices": [{"delta": {"content": raw}, "finish_reason": "stop"}]}
            return
        async for chunk in good_reasoning_stream(leased_model, messages):
            yield chunk

    loop.application_stream = stream
    await loop.admit_queued()
    await loop.wait_idle()
    first = (await app.detail(run.id))["attempts"][0]
    assert first["state"] == "parked"
    assert first["execution"]["error"]["code"] == "invalid_output"
    retry = await app.retry(run.id, attempt.id, cfg)
    assert retry.n == 2
    stored = await app.request(run.id)
    assert (stored.profile, stored.schema_digest) == (REASONING_PROFILE, REASONING_DIGEST)
    assert await loop.admit_queued()
    await loop.wait_idle()
    detail = await app.detail(run.id)
    last = detail["attempts"][-1]
    assert last["state"] == "done", last["execution"]
    assert last["execution"]["result"]["output"] == ENVELOPE
    assert detail["input"]["profile"] == REASONING_PROFILE
    assert not await store.leased_attempts()


async def test_reasoning_profile_validates_only_its_own_schema(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, _ = await queue(app, cfg, request_id="rshape_0001", profile=FACTS_PROFILE)

    async def reasoning_shape(leased_model, messages, *, profile):
        assert profile == FACTS_PROFILE
        yield {"model": MODEL, "choices": [{"delta": {"content": json.dumps(ENVELOPE)}, "finish_reason": "stop"}]}

    loop.application_stream = reasoning_shape
    await loop.admit_queued()
    await loop.wait_idle()
    saved = (await app.detail(run.id))["attempts"][0]
    assert saved["state"] == "parked"
    assert saved["execution"]["error"]["code"] == "invalid_output"

    run2, _ = await queue(app, cfg, request_id="rshape_0002", profile=REASONING_PROFILE)

    async def facts_shape(leased_model, messages, *, profile):
        assert profile == REASONING_PROFILE
        yield {"model": MODEL, "choices": [{"delta": {"content": json.dumps({"facts": []})},
                                            "finish_reason": "stop"}]}

    loop.application_stream = facts_shape
    await loop.admit_queued()
    await loop.wait_idle()
    saved = (await app.detail(run2.id))["attempts"][0]
    assert saved["state"] == "parked"
    assert saved["execution"]["error"]["code"] == "invalid_output"


async def test_http_worker_sends_the_schema_pinned_to_the_profile(store, tmp_path):
    _, model, _, _ = await world(store, tmp_path)
    calls = []

    async def respond(request):
        calls.append(request)
        return httpx.Response(200, content=b'data: {"model":"Qwen3.8-27B-FP8","choices":[]}\n\ndata: [DONE]\n\n')

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        messages = [{"role": "user", "content": "data"}]
        chunks = [chunk async for chunk in stream_completion(
            model, messages, profile=REASONING_PROFILE, client=client)]
    assert len(chunks) == 1
    sent = json.loads(calls[0].content)
    assert sent["response_format"] == profiles.reasoning_response_format()
    assert sent["model"] == MODEL
    assert "tools" not in sent
