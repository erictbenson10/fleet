"""corner-study-facts-v1: the bounded offering-facts profile (cornerstone/fleet#459).

The profile must admit only Corner's pinned facts schema digest, serve that
fixed schema to the model, validate terminal output against it, and carry the
profile through stored requests and retries — while corner-study-features-v1
stays byte-compatible. This module imports only the pre-existing wire
contract on purpose: on a checkout without the registration the tests fail
on behaviour (the staging defect), not on collection.
"""

import asyncio
import json

import httpx
import pytest
from application_support import (
    FACT,
    FACTS_DIGEST,
    FACTS_PROFILE,
    FEATURE,
    MODEL,
    good_facts_stream,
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

#: Corner's literal schema digests (campaign_study_llm.py, PR #3696 head
#: 879de4aa): ANGLE_RESPONSE_FORMAT and FACTS_V2_RESPONSE_FORMAT respectively.
FEATURES_DIGEST = "c2a5d513ef2ffa4100c43a6604e8bc6fb4994233707ad096a3356feaffab6169"
FEATURES_PROFILE = profiles.PROFILE


# ------------------------------------------------------------- literal pins


def test_literal_schema_digests_are_pinned_to_corner_schemas():
    assert schema_digest() == FEATURES_DIGEST
    assert profiles.facts_schema_digest() == FACTS_DIGEST
    assert schema_digest() != FACTS_DIGEST


def test_response_format_and_output_model_follow_the_profile():
    assert profiles.response_format_for(FEATURES_PROFILE) == profiles.response_format()
    assert profiles.response_format_for(FEATURES_PROFILE)["json_schema"]["name"] == "buyer_property_features"
    assert profiles.response_format_for(FACTS_PROFILE) == profiles.facts_response_format()
    assert profiles.response_format_for(FACTS_PROFILE)["json_schema"]["name"] == "offering_facts"
    assert profiles.output_model_for(FEATURES_PROFILE) is StudyFeatures
    assert profiles.output_model_for(FACTS_PROFILE) is profiles.StudyFacts
    with pytest.raises(ValueError):
        profiles.response_format_for("corner-study-facts-v2")


# -------------------------------------------------- admission (request side)


@pytest.mark.parametrize("profile,digest,accepted", [
    (FEATURES_PROFILE, FEATURES_DIGEST, True),
    (FACTS_PROFILE, FACTS_DIGEST, True),
    (FEATURES_PROFILE, FACTS_DIGEST, False),
    (FACTS_PROFILE, FEATURES_DIGEST, False),
    (FEATURES_PROFILE, "0" * 64, False),
    (FACTS_PROFILE, "0" * 64, False),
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
    body = payload(request_id="matrix_0002")
    body["profile"] = "corner-study-facts-v2"
    with pytest.raises(ValidationError):
        ApplicationRequest.model_validate(body)


# ---------------------------------------------------------------- API level


async def test_facts_submission_is_admitted_and_feature_submission_unchanged(app_client, store):
    client, _, _, app = app_client
    response = await client.post(
        "/api/application-runs",
        json=payload(request_id="facts_api_1", profile=FACTS_PROFILE), headers=AUTH)
    assert response.status == 201, await response.text()
    run_id = (await response.json())["run_id"]
    detail = await app.detail(run_id)
    assert detail["input"]["profile"] == FACTS_PROFILE
    assert detail["input"]["schema_digest"] == FACTS_DIGEST
    assert detail["attempts"][0]["harness"] == "application"
    # the features profile still admits under its own pinned digest
    again = await client.post(
        "/api/application-runs", json=payload(request_id="features_api_1"), headers=AUTH)
    assert again.status == 201, await again.text()


@pytest.mark.parametrize("changes", [
    {"profile": FACTS_PROFILE, "schema_digest": FEATURES_DIGEST},
    {"profile": FEATURES_PROFILE, "schema_digest": FACTS_DIGEST},
    {"profile": "corner-study-facts-v2"},
])
async def test_cross_profile_and_unknown_profile_are_refused_at_admission(app_client, store, changes):
    client, _, _, _ = app_client
    body = payload(request_id="xprofile_1")
    for key, value in changes.items():
        body[key] = value  # may be an unregistered profile name
    response = await client.post("/api/application-runs", json=body, headers=AUTH)
    assert response.status == 400
    assert not await store.list_attempts()


# ------------------------------------------- real-schema output contracts


def test_features_output_contract_accepts_and_rejects():
    assert StudyFeatures.model_validate_json(json.dumps({"angles": [FEATURE]}))
    with pytest.raises(ValidationError):
        StudyFeatures.model_validate_json(json.dumps({"angles": [{**FEATURE, "feature": "drive_thru"}]}))
    with pytest.raises(ValidationError):
        StudyFeatures.model_validate_json(json.dumps({"angles": [{**FEATURE, "page": 0}]}))
    with pytest.raises(ValidationError):
        StudyFeatures.model_validate_json(json.dumps({"angles": [{**FEATURE, "why": "guaranteed"}]}))


def test_facts_output_contract_accepts_schema_conformant_output():
    assert profiles.StudyFacts.model_validate_json(json.dumps({"facts": [FACT]})).facts[0].key == "drive_in_doors"
    variants = [
        {**FACT, "value": 24.5},                       # float number
        {**FACT, "value": "14,568 SF"},                # string value
        {**FACT, "value": None},                       # null value
        {**FACT, "rsf": 14568, "suite": "Suite 2", "condition": "good"},
        {**FACT, "kind": "sale", "price": 1200000, "basis": "total"},
        {**FACT, "kind": "lease", "price": 14, "basis": "per_sf_month"},
    ]
    for fact in variants:
        profiles.StudyFacts.model_validate_json(json.dumps({"facts": [fact]}))


@pytest.mark.parametrize("bad", [
    {**FACT, "key": "roof_type"},                      # key outside the enum
    {**FACT, "why": "guaranteed savings"},             # extra property
    {key: value for key, value in FACT.items() if key != "quote"},  # missing required
    {**FACT, "page": 0},                               # page below minimum
    {**FACT, "page": 1.5},                             # page not an integer
    {**FACT, "quote": "short"},                        # quote below minLength
    {**FACT, "kind": "sale_lease"},                    # kind outside the enum
    {**FACT, "basis": "per_sqft"},                     # basis outside the enum
    {**FACT, "rsf": "12,000"},                         # string where a number is required
    {**FACT, "value": True},                           # boolean is not a number
])
def test_facts_output_contract_rejects_schema_violations(bad):
    with pytest.raises(ValidationError):
        profiles.StudyFacts.model_validate_json(json.dumps({"facts": [bad]}))


def test_facts_output_contract_is_bounded():
    limit = profiles.MAX_FACT_ITEMS
    assert profiles.StudyFacts.model_validate_json(json.dumps({"facts": [FACT] * limit}))
    with pytest.raises(ValidationError):
        profiles.StudyFacts.model_validate_json(json.dumps({"facts": [FACT] * (limit + 1)}))


# ------------------------------------------------ completion and retry path


async def test_facts_completion_serves_and_validates_its_fixed_schema(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, _ = await queue(app, cfg, request_id="facts_0001", profile=FACTS_PROFILE)
    seen = {}

    async def stream(leased_model, messages, *, profile):
        seen["profile"] = profile
        async for chunk in good_facts_stream(leased_model, messages):
            yield chunk

    loop.application_stream = stream
    assert len(await loop.admit_queued()) == 1
    await asyncio.wait_for(loop.wait_idle(), 5)
    detail = await app.detail(run.id)
    saved = detail["attempts"][0]
    assert saved["state"] == "done", saved["execution"]
    assert seen["profile"] == FACTS_PROFILE
    assert saved["execution"]["result"]["output"] == {"facts": [FACT]}
    assert detail["input"]["profile"] == FACTS_PROFILE
    assert detail["input"]["schema_digest"] == FACTS_DIGEST
    assert not await store.leased_attempts()


async def test_failed_facts_attempt_retries_on_the_same_fixed_schema(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, attempt = await queue(app, cfg, request_id="facts_0002", profile=FACTS_PROFILE)
    calls = {"n": 0}

    async def stream(leased_model, messages, *, profile):
        calls["n"] += 1
        assert profile == FACTS_PROFILE
        if calls["n"] == 1:
            yield {"model": MODEL, "choices": [
                {"delta": {"content": '{"facts": ['}, "finish_reason": "length"}]}
            return
        async for chunk in good_facts_stream(leased_model, messages):
            yield chunk

    loop.application_stream = stream
    await loop.admit_queued()
    await loop.wait_idle()
    first = (await app.detail(run.id))["attempts"][0]
    assert first["state"] == "parked"
    assert first["execution"]["error"]["code"] == "incomplete_output"
    retry = await app.retry(run.id, attempt.id, cfg)
    assert retry.n == 2
    stored = await app.request(run.id)
    assert (stored.profile, stored.schema_digest) == (FACTS_PROFILE, FACTS_DIGEST)
    assert await loop.admit_queued()
    await loop.wait_idle()
    detail = await app.detail(run.id)
    last = detail["attempts"][-1]
    assert last["state"] == "done", last["execution"]
    assert last["execution"]["result"]["output"] == {"facts": [FACT]}
    assert detail["input"]["profile"] == FACTS_PROFILE
    assert not await store.leased_attempts()


async def test_each_profile_validates_only_its_own_schema(store, tmp_path):
    cfg, model, loop, app = await world(store, tmp_path)
    run, _ = await queue(app, cfg, request_id="xshape_0001")  # the features profile

    async def facts_shape(leased_model, messages, *, profile):
        assert profile == FEATURES_PROFILE
        raw = json.dumps({"facts": [FACT]})
        yield {"model": MODEL, "choices": [{"delta": {"content": raw}, "finish_reason": "stop"}]}

    loop.application_stream = facts_shape
    await loop.admit_queued()
    await loop.wait_idle()
    saved = (await app.detail(run.id))["attempts"][0]
    assert saved["state"] == "parked"
    assert saved["execution"]["error"]["code"] == "invalid_output"

    run2, _ = await queue(app, cfg, request_id="xshape_0002", profile=FACTS_PROFILE)

    async def features_shape(leased_model, messages, *, profile):
        assert profile == FACTS_PROFILE
        raw = json.dumps({"angles": [FEATURE]})
        yield {"model": MODEL, "choices": [{"delta": {"content": raw}, "finish_reason": "stop"}]}

    loop.application_stream = features_shape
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
            model, messages, profile=FACTS_PROFILE, client=client)]
    assert len(chunks) == 1
    sent = json.loads(calls[0].content)
    assert sent["response_format"] == profiles.facts_response_format()
    assert sent["model"] == MODEL
    assert "tools" not in sent
