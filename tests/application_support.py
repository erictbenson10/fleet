import json

from wp2_support import make_config, seed_model

from fleet.application_profiles import PROFILE, ApplicationRequest, schema_digest
from fleet.application_store import ApplicationStore
from fleet.gitea import FakeGitea
from fleet.reconcile import Reconcile

MODEL = "Qwen3.8-27B-FP8"
FEATURE = {"feature": "drive_in_doors", "document": "brochure", "page": 1,
           "quote": "three drive-in loading doors"}
FACT = {"key": "drive_in_doors", "value": 3, "suite": None, "rsf": None, "condition": None,
        "former_use": None, "kind": None, "price": None, "basis": None,
        "document": "brochure", "page": 1, "quote": "three drive-in loading doors"}

#: Corner's second study profile (cornerstone/corner#3679, PR #3696) and the
#: pinned digest of its FACTS_V2_RESPONSE_FORMAT. The literals keep this
#: module importable on a checkout that predates the profile registration.
FACTS_PROFILE = "corner-study-facts-v1"
FACTS_DIGEST = "c5bbc5092d4254f9cac6c651700cac71d24d51f37a4a8f07b0690ca1099a1483"

#: Corner's third study profile, the buyer-reasoning stage
#: (cornerstone/corner#3827 slice 1 item B), and the pinned digest of its
#: REASONING_RESPONSE_FORMAT. Literals for the same reason as above.
REASONING_PROFILE = "corner-study-reasoning-v1"
REASONING_DIGEST = "62778c6ee7da24cb60bae091fe81f603d129b8c8db9d243901e36d2b5ab81482"
HYPOTHESIS = {"audience_role": "owner_user", "headline": "A trade contractor needing drive-in service bays",
              "rationale": "Three drive-in doors and a fenced yard suit a contractor that stages vehicles.",
              "assumptions": ["the yard is usable for outdoor storage"],
              "cites": ["drive_in_doors"], "business_categories": ["plumbing contractor"]}
REASONING_REASON = "Drive-in doors favour an owner-user trade contractor."


def payload(request_id="request_1234", profile=PROFILE, **updates):
    # `profile` may be an unregistered name in negative tests; admission is
    # under test, so no local guard here. Unregistered names keep the
    # features digest so the negative differs in exactly one field.
    digests = {PROFILE: schema_digest, FACTS_PROFILE: lambda: FACTS_DIGEST,
               REASONING_PROFILE: lambda: REASONING_DIGEST}
    return {"profile": profile, "request_id": request_id,
            "prompt_version": "corner-study-v1" if profile == PROFILE
            else "corner-study-facts-v1:0123456789abcdef" if profile == FACTS_PROFILE
            else "corner-study-reasoning-v1:0123456789abcdef" if profile == REASONING_PROFILE
            else "corner-study-v1",
            "schema_digest": digests.get(profile, schema_digest)(),
            "caller_ref": "job-test",
            "messages": [{"role": "system", "content": "Extract the reported property features."},
                         {"role": "user", "content": "PRIVATE: three drive-in loading doors."}], **updates}


async def world(store, tmp_path, **kwargs):
    cfg = make_config(tmp_path, applications={"enabled": True}, models={"ic": MODEL}, **kwargs)
    model = await seed_model(store, MODEL)

    def no_harness(*args, **kwargs):
        raise AssertionError("application inference must never create a harness or sentinel")

    loop = Reconcile(store, cfg, gitea=FakeGitea(), harness_factory=no_harness, sentinel_factory=no_harness)
    return cfg, model, loop, ApplicationStore(store)


async def queue(app, cfg, request_id="request_1234", profile=PROFILE):
    run, _ = await app.submit(ApplicationRequest.model_validate(payload(request_id, profile=profile)), cfg)
    attempt = max(await app.store.list_attempts(run_id=run.id), key=lambda a: a.n)
    return run, attempt


async def good_stream(model, messages, **_):
    raw = json.dumps({"angles": [FEATURE]})
    for text in (raw[:35], raw[35:]):
        yield {"model": model.served_name, "choices": [{"delta": {"content": text}}]}
    yield {"model": model.served_name, "choices": [{"delta": {}, "finish_reason": "stop"}],
           "usage": {"prompt_tokens": 130, "completion_tokens": 45}}


async def good_facts_stream(model, messages, **_):
    raw = json.dumps({"facts": [FACT]})
    for text in (raw[:35], raw[35:]):
        yield {"model": model.served_name, "choices": [{"delta": {"content": text}}]}
    yield {"model": model.served_name, "choices": [{"delta": {}, "finish_reason": "stop"}],
           "usage": {"prompt_tokens": 130, "completion_tokens": 45}}


async def good_reasoning_stream(model, messages, **_):
    raw = json.dumps({"hypotheses": [HYPOTHESIS], "reason": REASONING_REASON})
    for text in (raw[:35], raw[35:]):
        yield {"model": model.served_name, "choices": [{"delta": {"content": text}}]}
    yield {"model": model.served_name, "choices": [{"delta": {}, "finish_reason": "stop"}],
           "usage": {"prompt_tokens": 130, "completion_tokens": 45}}
