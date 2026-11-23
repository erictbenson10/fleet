"""Versioned application contracts. Changing a schema requires a new profile.

The caller supplies source text and its exact prompt, never a model endpoint,
tools, code, a response schema, or execution parameters. Corner still verifies
quotes and applies its reviewed buyer policy after this structural validation.
"""

from __future__ import annotations

import hashlib
import json
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

FEATURES_PROFILE = "corner-study-features-v1"
FACTS_PROFILE = "corner-study-facts-v1"
REASONING_PROFILE = "corner-study-reasoning-v1"
#: The first registered profile; the module-level names below keep its wire
#: contract byte-compatible with the already-deployed one.
PROFILE = FEATURES_PROFILE
PROFILES: tuple[str, ...] = (FEATURES_PROFILE, FACTS_PROFILE, REASONING_PROFILE)
WORKFLOW = "application-inference"
TOOL = "model.structured_completion"
MAX_OUTPUT_TOKENS = 2000
MAX_INPUT_BYTES = 100_000
MAX_OUTPUT_BYTES = 32_000
FEATURES = (
    "paint_booth", "vehicle_lifts", "service_bays", "fenced_yard", "overhead_doors",
    "drive_in_doors", "loading_dock", "medical_fitout", "kitchen_hood", "walk_in_cooler", "heavy_power",
)


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Message(StrictModel):
    role: Literal["system", "user"]
    content: str = Field(min_length=1, max_length=MAX_INPUT_BYTES)


class ApplicationRequest(StrictModel):
    profile: Literal["corner-study-features-v1", "corner-study-facts-v1", "corner-study-reasoning-v1"]
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{8,100}$")
    prompt_version: str = Field(min_length=1, max_length=100)
    schema_digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    caller_ref: str = Field(default="", max_length=128)
    messages: list[Message] = Field(min_length=2, max_length=2)

    @model_validator(mode="after")
    def bounded(self):
        if [m.role for m in self.messages] != ["system", "user"]:
            raise ValueError("exactly one system message followed by one user message is required")
        if len(json.dumps([m.model_dump() for m in self.messages], ensure_ascii=False).encode()) > MAX_INPUT_BYTES:
            raise ValueError("application input exceeds byte limit")
        if self.schema_digest != schema_digest_for(self.profile):
            raise ValueError("application response schema version does not match this profile")
        return self

    def reservation(self) -> int:
        # A byte bound is deliberately conservative for the byte-tokenized
        # model. Include the fixed template/schema and maximum completion.
        return len(json.dumps([m.model_dump() for m in self.messages], ensure_ascii=False).encode()) + 8192


class Feature(StrictModel):
    feature: Literal[
        "paint_booth", "vehicle_lifts", "service_bays", "fenced_yard", "overhead_doors",
        "drive_in_doors", "loading_dock", "medical_fitout", "kitchen_hood", "walk_in_cooler", "heavy_power",
    ]
    document: str
    page: int = Field(ge=1)
    quote: str = Field(min_length=12, max_length=160)


class StudyFeatures(StrictModel):
    angles: list[Feature] = Field(max_length=8)


def response_format() -> dict:
    # This v1 wire contract matches Corner's grounded reader. Avoid $refs:
    # the model gateway accepts this bounded inline schema directly.
    return {
        "type": "json_schema",
        "json_schema": {"name": "buyer_property_features", "strict": True, "schema": {
            "type": "object", "properties": {"angles": {
                "type": "array", "maxItems": 8, "items": {
                    "type": "object", "properties": {
                        "feature": {"type": "string", "enum": list(FEATURES)},
                        "document": {"type": "string"},
                        "page": {"type": "integer", "minimum": 1},
                        "quote": {"type": "string", "minLength": 12, "maxLength": 160},
                    }, "required": ["feature", "document", "page", "quote"], "additionalProperties": False,
                },
            }}, "required": ["angles"], "additionalProperties": False,
        }},
    }


def schema_digest() -> str:
    return hashlib.sha256(json.dumps(response_format(), sort_keys=True, separators=(",", ":")).encode()).hexdigest()


#: Corner's FACTS_V2_KEYS (campaign_study_llm.py, #3519 five-subject revision).
FACT_KEYS = (
    "voltage", "phase", "climate_controlled_pct", "cooling_tons", "high_bay_sf",
    "clear_height_ft", "drive_in_doors", "dock_doors", "overhead_doors", "suites",
    "transaction_options", "equipment_included", "land_sf", "parcel_count",
    "electrical_service_amps",
)
#: Corner's SALE_BASES + LEASE_BASES, deduplicated in order.
FACT_PRICE_BASES = ("total", "unpriced", "per_sf_year", "per_sf_year_nnn", "per_sf_month", "per_month")
MAX_FACT_ITEMS = 40


class Fact(StrictModel):
    key: Literal[
        "voltage", "phase", "climate_controlled_pct", "cooling_tons", "high_bay_sf",
        "clear_height_ft", "drive_in_doors", "dock_doors", "overhead_doors", "suites",
        "transaction_options", "equipment_included", "land_sf", "parcel_count",
        "electrical_service_amps",
    ]
    value: int | float | str | None
    suite: str | None
    rsf: int | float | None
    condition: str | None
    former_use: str | None
    kind: Literal["sale", "lease"] | None
    price: int | float | None
    basis: Literal["total", "unpriced", "per_sf_year", "per_sf_year_nnn", "per_sf_month", "per_month"] | None
    document: str
    page: int = Field(ge=1)
    quote: str = Field(min_length=12, max_length=160)


class StudyFacts(StrictModel):
    facts: list[Fact] = Field(max_length=MAX_FACT_ITEMS)


def facts_response_format() -> dict:
    # This v1 wire contract equals Corner's FACTS_V2_RESPONSE_FORMAT
    # (cornerstone/corner mcp/tools/campaign_study_llm.py, PR #3696). The
    # literal digest pin in tests/test_application_facts_profile.py fails if
    # either side is edited without a new profile version.
    return {
        "type": "json_schema",
        "json_schema": {"name": "offering_facts", "strict": True, "schema": {
            "type": "object", "properties": {"facts": {
                "type": "array", "maxItems": MAX_FACT_ITEMS, "items": {
                    "type": "object", "properties": {
                        "key": {"type": "string", "enum": list(FACT_KEYS)},
                        "value": {"type": ["number", "string", "null"]},
                        "suite": {"type": ["string", "null"]},
                        "rsf": {"type": ["number", "null"]},
                        "condition": {"type": ["string", "null"]},
                        "former_use": {"type": ["string", "null"]},
                        "kind": {"type": ["string", "null"], "enum": ["sale", "lease", None]},
                        "price": {"type": ["number", "null"]},
                        "basis": {"type": ["string", "null"], "enum": [*FACT_PRICE_BASES, None]},
                        "document": {"type": "string"},
                        "page": {"type": "integer", "minimum": 1},
                        "quote": {"type": "string", "minLength": 12, "maxLength": 160},
                    },
                    "required": ["key", "value", "suite", "rsf", "condition", "former_use",
                                 "kind", "price", "basis", "document", "page", "quote"],
                    "additionalProperties": False,
                },
            }}, "required": ["facts"], "additionalProperties": False,
        }},
    }


def facts_schema_digest() -> str:
    return hashlib.sha256(
        json.dumps(facts_response_format(), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


#: Corner's buyer-reasoning stage (cornerstone/corner#3827 slice 1, item B):
#: AUDIENCE_ROLES and the bounds of REASONING_RESPONSE_FORMAT.
AUDIENCE_ROLES = ("owner_user", "investor", "developer", "tenant")
MAX_HYPOTHESES = 8


class Hypothesis(StrictModel):
    audience_role: Literal["owner_user", "investor", "developer", "tenant"]
    headline: str = Field(max_length=120)
    rationale: str = Field(max_length=300)
    assumptions: list[Annotated[str, Field(max_length=160)]] = Field(max_length=4)
    cites: list[str] = Field(max_length=6)
    business_categories: list[str] = Field(max_length=6)


class StudyHypotheses(StrictModel):
    hypotheses: list[Hypothesis] = Field(max_length=MAX_HYPOTHESES)
    reason: str = Field(max_length=160)


def reasoning_response_format() -> dict:
    # This v1 wire contract equals Corner's REASONING_RESPONSE_FORMAT
    # (cornerstone/corner#3827, slice 1 item B). Fleet validates structure
    # only; Corner applies its policy on the envelope. The literal digest pin
    # in tests/test_application_reasoning_profile.py fails if either side is
    # edited without a new profile version.
    return {
        "type": "json_schema",
        "json_schema": {"name": "buyer_hypotheses", "strict": True, "schema": {
            "type": "object", "required": ["hypotheses", "reason"], "additionalProperties": False,
            "properties": {
                "hypotheses": {
                    "type": "array", "maxItems": MAX_HYPOTHESES, "items": {
                        "type": "object",
                        "required": ["audience_role", "headline", "rationale", "assumptions", "cites",
                                     "business_categories"],
                        "additionalProperties": False,
                        "properties": {
                            "audience_role": {"type": "string", "enum": list(AUDIENCE_ROLES)},
                            "headline": {"type": "string", "maxLength": 120},
                            "rationale": {"type": "string", "maxLength": 300},
                            "assumptions": {"type": "array", "maxItems": 4,
                                            "items": {"type": "string", "maxLength": 160}},
                            "cites": {"type": "array", "maxItems": 6, "items": {"type": "string"}},
                            "business_categories": {"type": "array", "maxItems": 6, "items": {"type": "string"}},
                        },
                    },
                },
                "reason": {"type": "string", "maxLength": 160},
            },
        }},
    }


def reasoning_schema_digest() -> str:
    return hashlib.sha256(
        json.dumps(reasoning_response_format(), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _for(profile: str, features, facts, reasoning, name="application profile"):
    if profile == FEATURES_PROFILE:
        return features
    if profile == FACTS_PROFILE:
        return facts
    if profile == REASONING_PROFILE:
        return reasoning
    raise ValueError(f"unknown {name} {profile!r}")


def response_format_for(profile: str) -> dict:
    return _for(profile, response_format(), facts_response_format(), reasoning_response_format())


def schema_digest_for(profile: str) -> str:
    return _for(profile, schema_digest(), facts_schema_digest(), reasoning_schema_digest())


def output_model_for(profile: str) -> type[StrictModel]:
    return _for(profile, StudyFeatures, StudyFacts, StudyHypotheses, "application output model")
