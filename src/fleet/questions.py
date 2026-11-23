"""Question subjects and advisory routing, shared by writers and projections.

The route is a triage hint, never approval or an automatic answer. Legacy and
unknown subjects stay with a human until classified explicitly.
"""

from collections.abc import Mapping
from enum import StrEnum
from typing import Any


class QuestionCategory(StrEnum):
    TECHNICAL = "technical"
    PRODUCT = "product"
    DESIGN = "design"
    REQUIREMENTS = "requirements"
    ACCESS = "access"
    APPROVAL = "approval"
    OTHER = "other"


def question_metadata(payload: Mapping[str, Any]) -> dict[str, str]:
    """Normalize old events and derive the route; callers cannot override it."""
    classes = (payload.get("class"), payload.get("q_class"), payload.get("kind"))
    if any(value in ("permission", "approve", "approval") for value in classes):
        category = QuestionCategory.APPROVAL
    else:
        try:
            category = QuestionCategory(payload.get("category", "other"))
        except (ValueError, TypeError):
            category = QuestionCategory.OTHER
    route = "model" if category in (QuestionCategory.TECHNICAL, QuestionCategory.DESIGN) else "human"
    return {"category": category.value, "answer_route": route}


def question_label(payload: Mapping[str, Any]) -> str:
    metadata = question_metadata(payload)
    return f"{metadata['category']} → {metadata['answer_route']}"
