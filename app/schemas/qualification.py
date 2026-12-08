from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class QualificationResult(BaseModel):
    """Strictly validated structured LLM qualification output."""

    model_config = ConfigDict(extra="forbid", strict=True)

    score: int = Field(ge=0, le=100)
    tier: Literal["HOT", "WARM", "COLD"]
    intent_category: str = Field(min_length=1, max_length=128)
    reasoning: str = Field(max_length=250)

    @field_validator("intent_category")
    @classmethod
    def _validate_non_blank_intent_category(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("intent_category must not be empty or whitespace")
        return cleaned
