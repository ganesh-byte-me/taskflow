from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator


class EchoPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    message: str = Field(min_length=1, max_length=4096, pattern=r"^[^\x00]+$")


class EmailPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    recipient: EmailStr
    subject: str = Field(
        min_length=1, max_length=255, pattern=r"^[^\x00-\x1f\x7f\x85\u2028\u2029]+$"
    )
    body: str = Field(min_length=1, max_length=100_000, pattern=r"^[^\x00]+$")

    @field_validator("subject", "body")
    @classmethod
    def reject_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Must contain non-whitespace text")
        return value


class EchoSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["echo"]
    payload: EchoPayload


class EmailSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["email"]
    payload: EmailPayload


JobSubmission = Annotated[EchoSubmission | EmailSubmission, Field(discriminator="type")]


JobStatus = Literal["queued", "running", "succeeded", "failed"]


class JobAccepted(BaseModel):
    id: UUID
    status: Literal["queued"] = "queued"


class JobDetails(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    type: str
    status: JobStatus
    attempt_count: int
    result: Any
    error: str | None
    created_at: datetime
