from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class EchoPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    message: str = Field(min_length=1, max_length=4096, pattern=r"^[^\x00]+$")


class JobSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["echo"]
    payload: EchoPayload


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
