from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

from taskflow.schemas import EchoPayload

Handler = Callable[[UUID, dict[str, Any]], Awaitable[dict[str, Any]]]


async def echo(_job_id: UUID, payload: dict[str, Any]) -> dict[str, Any]:
    return EchoPayload.model_validate(payload).model_dump()


HANDLERS: dict[str, Handler] = {"echo": echo}
