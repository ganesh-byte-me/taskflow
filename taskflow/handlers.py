from collections.abc import Awaitable, Callable
from email.message import EmailMessage
from email.utils import formatdate
from typing import Any
from uuid import UUID

from aiosmtplib import SMTP

from taskflow.config import SMTPSettings
from taskflow.schemas import EchoPayload, EmailPayload

Handler = Callable[[UUID, dict[str, Any], SMTPSettings], Awaitable[dict[str, Any]]]


async def echo(_job_id: UUID, payload: dict[str, Any], _settings: SMTPSettings) -> dict[str, Any]:
    return EchoPayload.model_validate(payload).model_dump()


async def send_email(
    job_id: UUID, payload: dict[str, Any], settings: SMTPSettings
) -> dict[str, Any]:
    email = EmailPayload.model_validate(payload)
    message_id = f"<{job_id}@taskflow.invalid>"
    message = EmailMessage()
    message["From"] = settings.smtp_from
    message["To"] = email.recipient
    message["Subject"] = email.subject
    message["Date"] = formatdate(usegmt=True)
    message["Message-ID"] = message_id
    message.set_content(email.body)

    smtp = SMTP(hostname=settings.smtp_host, port=settings.smtp_port, timeout=settings.smtp_timeout)
    try:
        await smtp.connect()
        await smtp.send_message(message)
    finally:
        smtp.close()

    return {"accepted": True, "message_id": message_id}


HANDLERS: dict[str, Handler] = {"echo": echo, "email": send_email}
