from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.models import Job, OutboxEvent


@dataclass(frozen=True)
class Attempt:
    job_id: UUID
    job_type: str
    payload: dict[str, Any]
    number: int


async def claim_job(
    sessions: async_sessionmaker[AsyncSession], job_id: UUID, lease: timedelta
) -> Attempt | None:
    async with sessions.begin() as session:
        claimed = await session.execute(
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == "queued",
                Job.next_attempt_at <= func.now(),
            )
            .values(
                status="running",
                attempt_count=Job.attempt_count + 1,
                lease_expires_at=func.clock_timestamp() + lease,
                error=None,
            )
            .returning(Job.id, Job.type, Job.payload, Job.attempt_count)
        )
        row = claimed.one_or_none()
        return Attempt(*row) if row is not None else None


async def fail_or_retry(
    session: AsyncSession,
    job: Job,
    error: str,
    max_attempts: int,
    retry_delay: timedelta,
) -> None:
    job.lease_expires_at = None
    job.result = None
    job.error = error
    if job.attempt_count >= max_attempts:
        job.status = "failed"
        return

    now = await session.scalar(select(func.clock_timestamp()))
    job.status = "queued"
    job.next_attempt_at = now + retry_delay
    session.add(
        OutboxEvent(
            id=uuid4(), job_id=job.id, event_type="job.queued",
            available_at=job.next_attempt_at,
        )
    )


async def finish_attempt(
    sessions: async_sessionmaker[AsyncSession],
    attempt: Attempt,
    *,
    result: dict[str, Any] | None,
    error: str | None,
    max_attempts: int,
    retry_delay: timedelta,
) -> str | None:
    async with sessions.begin() as session:
        job = await session.scalar(
            select(Job)
            .where(
                Job.id == attempt.job_id,
                Job.status == "running",
                Job.attempt_count == attempt.number,
            )
            .with_for_update()
        )
        if job is None:
            return None
        now = await session.scalar(select(func.clock_timestamp()))
        if job.lease_expires_at is None or job.lease_expires_at <= now:
            return None
        if error is not None:
            await fail_or_retry(session, job, error, max_attempts, retry_delay)
        else:
            job.status = "succeeded"
            job.result = result
            job.lease_expires_at = None
        return job.status


async def recover_expired(
    sessions: async_sessionmaker[AsyncSession], max_attempts: int
) -> int:
    async with sessions.begin() as session:
        jobs = (await session.scalars(
            select(Job)
            .where(Job.status == "running", Job.lease_expires_at <= func.now())
            .order_by(Job.lease_expires_at, Job.id)
            .limit(100)
            .with_for_update(skip_locked=True)
        )).all()
        for job in jobs:
            await fail_or_retry(
                session, job, "Execution lease expired", max_attempts, timedelta()
            )
        return len(jobs)
