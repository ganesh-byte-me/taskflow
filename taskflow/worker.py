import asyncio
import json
import logging
import signal
from datetime import timedelta
from uuid import UUID

import aio_pika
from aio_pika.abc import AbstractIncomingMessage
from aio_pika.exceptions import AMQPException, ChannelInvalidStateError
from pydantic import Field, ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from taskflow.config import BrokerSettings, SMTPSettings
from taskflow.execution import claim_job, finish_attempt, recover_expired
from taskflow.handlers import HANDLERS
from taskflow.logging_config import configure_logging

logger = logging.getLogger("taskflow.worker")


class WorkerSettings(BrokerSettings, SMTPSettings):
    worker_timeout: float = Field(default=30, gt=0, allow_inf_nan=False)
    worker_lease_grace: float = Field(default=15, gt=0, allow_inf_nan=False)
    worker_max_attempts: int = Field(default=3, ge=1)
    worker_retry_delay: float = Field(default=5, ge=0, allow_inf_nan=False)
    worker_recovery_interval: float = Field(default=5, gt=0, allow_inf_nan=False)


async def handle_message(
    message: AbstractIncomingMessage,
    sessions: async_sessionmaker[AsyncSession],
    settings: WorkerSettings,
) -> None:
    try:
        job_id = UUID(json.loads(message.body)["job_id"])
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
        await message.reject(requeue=False)
        logger.warning("Discarded malformed job delivery")
        return

    try:
        lease = timedelta(seconds=settings.worker_timeout + settings.worker_lease_grace)
        attempt = await claim_job(sessions, job_id, lease)
        if attempt is not None:
            result = error = None
            max_attempts = settings.worker_max_attempts
            handler = HANDLERS.get(attempt.job_type)
            if handler is None:
                error = "Unsupported job type"
                max_attempts = attempt.number
            else:
                try:
                    async with asyncio.timeout(settings.worker_timeout) as timeout:
                        result = await handler(job_id, attempt.payload, settings)
                    if timeout.expired():
                        raise TimeoutError
                except TimeoutError:
                    error = "Job execution timed out"
                except ValidationError:
                    error = "Invalid job payload"
                    max_attempts = attempt.number
                except Exception as exc:
                    error = "Job handler failed"
                    logger.warning(
                        error, extra={"job_id": str(job_id), "error_type": type(exc).__name__}
                    )

            status = await finish_attempt(
                sessions, attempt, result=result, error=error, max_attempts=max_attempts,
                retry_delay=timedelta(seconds=settings.worker_retry_delay),
            )
            logger.info(
                "Job attempt recorded" if status else "Job attempt lost its lease",
                extra={"job_id": str(job_id), "attempt": attempt.number, "job_status": status},
            )
    except SQLAlchemyError as exc:
        logger.warning(
            "Job database operation failed",
            extra={"job_id": str(job_id), "error_type": type(exc).__name__},
        )
        await asyncio.sleep(1)
        await message.nack(requeue=True)
        return

    await message.ack()


async def consume_jobs(
    sessions: async_sessionmaker[AsyncSession], settings: WorkerSettings
) -> None:
    delay = 1
    while True:
        try:
            async with await aio_pika.connect(
                settings.rabbitmq_url.get_secret_value(), timeout=5
            ) as connection:
                async with asyncio.timeout(5):
                    channel = await connection.channel()
                    await channel.set_qos(prefetch_count=1)
                    queue = await channel.declare_queue(settings.jobs_queue, durable=True)
                delay = 1
                async with queue.iterator() as messages:
                    async for message in messages:
                        await handle_message(message, sessions, settings)
        except* (AMQPException, ChannelInvalidStateError, OSError, TimeoutError) as exc:
            logger.warning(
                "Worker broker connection failed",
                extra={"error_type": type(exc.exceptions[0]).__name__, "retry_in": delay},
            )
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)


async def recover_jobs(
    sessions: async_sessionmaker[AsyncSession], settings: WorkerSettings
) -> None:
    while True:
        try:
            count = await recover_expired(sessions, settings.worker_max_attempts)
            if count:
                logger.info("Recovered expired job leases", extra={"job_count": count})
        except SQLAlchemyError as exc:
            logger.warning("Lease recovery failed", extra={"error_type": type(exc).__name__})
        await asyncio.sleep(settings.worker_recovery_interval)


async def run_worker(settings: WorkerSettings, stop: asyncio.Event) -> None:
    engine = create_async_engine(
        settings.database_url, pool_pre_ping=True, hide_parameters=True,
        connect_args={"connect_timeout": 3},
    )
    sessions = async_sessionmaker(engine)
    try:
        async with asyncio.TaskGroup() as workers:
            consumer = workers.create_task(consume_jobs(sessions, settings))
            recovery = workers.create_task(recover_jobs(sessions, settings))
            await stop.wait()
            consumer.cancel()
            recovery.cancel()
    finally:
        await engine.dispose()


async def main() -> None:
    settings = WorkerSettings()
    configure_logging(settings.log_level)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await run_worker(settings, stop)


if __name__ == "__main__":
    asyncio.run(main())
