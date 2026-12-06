import asyncio
import json
import logging
import signal

import aio_pika
from aio_pika.exceptions import AMQPException, ChannelInvalidStateError
from pamqp.commands import Basic
from pydantic import Field
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from taskflow.config import BrokerSettings
from taskflow.logging_config import configure_logging
from taskflow.models import OutboxEvent

logger = logging.getLogger("taskflow.publisher")


class PublisherSettings(BrokerSettings):
    publisher_poll_interval: float = Field(default=1, gt=0, allow_inf_nan=False)
    publisher_retry_max: float = Field(default=30, ge=1, allow_inf_nan=False)
    publisher_broker_timeout: float = Field(default=5, gt=0, allow_inf_nan=False)


class PublishError(Exception):
    pass


class RabbitMQPublisher:
    def __init__(self, settings: PublisherSettings):
        self.settings = settings
        self.connection = None
        self.channel = None

    async def close(self) -> None:
        connection = self.connection
        self.connection = self.channel = None
        if connection is not None:
            try:
                async with asyncio.timeout(self.settings.publisher_broker_timeout):
                    await connection.close()
            except (AMQPException, ChannelInvalidStateError, OSError, TimeoutError):
                logger.warning("RabbitMQ connection cleanup failed")

    async def publish(self, event: OutboxEvent) -> None:
        try:
            async with asyncio.timeout(self.settings.publisher_broker_timeout):
                if self.channel is None or self.channel.is_closed:
                    await self.close()
                    self.connection = await aio_pika.connect(
                        self.settings.rabbitmq_url.get_secret_value()
                    )
                    self.channel = await self.connection.channel(
                        publisher_confirms=True, on_return_raises=True
                    )
                    await self.channel.declare_queue(self.settings.jobs_queue, durable=True)

                # Mandatory routing turns an unroutable publication into a failure.
                confirmation = await self.channel.default_exchange.publish(
                    aio_pika.Message(
                        body=json.dumps({"job_id": str(event.job_id)}).encode(),
                        content_type="application/json",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        message_id=str(event.id),
                        type=event.event_type,
                    ),
                    routing_key=self.settings.jobs_queue,
                    mandatory=True,
                )
                if not isinstance(confirmation, Basic.Ack):
                    raise PublishError("RabbitMQ did not acknowledge the publication")
        except (AMQPException, ChannelInvalidStateError, OSError, TimeoutError, PublishError) as exc:
            await self.close()
            raise PublishError("RabbitMQ publication failed") from exc


async def publish_next(sessions: async_sessionmaker, broker: RabbitMQPublisher) -> bool:
    async with sessions.begin() as session:
        event = await session.scalar(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None), OutboxEvent.available_at <= func.now())
            .order_by(OutboxEvent.available_at, OutboxEvent.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if event is None:
            return False

        job_id = str(event.job_id)
        event_id = str(event.id)
        await broker.publish(event)
        event.published_at = func.clock_timestamp()

    logger.info("Outbox event sent", extra={"job_id": job_id, "event_id": event_id})
    return True


async def run_publisher(settings: PublisherSettings, stop: asyncio.Event) -> None:
    engine = create_async_engine(
        settings.database_url, pool_pre_ping=True, hide_parameters=True,
        connect_args={"connect_timeout": 3},
    )
    sessions = async_sessionmaker(engine)
    broker = RabbitMQPublisher(settings)
    backoff = 1.0
    try:
        logger.info("Outbox publisher started")
        while not stop.is_set():
            try:
                published = await publish_next(sessions, broker)
            except (SQLAlchemyError, PublishError) as exc:
                delay = backoff
                backoff = min(backoff * 2, settings.publisher_retry_max)
                logger.warning(
                    "Outbox attempt failed",
                    extra={"error_type": type(exc.__cause__ or exc).__name__, "retry_in": delay},
                )
            else:
                backoff = 1.0
                if published:
                    continue
                delay = settings.publisher_poll_interval

            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except TimeoutError:
                pass
    finally:
        await broker.close()
        await engine.dispose()


async def main() -> None:
    settings = PublisherSettings()
    configure_logging(settings.log_level)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await run_publisher(settings, stop)


if __name__ == "__main__":
    asyncio.run(main())
