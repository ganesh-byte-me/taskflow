import asyncio
import json
from contextlib import suppress
from uuid import UUID

import aio_pika
import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session
from yarl import URL

from taskflow.models import OutboxEvent
from taskflow.publisher import (
    PublishError,
    PublisherSettings,
    RabbitMQPublisher,
    publish_next,
    run_publisher,
)

pytestmark = pytest.mark.anyio


@pytest.fixture
async def publisher(database, rabbitmq):
    _, database_url = database
    rabbitmq_url, queue = rabbitmq
    settings = PublisherSettings(
        database_url=database_url.render_as_string(hide_password=False),
        rabbitmq_url=rabbitmq_url,
        jobs_queue=queue.name,
        publisher_poll_interval=0.05,
        publisher_retry_max=1,
        publisher_broker_timeout=2,
    )
    engine = create_async_engine(database_url)
    broker = RabbitMQPublisher(settings)
    try:
        yield settings, async_sessionmaker(engine), broker
    finally:
        await broker.close()
        await engine.dispose()


def submit(client, db_engine):
    response = client.post("/jobs", json={"type": "echo", "payload": {"message": "hello"}})
    assert response.status_code == 202
    job_id = UUID(response.json()["id"])
    with Session(db_engine) as session:
        event_id = session.scalar(select(OutboxEvent.id).where(OutboxEvent.job_id == job_id))
    assert event_id is not None
    return job_id, event_id


def published_at(engine, event_id):
    with Session(engine) as session:
        return session.get_one(OutboxEvent, event_id).published_at


async def assert_message(queue, job_id, event_id):
    message = await queue.get(timeout=3, fail=False)
    assert message is not None
    async with message.process():
        assert json.loads(message.body) == {"job_id": str(job_id)}
        assert message.message_id == str(event_id)
        assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        assert message.content_type == "application/json"
        assert message.type == "job.queued"


async def test_publishes_once_and_skips_future_events(client, db_engine, rabbitmq, publisher):
    job_id, event_id = submit(client, db_engine)
    _, future_id = submit(client, db_engine)
    with db_engine.begin() as connection:
        connection.execute(
            text("UPDATE outbox SET available_at = now() + interval '1 hour' WHERE id = :id"),
            {"id": future_id},
        )

    _, sessions, broker = publisher
    assert await publish_next(sessions, broker)
    assert not await publish_next(sessions, broker)
    assert published_at(db_engine, event_id) is not None
    assert published_at(db_engine, future_id) is None
    _, queue = rabbitmq
    await assert_message(queue, job_id, event_id)
    assert await queue.get(fail=False) is None


async def test_concurrent_publishers_send_one_message(client, db_engine, rabbitmq, publisher):
    job_id, event_id = submit(client, db_engine)
    settings, sessions, broker = publisher
    other_broker = RabbitMQPublisher(settings)
    try:
        results = await asyncio.gather(
            publish_next(sessions, broker), publish_next(sessions, other_broker)
        )
        assert sorted(results) == [False, True]
    finally:
        await other_broker.close()

    _, queue = rabbitmq
    await assert_message(queue, job_id, event_id)
    assert await queue.get(fail=False) is None


async def test_unroutable_message_stays_pending(client, db_engine, rabbitmq, publisher):
    first_job, first_event = submit(client, db_engine)
    _, sessions, broker = publisher
    _, queue = rabbitmq
    assert await publish_next(sessions, broker)
    await assert_message(queue, first_job, first_event)
    await queue.delete()

    job_id, event_id = submit(client, db_engine)
    with pytest.raises(PublishError):
        await publish_next(sessions, broker)
    assert published_at(db_engine, event_id) is None

    assert await publish_next(sessions, broker)
    assert published_at(db_engine, event_id) is not None
    await assert_message(queue, job_id, event_id)


async def test_commit_failure_replays_same_message_id(client, db_engine, rabbitmq, publisher):
    job_id, event_id = submit(client, db_engine)
    with db_engine.begin() as connection:
        connection.execute(text("""
            CREATE FUNCTION reject_sent() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'forced commit failure';
            END;
            $$
        """))
        connection.execute(text("""
            CREATE CONSTRAINT TRIGGER reject_sent
            AFTER UPDATE ON outbox DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION reject_sent()
        """))

    _, sessions, broker = publisher
    _, queue = rabbitmq
    try:
        with pytest.raises(DBAPIError, match="forced commit failure"):
            await publish_next(sessions, broker)
        assert published_at(db_engine, event_id) is None
        await assert_message(queue, job_id, event_id)
    finally:
        with db_engine.begin() as connection:
            connection.execute(text("DROP TRIGGER reject_sent ON outbox"))
            connection.execute(text("DROP FUNCTION reject_sent()"))

    assert await publish_next(sessions, broker)
    assert published_at(db_engine, event_id) is not None
    await assert_message(queue, job_id, event_id)
    assert await queue.get(fail=False) is None


async def test_publisher_recovers_from_rabbitmq_connection_outage(
    client, db_engine, rabbitmq, publisher
):
    rabbitmq_url, queue = rabbitmq
    upstream = URL(rabbitmq_url)
    rejected = asyncio.Event()
    unavailable = False
    downstream_connections = set()

    async def copy(source, destination):
        while data := await source.read(65536):
            destination.write(data)
            await destination.drain()

    async def proxy(reader, writer):
        upstream_writer = None
        pipes = ()
        try:
            if unavailable:
                rejected.set()
                return
            downstream_connections.add(writer)
            upstream_reader, upstream_writer = await asyncio.open_connection(
                upstream.host, upstream.port or 5672
            )
            pipes = (
                asyncio.create_task(copy(reader, upstream_writer)),
                asyncio.create_task(copy(upstream_reader, writer)),
            )
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        finally:
            downstream_connections.discard(writer)
            for pipe in pipes:
                pipe.cancel()
            await asyncio.gather(*pipes, return_exceptions=True)
            for stream in (writer, upstream_writer):
                if stream is not None:
                    stream.close()
                    with suppress(OSError):
                        await stream.wait_closed()

    server = await asyncio.start_server(proxy, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    settings, _, _ = publisher
    settings = PublisherSettings(
        database_url=settings.database_url,
        rabbitmq_url=str(upstream.with_host("127.0.0.1").with_port(port)),
        jobs_queue=settings.jobs_queue,
        publisher_poll_interval=settings.publisher_poll_interval,
        publisher_retry_max=settings.publisher_retry_max,
        publisher_broker_timeout=settings.publisher_broker_timeout,
    )
    first_job, first_event = submit(client, db_engine)
    stop = asyncio.Event()

    async def wait_until_sent(event_id):
        async with asyncio.timeout(10):
            while published_at(db_engine, event_id) is None:
                await asyncio.sleep(0.05)

    async with server:
        service = asyncio.create_task(run_publisher(settings, stop))
        try:
            await wait_until_sent(first_event)
            await assert_message(queue, first_job, first_event)
            unavailable = True
            assert downstream_connections
            for writer in downstream_connections:
                writer.close()

            job_id, event_id = submit(client, db_engine)
            await asyncio.wait_for(rejected.wait(), timeout=5)
            assert published_at(db_engine, event_id) is None
            assert await queue.get(fail=False) is None

            unavailable = False
            await wait_until_sent(event_id)
            await assert_message(queue, job_id, event_id)
            assert await queue.get(fail=False) is None
        finally:
            stop.set()
            await asyncio.wait_for(service, timeout=8)
