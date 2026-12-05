import asyncio
import json
from collections import Counter
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import UUID

import aio_pika
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session

from taskflow.execution import Attempt, claim_job, finish_attempt
from taskflow.handlers import HANDLERS
from taskflow.models import OutboxEvent
from taskflow.publisher import PublisherSettings, run_publisher
from taskflow.worker import WorkerSettings, run_worker

pytestmark = pytest.mark.anyio


@asynccontextmanager
async def running(service, settings):
    stop = asyncio.Event()
    async with asyncio.TaskGroup() as group:
        task = group.create_task(service(settings, stop))
        try:
            yield
        finally:
            stop.set()
            await asyncio.wait_for(task, timeout=8)


@pytest.fixture
async def services(database, rabbitmq):
    _, url = database
    broker_url, queue = rabbitmq
    configuration = {
        "database_url": url.render_as_string(hide_password=False),
        "rabbitmq_url": broker_url,
        "jobs_queue": queue.name,
    }
    publisher = PublisherSettings(**configuration, publisher_poll_interval=0.03)
    worker = WorkerSettings(
        **configuration,
        worker_timeout=0.6,
        worker_lease_grace=1,
        worker_max_attempts=2,
        worker_retry_delay=0.8,
        worker_recovery_interval=0.05,
    )
    async with running(run_publisher, publisher):
        yield worker


def submit(client, message):
    response = client.post("/jobs", json={"type": "echo", "payload": {"message": message}})
    assert response.status_code == 202
    return UUID(response.json()["id"])


def get_job(client, job_id):
    response = client.get(f"/jobs/{job_id}")
    assert response.status_code == 200
    return response.json()


async def wait_for_status(client, job_id, status):
    async with asyncio.timeout(8):
        while True:
            job = get_job(client, job_id)
            if job["status"] == status:
                return job
            await asyncio.sleep(0.03)


async def send_duplicate(queue, job_id):
    await queue.channel.default_exchange.publish(
        aio_pika.Message(
            json.dumps({"job_id": str(job_id)}).encode(),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        ),
        routing_key=queue.name,
        mandatory=True,
    )


async def test_two_workers_deduplicate_active_and_finished_jobs(
    client, rabbitmq, services, monkeypatch
):
    _, queue = rabbitmq
    started = asyncio.Event()
    release = asyncio.Event()
    calls = Counter()
    echo = HANDLERS["echo"]

    async def handler(job_id, payload):
        calls[job_id] += 1
        if payload["message"] == "slow":
            started.set()
            await release.wait()
        return await echo(job_id, payload)

    monkeypatch.setitem(HANDLERS, "echo", handler)
    settings = services.model_copy(update={"worker_timeout": 5})
    async with running(run_worker, settings), running(run_worker, settings):
        slow = submit(client, "slow")
        await asyncio.wait_for(started.wait(), timeout=5)
        await send_duplicate(queue, slow)
        other = submit(client, "other")
        assert (await wait_for_status(client, other, "succeeded"))["result"] == {"message": "other"}
        assert get_job(client, slow)["status"] == "running"
        assert calls[slow] == 1
        release.set()
        completed = await wait_for_status(client, slow, "succeeded")
        assert completed["attempt_count"] == 1
        assert completed["result"] == {"message": "slow"}

        await send_duplicate(queue, slow)
        last = submit(client, "last")
        await wait_for_status(client, last, "succeeded")
        assert calls == {slow: 1, other: 1, last: 1}


async def test_timeout_retry_schedule_and_attempt_limit(
    client, db_engine, rabbitmq, services, monkeypatch
):
    calls = Counter()
    echo = HANDLERS["echo"]

    async def handler(job_id, payload):
        calls[job_id] += 1
        if payload["message"] == "always timeout":
            await asyncio.Event().wait()
        elif calls[job_id] == 1:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return {"message": "late result"}
        return await echo(job_id, payload)

    monkeypatch.setitem(HANDLERS, "echo", handler)
    async with running(run_worker, services):
        job_id = submit(client, "recover")
        await wait_for_status(client, job_id, "running")
        queued = await wait_for_status(client, job_id, "queued")
        assert queued["attempt_count"] == 1
        assert queued["error"] == "Job execution timed out"
        with Session(db_engine) as session:
            retry = session.scalars(
                select(OutboxEvent).where(
                    OutboxEvent.job_id == job_id, OutboxEvent.available_at > func.now()
                )
            ).one()
            assert retry.published_at is None
        _, queue = rabbitmq
        await send_duplicate(queue, job_id)
        exhausted_id = submit(client, "always timeout")
        await wait_for_status(client, exhausted_id, "running")
        still_delayed = get_job(client, job_id)
        assert still_delayed["status"] == "queued"
        assert still_delayed["attempt_count"] == 1
        failed = await wait_for_status(client, exhausted_id, "failed")
        assert failed["attempt_count"] == 2
        assert failed["error"] == "Job execution timed out"
        assert failed["result"] is None
        completed = await wait_for_status(client, job_id, "succeeded")
        assert completed["attempt_count"] == 2
        assert completed["error"] is None
        assert completed["result"] == {"message": "recover"}
        assert calls == {job_id: 2, exhausted_id: 2}
        with Session(db_engine) as session:
            assert session.scalar(
                select(func.count()).select_from(OutboxEvent).where(
                    OutboxEvent.job_id == exhausted_id
                )
            ) == 2


async def test_worker_loss_recovery_fences_old_attempt(client, database, services, monkeypatch):
    first_started = asyncio.Event()
    new_started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def handler(job_id, payload):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_started.set()
            await asyncio.Event().wait()
        new_started.set()
        await release.wait()
        return payload

    monkeypatch.setitem(HANDLERS, "echo", handler)
    async with running(run_worker, services):
        job_id = submit(client, "recover after worker loss")
        await asyncio.wait_for(first_started.wait(), timeout=5)
        assert get_job(client, job_id)["attempt_count"] == 1

    assert get_job(client, job_id)["status"] == "running"
    async with running(run_worker, services), running(run_worker, services):
        await asyncio.wait_for(new_started.wait(), timeout=6)
        assert get_job(client, job_id)["attempt_count"] == 2
        _, url = database
        engine = create_async_engine(url)
        try:
            stale = Attempt(job_id, "echo", {}, 1)
            assert await finish_attempt(
                async_sessionmaker(engine), stale, result={"bad": True}, error=None,
                max_attempts=2, retry_delay=timedelta(),
            ) is None
        finally:
            await engine.dispose()
        release.set()
        completed = await wait_for_status(client, job_id, "succeeded")
        assert completed["result"] == {"message": "recover after worker loss"}
        assert calls == 2


async def test_worker_reconnects_if_channel_closes_before_ack(client, services, monkeypatch):
    original_ack = aio_pika.IncomingMessage.ack
    closed = asyncio.Event()
    redelivered = asyncio.Event()
    first_id = None

    async def ack(message, *args, **kwargs):
        nonlocal first_id
        job_id = json.loads(message.body)["job_id"]
        if not closed.is_set():
            first_id = job_id
            await message.channel.close()
            closed.set()
        await original_ack(message, *args, **kwargs)
        if message.redelivered and job_id == first_id:
            redelivered.set()

    monkeypatch.setattr(aio_pika.IncomingMessage, "ack", ack)
    async with running(run_worker, services):
        first = submit(client, "lost acknowledgment")
        await asyncio.wait_for(redelivered.wait(), timeout=5)
        assert first_id == str(first)
        assert (await wait_for_status(client, first, "succeeded"))["attempt_count"] == 1
        second = submit(client, "processed after reconnect")
        assert (await wait_for_status(client, second, "succeeded"))["attempt_count"] == 1


async def test_attempt_cannot_finish_if_lease_expires_while_waiting_for_lock(client, database):
    job_id = submit(client, "lease expires during finalization")
    _, url = database
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine)
    try:
        attempt = await claim_job(sessions, job_id, timedelta(seconds=2))
        assert attempt is not None
        async with asyncio.TaskGroup() as tasks:
            async with engine.begin() as locked:
                await locked.execute(
                    text("SELECT id FROM jobs WHERE id = :id FOR UPDATE"), {"id": job_id}
                )
                completion = tasks.create_task(finish_attempt(
                    sessions, attempt, result={"message": "late"}, error=None,
                    max_attempts=2, retry_delay=timedelta(),
                ))
                async with asyncio.timeout(1):
                    while not await locked.scalar(text("""
                        SELECT EXISTS (
                            SELECT FROM pg_locks
                            WHERE NOT granted
                              AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
                        )
                    """)):
                        await asyncio.sleep(0.02)
                await locked.execute(text("""
                    SELECT pg_sleep(GREATEST(
                        0, EXTRACT(EPOCH FROM lease_expires_at - clock_timestamp()) + 0.05
                    ))
                    FROM jobs WHERE id = :id
                """), {"id": job_id})
            assert await completion is None
        assert get_job(client, job_id)["status"] == "running"
    finally:
        await engine.dispose()
