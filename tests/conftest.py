import os
from pathlib import Path
from uuid import uuid4

import aio_pika
import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.schema import CreateSchema, DropSchema

from taskflow.config import Settings
from taskflow.main import create_app


@pytest.fixture(scope="session")
def database():
    database_url = os.environ.get("TEST_DATABASE_URL")
    if not database_url:
        pytest.fail("Set TEST_DATABASE_URL to a PostgreSQL database with CREATE privileges.")

    schema = f"taskflow_test_{uuid4().hex}"
    base_url = make_url(database_url)
    options = base_url.query.get("options", "")
    test_url = base_url.update_query_dict(
        {"options": f"{options} -csearch_path={schema}".strip()}
    )
    admin_engine = create_engine(base_url)
    engine = create_engine(test_url)
    try:
        with admin_engine.begin() as connection:
            connection.execute(CreateSchema(schema))
        try:
            config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
            config.attributes["database_url"] = test_url
            command.upgrade(config, "head")
            command.check(config)
            yield engine, test_url
            command.downgrade(config, "base")
        finally:
            engine.dispose()
            with admin_engine.begin() as connection:
                connection.execute(DropSchema(schema, cascade=True))
    finally:
        admin_engine.dispose()


@pytest.fixture
def db_engine(database):
    engine, _ = database
    with engine.begin() as connection:
        connection.execute(text("TRUNCATE TABLE outbox, jobs"))
    return engine


@pytest.fixture
def client(database, db_engine):
    _, url = database
    app = create_app(Settings(database_url=url.render_as_string(hide_password=False)))
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def rabbitmq():
    url = os.environ.get("TEST_RABBITMQ_URL")
    if not url:
        pytest.fail("Set TEST_RABBITMQ_URL to a RabbitMQ broker with queue permissions.")

    connection = await aio_pika.connect(url, timeout=5)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(f"taskflow.test.{uuid4().hex}", durable=True)
        try:
            yield url, queue
        finally:
            await queue.delete(if_unused=False, if_empty=False)
