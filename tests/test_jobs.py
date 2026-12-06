from datetime import datetime
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from taskflow.models import Job, OutboxEvent

SUBMISSION = {"type": "echo", "payload": {"message": "hello"}}


def assert_empty(engine):
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Job)) == 0
        assert session.scalar(select(func.count()).select_from(OutboxEvent)) == 0


def test_submit_commits_job_and_outbox(client, db_engine):
    response = client.post("/jobs", json=SUBMISSION)

    assert response.status_code == 202
    job_id = UUID(response.json()["id"])
    assert job_id.version == 4
    assert response.json()["status"] == "queued"
    assert response.headers["location"] == f"/jobs/{job_id}"
    with Session(db_engine) as session:
        job = session.get_one(Job, job_id)
        assert job.type == "echo"
        assert job.payload == SUBMISSION["payload"]
        assert job.status == "queued"
        assert job.attempt_count == 0
        event = session.scalars(select(OutboxEvent)).one()
        assert event.job_id == job_id
        assert event.event_type == "job.queued"
        assert event.available_at is not None
        assert event.published_at is None


def test_submit_rolls_back_when_outbox_constraint_fails_at_commit(client, db_engine):
    with db_engine.begin() as connection:
        connection.execute(text("CREATE TABLE test_allowed_jobs (id uuid PRIMARY KEY)"))
        connection.execute(text(
            "ALTER TABLE outbox ADD CONSTRAINT test_outbox_commit_failure "
            "FOREIGN KEY (job_id) REFERENCES test_allowed_jobs (id) "
            "DEFERRABLE INITIALLY DEFERRED"
        ))

    try:
        response = client.post("/jobs", json=SUBMISSION)
        assert response.status_code == 500
        assert response.json() == {"detail": "Database operation failed"}
        assert "location" not in response.headers
        assert_empty(db_engine)
    finally:
        with db_engine.begin() as connection:
            connection.execute(text("ALTER TABLE outbox DROP CONSTRAINT test_outbox_commit_failure"))
            connection.execute(text("DROP TABLE test_allowed_jobs"))

    assert client.post("/jobs", json=SUBMISSION).status_code == 202


@pytest.mark.parametrize(
    "body",
    [
        {"type": "unknown", "payload": {"message": "hello"}},
        {"type": "echo"},
        {"type": "echo", "payload": []},
        {"type": "echo", "payload": {}},
        {"type": "echo", "payload": {"message": 123}},
        {"type": "echo", "payload": {"message": ""}},
        {"type": "echo", "payload": {"message": "a" * 4097}},
        {"type": "echo", "payload": {"message": "a\0b"}},
        {"type": "echo", "payload": {"message": "hello", "extra": True}},
    ],
)
def test_invalid_submission_does_not_create_rows(client, db_engine, body):
    assert client.post("/jobs", json=body).status_code == 422
    assert_empty(db_engine)


def test_get_job_status(client):
    submitted = client.post("/jobs", json=SUBMISSION)
    response = client.get(submitted.headers["location"])

    assert response.status_code == 200
    details = response.json()
    assert datetime.fromisoformat(details.pop("created_at")).tzinfo is not None
    assert details == {
        "id": submitted.json()["id"],
        "type": "echo",
        "status": "queued",
        "attempt_count": 0,
        "result": None,
        "error": None,
    }


def test_get_unknown_job_returns_404(client):
    assert client.get(f"/jobs/{uuid4()}").status_code == 404


def test_get_malformed_job_id_returns_422(client):
    assert client.get("/jobs/invalid").status_code == 422


def test_health_checks(client):
    assert client.get("/health/live").json() == {"status": "ok"}
    response = client.get("/health/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_readiness_fails_when_outbox_is_missing(client, db_engine):
    with db_engine.begin() as connection:
        connection.execute(text("ALTER TABLE outbox RENAME TO hidden_outbox"))
    try:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 503
    finally:
        with db_engine.begin() as connection:
            connection.execute(text("ALTER TABLE hidden_outbox RENAME TO outbox"))


@pytest.mark.parametrize(
    "invalid",
    [
        {"recipient": "not-an-address"},
        {"recipient": "one@example.com, two@example.com"},
        {"subject": "Hello\r\nBcc: other@example.com"},
        {"subject": "Hello\u2028another line"},
        {"subject": "   "},
        {"subject": "s" * 256},
        {"body": ""},
        {"body": "\n\t"},
        {"body": "bad\0body"},
        {"body": 42},
        {"body": "b" * 100_001},
        {"extra": True},
    ],
)
def test_invalid_email_payload_does_not_create_rows(client, db_engine, invalid):
    payload = {"recipient": "recipient@example.com", "subject": "Hello", "body": "Test"}
    response = client.post("/jobs", json={"type": "email", "payload": payload | invalid})
    assert response.status_code == 422
    assert_empty(db_engine)


def test_job_submission_openapi_discriminator(client):
    schema = client.get("/openapi.json").json()["paths"]["/jobs"]["post"][
        "requestBody"
    ]["content"]["application/json"]["schema"]
    assert schema["discriminator"]["propertyName"] == "type"
    assert set(schema["discriminator"]["mapping"]) == {"echo", "email"}
