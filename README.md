# TaskFlow

TaskFlow is a distributed background job processing system. Phase 1 exposes job submission and status retrieval through FastAPI. PostgreSQL stores each job and its outbox event in one transaction. RabbitMQ runs as part of the local stack for a later phase. Jobs submitted in Phase 1 stay queued.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the full MVP design.

## Run with Docker Compose

With Docker and Docker Compose v2 running:

```sh
docker compose up --build -d --wait
docker compose ps
```

The API runs Alembic migrations at startup. Open `http://localhost:8000/docs` to try it. The Compose database credentials are local development defaults. Copy `.env.example` to `.env` to override `API_PORT` or `LOG_LEVEL`. Leave `DATABASE_URL` unset to use the bundled PostgreSQL service.

```sh
curl -i http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"echo","payload":{"message":"hello"}}'
curl -i "http://localhost:8000/jobs/JOB_ID"
```

Replace `JOB_ID` with the returned UUID, or use the URL path from the `Location` header. Submission returns HTTP 202 after commit. The initial `echo` schema accepts a nonempty string of up to 4096 characters. Invalid input returns 422, and retrieval of an unknown UUID returns 404.

`GET /health/live` checks the API process. `GET /health/ready` checks PostgreSQL and access to both migrated tables, returning 503 on database failure. Compose checks RabbitMQ separately. Application logs are JSON and include request status, duration, and accepted job IDs.

Use `docker compose down` to stop the stack. Named volumes retain PostgreSQL and RabbitMQ data.

## Run the integration tests

```sh
docker compose run --build --rm test
```

The test service starts PostgreSQL as needed. Tests run Alembic against a uniquely named PostgreSQL schema, check for migration drift, and drop that schema at teardown. The rollback test adds a deferred outbox constraint to force a real commit failure and then checks both tables.

To run directly with Python 3.12 and an existing PostgreSQL database:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-test.txt
export TEST_DATABASE_URL='postgresql+psycopg://user:password@localhost:5432/taskflow_test'
python -m pytest -q
```

The test database role needs permission to create schemas. For local API development, install `requirements.txt`, set `DATABASE_URL` to your PostgreSQL URL, and run `alembic upgrade head` followed by `uvicorn taskflow.main:create_app --factory --no-access-log`.
